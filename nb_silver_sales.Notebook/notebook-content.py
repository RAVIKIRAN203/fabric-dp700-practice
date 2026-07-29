# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c972cbc2-b63f-4b94-9359-414c194c976c",
# META       "default_lakehouse_name": "dp700_lakehouse",
# META       "default_lakehouse_workspace_id": "e47855b6-d421-46f9-84dd-e57b53d3200e",
# META       "known_lakehouses": [
# META         {
# META           "id": "c972cbc2-b63f-4b94-9359-414c194c976c"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
df_bronze = spark.read.format("csv").option("header","true").option("inferSchema","true").load("Files/bronze/sales_raw")
display(df_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# cleanse -handle duplicates and nulls

from pyspark.sql.functions import col

# Remove exact duplicate rows

df_deduped = df_bronze.dropDuplicates()

# Drop rows missing critical fields (Can't process a sale with no order number or customer )

df_clean = df_deduped.dropna(subset=["SalesOrderNumber", "CustomerName" , "OrderDate"])


# Cast OrderDate to a proper data type instead of leaving it as text 

df_clean = df_clean.withColumn("OrderDate", col("OrderDate").cast("date"))

print(f"Bronze row count :  {df_bronze.count()} ")

print(f"Silver row count after cleansing : {df_clean.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_clean.write.format("delta").mode("overwrite").saveAsTable("silver_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum as _sum ,count

df_gold = df_clean.groupBy("Item").agg(
    _sum("Quantity").alias("TotalQuantitySold"),
    _sum("TaxAmount").alias("TotalTax"),
    count("SalesOrderNumber").alias("NumberOfOrders")
)

display(df_gold)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_gold.write.format("delta").mode("overwrite").saveAsTable("gold_sales_by_item")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Incremental Load + watermark pattern

df = spark.table("dp700_lakehouse.dbo.silver_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# create a watermark table and seed it 

from pyspark.sql.functions import max as spark_max

current_max = df.agg(spark_max("OrderDate")).collect()[0][0]
print("Current max OrderDate in silver_sales : ", current_max)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# create a control table 

spark.sql("""
CREATE TABLE IF NOT EXISTS dp700_lakehouse.dbo.etl_watermark (
    table_name STRING,
    watermark_column STRING,
    last_loaded_value DATE,
    updated_at TIMESTAMP
) USING DELTA
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# seed/reset the watermark row for silver_sales

from pyspark.sql.functions import current_timestamp

spark.sql("DELETE FROM dp700_lakehouse.dbo.etl_watermark where table_name = 'silver_sales' ")

watermark_df = spark.createDataFrame(
    [("silver_sales","OrderDate",current_max)],
    ["table_name","watermark_column","last_loaded_value"]
).withColumn("updated_at",current_timestamp() )

watermark_df.write.format("delta").mode("append").saveAsTable("dp700_lakehouse.dbo.etl_watermark")
spark.table("dp700_lakehouse.dbo.etl_watermark").show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# simulate a new incremental batch arriving

from datetime import timedelta

new_date_1 = current_max + timedelta(days=1)
new_date_2 = current_max + timedelta(days=2)

new_rows = [
    ("SO99001",1,new_date_1,"Test Incremental Customer 1" , "test1@example.com","Mountain Bike",2,1200.00,96.00),
    ("SO99002",1,new_date_2,"Test Incremental Customer 2" , "test2@example.com","Road Bike",1,950.00,76.00 )
]

columns = ["SalesOrderNumber","SalesOrderLineNUmber","OrderDate","CustomerName","EmailAddress","Item","Quantity","UnitPrice","TaxAmount"]

incr_df = spark.createDataFrame(new_rows,columns)

incr_df.write.mode("overwrite").option("header",True).csv("Files/bronze/sales_raw_incremental")

incr_df.show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read incrementally , apply watermark logic

from pyspark.sql.functions import col,to_date

# Get current water mark 

watermark_row = spark.sql("""
    SELECT last_loaded_value
    FROM dp700_lakehouse.dbo.etl_watermark
    WHERE table_name = 'silver_sales'
""").collect()[0]

last_watermark = watermark_row["last_loaded_value"]
print("Watermark before this run :" , last_watermark)

# read from both bronze folders (original + newly arrived) ,as if bronze just keeps accumulating files

raw_original = spark.read.option("header",True).csv("Files/bronze/sales_raw")
raw_incremental = spark.read.option("header",True).csv("Files/bronze/sales_raw_incremental")

raw_combined = raw_original.unionByName(raw_incremental) \
                            .withColumn("OrderDate", to_date(col("OrderDate")))
# the watermark filter : only rows strictly newer than whats already been loaded

new_batch = raw_combined.filter(col("OrderDate") > last_watermark )

print(f"Rows newer than watermark ({last_watermark}) : " , new_batch.count())

new_batch.select("SalesOrderNumber", "SalesOrderLineNumber","OrderDate").show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("dp700_lakehouse.dbo.silver_sales").count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# cleansing of new batch and merging

new_batch_clean = new_batch.dropDuplicates()
new_batch_clean = new_batch_clean.dropna(subset=["SalesOrderNumber" , "CustomerName" ,"OrderDate"])

new_row_count = new_batch_clean.count()
print(f"New batch rows after cleaning : {new_row_count}")

if new_row_count > 0 : 
    new_batch_clean.createOrReplaceTempView("new_batch_clean_view")

    spark.sql("""
        MERGE INTO dp700_lakehouse.dbo.silver_sales AS target
        USING new_batch_clean_view as source
        ON target.SalesOrderNumber = source.SalesOrderNumber
            AND target.SalesOrderLineNumber = source.SalesOrderLineNumber
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    new_max_date = new_batch_clean.agg(spark_max("OrderDate")).collect()[0][0]

    spark.sql(f"""
        UPDATE dp700_lakehouse.dbo.etl_watermark
        SET last_loaded_value = DATE('{new_max_date}'),updated_at = CURRENT_TIMESTAMP
        WHERE table_name = 'silver_sales'
    """)

    print(f"Merged {new_row_count} row(s) . Watermark advanced to {new_max_date}. ")
else :
    print("No new rows found - watermark left unchanged. This run is a safe no-op.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("silver_sales row count now : " , spark.table("dp700_lakehouse.dbo.silver_sales").count())
spark.table("dp700_lakehouse.dbo.etl_watermark").show(truncate = False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# shortcut note book

lakehouse_count = spark.table("dp700_lakehouse.dbo.Sales").count()
print("Row count via Lakehouse shortcut:" , lakehouse_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(mssparkutils.fs.ls("Tables/dbo/Sales"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

files = mssparkutils.fs.ls("Tables/dbo/Sales")
for f in files:
    print(f"name: {f.name:30s} isDir: {str(f.isDir):6s} size: {f.size}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

delta_log_files = mssparkutils.fs.ls("Tables/dbo/Sales/_delta_log")
for f in delta_log_files:
    print(f"name: {f.name:40s} isDir: {str(f.isDir):6s} size: {f.size}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

data_files = mssparkutils.fs.ls("Tables/dbo/Sales/17F012AC-10B3-4A92-BCCD-10C2621B9E7F")
for f in data_files:
    print(f"name: {f.name:40s} isDir: {str(f.isDir):6s} size: {f.size}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
