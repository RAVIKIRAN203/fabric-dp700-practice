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
print("Hello fabric")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

data = [ 
    ("New Years day" , "2026-01-01"),
    ("Republic day" , "2026-01-26"),
    ("Independence day","2026-08-15")
]

columns = ["HolidayName" , "HolidayDate"]

df = spark.createDataFrame(data,columns)
df.write.format("delta").mode("overwrite").saveAsTable("PublicHolidays")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("SELECT * FROM PublicHolidays"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

data2 = [
    ("Alice",95000),
    ("Bob",87000),
    ("Carol",102000)
]
columns2 = ["EmployeeName","Salary"]

df2 = spark.createDataFrame(data2,columns2)
df2.write.format("delta").mode("overwrite").saveAsTable("Salaries")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df2.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

holiday_year = "2026"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(f"Filtering holidays for year: {holiday_year}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

try:
    # this dataframe is not there 
    df3.show()
except Exception as e:
    mssparkutils.notebook.exit(f"Failed: {str(e)}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
