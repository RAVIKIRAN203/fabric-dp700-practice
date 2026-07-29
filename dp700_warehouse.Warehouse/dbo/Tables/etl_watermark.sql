CREATE TABLE [dbo].[etl_watermark] (

	[table_name] varchar(100) NULL, 
	[watermark_column] varchar(100) NULL, 
	[last_loaded_value] date NULL, 
	[updated_at] datetime2(6) NULL
);