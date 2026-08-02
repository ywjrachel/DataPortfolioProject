# Databricks notebook source
# MAGIC %md
# MAGIC # **Newly Extended Material (NEM) v1.0**
# MAGIC This notebook demonstrates how to extract material related data from z2L

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Import necessary libraries
# MAGIC Import necessary libraries for data handling

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import date_sub, date_format, current_date, lit, when, col, current_timestamp, from_utc_timestamp, to_date
from datetime import datetime, timedelta, timezone
import pytz # Important for accurate timezone handling

# COMMAND ----------

# MAGIC %run "/Workspace/Shared/_Include/Enable-EDL-Catalog"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Dynamic Dates

# COMMAND ----------

# Initialize SparkSession (already available in Databricks)
spark = SparkSession.builder.appName("DailyRefresh").getOrCreate()

# COMMAND ----------

# Configure Spark Session Timezone
spark.conf.set("spark.sql.session.timeZone", "Asia/Kuala_Lumpur")

# Get current time in UTC+8 (using Python for precise control)
current_utc_timestamp = datetime.now(timezone.utc)

# Convert to UTC+8 (e.g., 'Asia/Kuala_Lumpur' for Malaysia)
malaysia_timezone = pytz.timezone('Asia/Kuala_Lumpur')
current_datetime_utc8 = current_utc_timestamp.replace(tzinfo=pytz.utc).astimezone(malaysia_timezone)

# Extract day of the week (Monday=0, Tuesday=1, ..., Sunday=6) and hour
current_day_of_week_utc8 = current_datetime_utc8.weekday()
current_hour_utc8 = current_datetime_utc8.hour

# Print current date in UTC+8 in %Y%m%d format
print(f"Current UTC+8 Date: {current_datetime_utc8.strftime('%Y%m%d')}")  # yyyyMMdd

# Define your dynamic date logic
start_date_obj = None
end_date_obj = None

# If running on Monday (0)
if current_day_of_week_utc8 == 0:
    # Always pull Friday to Sunday for Monday runs as per requirement
    end_date_obj = current_datetime_utc8.date() - timedelta(days=1) # Sunday
    start_date_obj = end_date_obj - timedelta(days=2) # Friday
    print(f"Capturing data from Friday to Sunday: {start_date_obj.strftime('%Y%m%d')} to {end_date_obj.strftime('%Y%m%d')}")
# If running on Tuesday to Friday (1 to 4)
elif 1 <= current_day_of_week_utc8 <= 4:
    # Always capture yesterday's data
    start_date_obj = current_datetime_utc8.date() - timedelta(days=1)
    end_date_obj = current_datetime_utc8.date() - timedelta(days=1)
    print(f"Capturing yesterday's data: {start_date_obj.strftime('%Y%m%d')}")
# Format dates for your queries
start_date_str_yyyyMMdd = start_date_obj.strftime('%Y%m%d')
end_date_str_yyyyMMdd = end_date_obj.strftime('%Y%m%d')

if start_date_obj and end_date_obj:
    start_date_str_yyyyMMdd = start_date_obj.strftime('%Y%m%d')
    end_date_str_yyyyMMdd = end_date_obj.strftime('%Y%m%d')
else:
    raise ValueError("Could not determine start and end dates based on current time and day.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Data Query

# COMMAND ----------

ref_tb = spark.sql("""
WITH FilterZHText AS (
    SELECT
        MATNR,
        MAKTX,
        MAKTG
    FROM z2l.makt
    WHERE SPRAS = '1' 
    AND MANDT = '100'
),

FilterENText AS (
    SELECT
        MATNR,
        MAKTX,
        MAKTG
    FROM z2l.makt
    WHERE SPRAS = 'E' 
    AND MANDT = '100'
),

Filteredz2lMARA AS (
    SELECT *
    FROM z2l.mara
    WHERE MTART = 'ART' 
    AND MANDT = '100'
),

FilteredMSTA AS (
    SELECT *
    FROM z2l.msta
    WHERE STATM IN ('E', 'V')
    AND ERSDA BETWEEN '{start_date_str_yyyyMMdd}' AND '{end_date_str_yyyyMMdd}'
    AND ERSDA IS NOT NULL 
    AND MANDT = '100'
),

JoinedData AS (
    SELECT 
        mara.MATNR AS Material,
        mara.MTART AS MaterialType,
        en.MAKTX AS Description,
        t001k.BUKRS AS CompanyCode,
        t001w.LAND1 AS PlantLocation,
        marc.WERKS AS Plant,
        mara.ZZDKPPRODB AS SBU,
        mara.ERSDA AS DateCreation,
        msta.ERSDA AS DateExtended,
        msta.STATM AS View,
        zh.MAKTX AS BDTextChinese,
        zh.MAKTG AS MatChinese
    FROM FilteredMSTA msta
    INNER JOIN Filteredz2lMARA mara ON mara.MATNR = msta.MATNR
    INNER JOIN z2l.marc marc ON marc.MATNR = msta.MATNR AND marc.WERKS = msta.WERKS
    INNER JOIN FilterZHText zh ON zh.MATNR = msta.MATNR
    INNER JOIN FilterENText en ON en.MATNR = msta.MATNR
    INNER JOIN z2l.t001w t001w ON t001w.BWKEY = msta.WERKS
    INNER JOIN z2l.t001k t001k ON t001k.BWKEY = msta.WERKS
)

SELECT * FROM JoinedData
""".format(start_date_str_yyyyMMdd=start_date_str_yyyyMMdd, end_date_str_yyyyMMdd=end_date_str_yyyyMMdd))
ref_tb = ref_tb.dropDuplicates()
ref_tb = ref_tb.withColumn("Refresh_Timestamp", lit(current_datetime_utc8))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Save & Export Data

# COMMAND ----------

# MAGIC %run "/Shared/_Include/SQL-Database-Connection"

# COMMAND ----------

(ref_tb.write
   .mode('overwrite')
   .jdbc(url=jdbcUrl, table='kl_lct.tc_nem_apac',
         properties=connectionProperties))

# COMMAND ----------

# MAGIC %run "/Shared/_Include/Dedicated-SQL-Pool-Connection"

# COMMAND ----------

# Write the data to Synapse in append mode
temp_dir = 'tempDirTCNEMapacreportkllct'

(ref_tb.write
 .format('com.databricks.spark.sqldw')
 .mode('append')
 .option('url', synapse_url)
 .option('dbTable', 'kl_lct.tc_nem_apac') 
 .option('tempDir', adls_url + temp_dir)
 .option('enableServicePrincipalAuth', 'true')
 .option('useAzureMSI', 'true')
 .save())

dbutils.fs.rm(adls_url + temp_dir, recurse=True)