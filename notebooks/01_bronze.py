# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Bronze: raw ingestion
# MAGIC * Source A: CSV files in the landing volume (SFTP-style drop). Only files not yet loaded are read.
# MAGIC * Source B: REST API (falls back to a bundled sample file if the API is unreachable, and says so).
# MAGIC Bronze keeps every column as a string, untouched, plus `_ingest_ts` and `_source_file`.

# COMMAND ----------

import os, sys, json
ROOT = os.path.abspath(os.path.join(os.getcwd(), '..'))
if ROOT not in sys.path:
    sys.path.append(ROOT)

from pyspark.sql import functions as F
from src.config import EMPLOYEE_DIR, API_URL, API_FALLBACK_FILE, t
from src.api_client import fetch_users

BRONZE_EMP = t('bronze_employees')
BRONZE_API = t('bronze_api_users')

# COMMAND ----------

# MAGIC %md ## Source A: employee CSV files (incremental - skips files already loaded)

# COMMAND ----------

all_files = sorted(f.name for f in dbutils.fs.ls(EMPLOYEE_DIR) if f.name.endswith('.csv'))
already_loaded = set()
if spark.catalog.tableExists(BRONZE_EMP):
    already_loaded = {r[0] for r in spark.table(BRONZE_EMP).select('_source_file').distinct().collect()}

to_load = [name for name in all_files if name not in already_loaded]
print('new files to load:', to_load)

if to_load:
    raw = spark.read.option('header', True).csv([f'{EMPLOYEE_DIR}/{name}' for name in to_load])
    bronze = (raw
              .withColumn('_ingest_ts', F.current_timestamp())
              .withColumn('_source_file', F.element_at(F.split(F.col('_metadata.file_path'), '/'), -1)))
    bronze.write.format('delta').mode('append').saveAsTable(BRONZE_EMP)

print('bronze_employees rows:', spark.table(BRONZE_EMP).count())

# COMMAND ----------

# MAGIC %md ## Source B: REST API (stored as raw JSON strings)

# COMMAND ----------

records, source = fetch_users(API_URL, fallback_path=os.path.join(ROOT, API_FALLBACK_FILE))
print(f'{len(records)} records, source = {source}')

api_df = (spark.createDataFrame([(json.dumps(r),) for r in records], 'raw_json string')
          .withColumn('_ingest_ts', F.current_timestamp())
          .withColumn('_source', F.lit(source)))
api_df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').saveAsTable(BRONZE_API)
display(spark.table(BRONZE_API))
