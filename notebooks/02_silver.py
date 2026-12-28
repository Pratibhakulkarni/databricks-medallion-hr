# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Silver: clean, de-duplicate, validate
# MAGIC Types are cast, duplicates removed (latest ingest wins), 7 data quality rules applied.
# MAGIC Failing rows go to `quarantine_employees` with the names of the rules they failed.

# COMMAND ----------

import os, sys
ROOT = os.path.abspath(os.path.join(os.getcwd(), '..'))
if ROOT not in sys.path:
    sys.path.append(ROOT)

from datetime import datetime
from pyspark.sql import functions as F
from src.config import t
from src.transforms import clean_columns, dedupe_latest, apply_dq_rules, DQ_RULES

# COMMAND ----------

bronze = spark.table(t('bronze_employees'))
cleaned = clean_columns(bronze)
deduped = dedupe_latest(cleaned)
valid, quarantine = apply_dq_rules(deduped)

(valid.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
      .saveAsTable(t('silver_employees')))
(quarantine.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
           .saveAsTable(t('quarantine_employees')))

# COMMAND ----------

# MAGIC %md ## Run summary (also appended to `dq_run_log`)

# COMMAND ----------

n_bronze = bronze.count()
n_unique = deduped.count()
n_valid = spark.table(t('silver_employees')).count()
n_bad = spark.table(t('quarantine_employees')).count()
pct = round(100.0 * n_bad / n_unique, 2) if n_unique else 0.0

print(f'rules applied: {len(DQ_RULES)}')
print(f'bronze rows: {n_bronze} | after de-dup: {n_unique} | valid: {n_valid} | quarantined: {n_bad} ({pct}%)')

log_schema = ('run_ts string, target string, bronze_rows long, unique_rows long, '
              'valid_rows long, quarantined_rows long, quarantine_pct double')
log_row = [(datetime.utcnow().isoformat(), 'silver_employees', n_bronze, n_unique, n_valid, n_bad, pct)]
spark.createDataFrame(log_row, log_schema).write.format('delta').mode('append').saveAsTable(t('dq_run_log'))

display(spark.table(t('quarantine_employees')).groupBy('failed_rules').count().orderBy(F.desc('count')))

# COMMAND ----------

# MAGIC %md ## Silver for the API source (flatten the raw JSON)

# COMMAND ----------

api = spark.table(t('bronze_api_users'))
contacts = api.select(
    F.get_json_object('raw_json', '$.id').cast('int').alias('contact_id'),
    F.initcap(F.trim(F.get_json_object('raw_json', '$.name'))).alias('full_name'),
    F.lower(F.trim(F.get_json_object('raw_json', '$.email'))).alias('email'),
    F.get_json_object('raw_json', '$.address.city').alias('city'),
    F.get_json_object('raw_json', '$.company.name').alias('company'),
    '_source', '_ingest_ts')
contacts.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').saveAsTable(t('silver_api_contacts'))
display(spark.table(t('silver_api_contacts')))
