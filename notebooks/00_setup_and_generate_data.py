# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Setup and synthetic source data
# MAGIC Creates the schema and landing volume, then writes ~200K synthetic employee records (with injected
# MAGIC quality problems and duplicates) as two CSV files. These files stand in for an SFTP drop.
# MAGIC Edit `src/config.py` first if your catalog is not called `workspace`.

# COMMAND ----------

import os, sys
ROOT = os.path.abspath(os.path.join(os.getcwd(), '..'))   # repo root (notebooks/ lives one level down)
if ROOT not in sys.path:
    sys.path.append(ROOT)

from src.config import CATALOG, SCHEMA, VOLUME, EMPLOYEE_DIR
from src.data_gen import generate_employees, split_into_files

# COMMAND ----------

spark.sql(f'CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}')
spark.sql(f'CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}')
dbutils.fs.mkdirs(EMPLOYEE_DIR)

# COMMAND ----------

df, bad_ids = generate_employees(n=200_000, seed=42, bad_fraction=0.03, duplicate_rows=500)
for i, part in enumerate(split_into_files(df, parts=2), start=1):
    part.to_csv(f'{EMPLOYEE_DIR}/employees_{i:03d}.csv', index=False)

print('rows written (incl. duplicates):', len(df))
print('unique employees:', df['emp_id'].nunique())
print('employees with an injected problem:', len(bad_ids))
print('files:', [f.name for f in dbutils.fs.ls(EMPLOYEE_DIR)])
