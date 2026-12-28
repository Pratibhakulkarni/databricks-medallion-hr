# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Employee dimension with SCD Type 2
# MAGIC History is kept in `dim_employee` (`effective_from`, `effective_to`, `is_current`) using Delta MERGE.
# MAGIC To see history: run `03b_simulate_changes`, then re-run notebooks 01, 02 and this one.

# COMMAND ----------

import os, sys
ROOT = os.path.abspath(os.path.join(os.getcwd(), '..'))
if ROOT not in sys.path:
    sys.path.append(ROOT)

from src.config import t
from src.scd2 import apply_scd2

# COMMAND ----------

updates = spark.table(t('silver_employees')).select(
    'emp_id', 'full_name', 'email', 'department', 'salary', 'manager_id', 'hire_date')

apply_scd2(spark, updates, t('dim_employee'), key='emp_id', tracked=('department', 'salary'))

# COMMAND ----------

spark.sql(f'''
  SELECT is_current, COUNT(*) AS rows
  FROM {t('dim_employee')}
  GROUP BY is_current
''').show()

# COMMAND ----------

# Employees with more than one version (appears after the changes file has been processed)
display(spark.sql(f'''
  SELECT emp_id, department, salary, effective_from, effective_to, is_current
  FROM {t('dim_employee')}
  WHERE emp_id IN (SELECT emp_id FROM {t('dim_employee')} GROUP BY emp_id HAVING COUNT(*) > 1)
  ORDER BY emp_id, effective_from
  LIMIT 20
'''))
