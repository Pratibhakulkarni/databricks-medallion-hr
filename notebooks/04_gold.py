# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Gold: business-ready tables
# MAGIC Headcount and average salary per department (current employees only) and hires per year.

# COMMAND ----------

import os, sys
ROOT = os.path.abspath(os.path.join(os.getcwd(), '..'))
if ROOT not in sys.path:
    sys.path.append(ROOT)

from src.config import t
from src.transforms import headcount_by_department, hires_per_year

# COMMAND ----------

dim_current = spark.table(t('dim_employee')).filter('is_current = true')
headcount_by_department(dim_current).write.format('delta').mode('overwrite').saveAsTable(t('gold_headcount_by_dept'))
hires_per_year(spark.table(t('silver_employees'))).write.format('delta').mode('overwrite').saveAsTable(t('gold_hires_per_year'))

display(spark.table(t('gold_headcount_by_dept')).orderBy('department'))
display(spark.table(t('gold_hires_per_year')).orderBy('hire_year'))
