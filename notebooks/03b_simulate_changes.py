# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03b - Simulate department and salary changes (for the SCD Type 2 demo)
# MAGIC Writes `employees_003_changes.csv` for 50 employees. Then re-run 01_bronze, 02_silver, 03_dim_scd2.

# COMMAND ----------

import os, sys
ROOT = os.path.abspath(os.path.join(os.getcwd(), '..'))
if ROOT not in sys.path:
    sys.path.append(ROOT)

from src.config import EMPLOYEE_DIR
from src.data_gen import generate_employees, generate_changes

# COMMAND ----------

df, bad_ids = generate_employees(n=200_000, seed=42, bad_fraction=0.03, duplicate_rows=500)  # same seed as notebook 00
changes = generate_changes(df, bad_ids, n_changes=50)
changes.to_csv(f'{EMPLOYEE_DIR}/employees_003_changes.csv', index=False)
print('changed employees:', len(changes))
