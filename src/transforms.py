"""Silver-layer transformations and data quality rules (PySpark)."""
from pyspark.sql import Window
from pyspark.sql import functions as F

ALLOWED_DEPARTMENTS = ('Engineering', 'HR', 'Finance', 'Sales', 'Support', 'Marketing')

# rule name -> SQL condition that must be TRUE for the row to be valid
DQ_RULES = {
    'emp_id_not_null': 'emp_id IS NOT NULL',                                   # null check
    'email_not_null': 'email IS NOT NULL',                                     # null check
    'email_format': "email LIKE '%@%.%'",                                      # format check
    'salary_positive': 'salary > 0',                                           # range check
    'salary_upper_bound': 'salary < 10000000',                                 # range check
    'dept_allowed': 'department IN (' + ', '.join(f"'{d}'" for d in ALLOWED_DEPARTMENTS) + ')',  # allowed values
    'hire_date_not_future': 'hire_date <= current_date()',                     # range check
}


def clean_columns(df):
    """Cast the all-string Bronze columns to proper types and standardise text."""
    return (df
            .withColumn('emp_id', F.col('emp_id').cast('int'))
            .withColumn('salary', F.col('salary').cast('int'))
            .withColumn('manager_id', F.col('manager_id').cast('int'))
            .withColumn('hire_date', F.to_date('hire_date'))
            .withColumn('email', F.lower(F.trim('email')))
            .withColumn('full_name', F.initcap(F.trim('full_name')))
            .withColumn('department', F.trim('department')))


def dedupe_latest(df, key='emp_id', order_cols=('_ingest_ts', '_source_file')):
    """Keep one row per key: the most recently ingested (ties broken by file name)."""
    w = Window.partitionBy(key).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn('_rn', F.row_number().over(w)).filter('_rn = 1').drop('_rn')


def _passes(condition):
    # NULL results count as failures
    return F.coalesce(F.expr(condition), F.lit(False))


def apply_dq_rules(df, rules=None):
    """Split a DataFrame into (valid, quarantine). Quarantine rows carry the names of all failed rules."""
    rules = rules or DQ_RULES
    all_ok = F.lit(True)
    for condition in rules.values():
        all_ok = all_ok & _passes(condition)
    failed = F.concat_ws(',', *[F.when(~_passes(cond), F.lit(name)) for name, cond in rules.items()])
    valid = df.filter(all_ok)
    quarantine = df.filter(~all_ok).withColumn('failed_rules', failed)
    return valid, quarantine


def headcount_by_department(dim_current):
    return dim_current.groupBy('department').agg(
        F.count('*').alias('headcount'),
        F.round(F.avg('salary'), 0).alias('avg_salary'))


def hires_per_year(silver):
    return silver.groupBy(F.year('hire_date').alias('hire_year')).agg(F.count('*').alias('hires'))
