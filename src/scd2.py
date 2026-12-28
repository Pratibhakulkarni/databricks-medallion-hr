"""SCD Type 2 load for the employee dimension using Delta MERGE."""
from pyspark.sql import functions as F


def apply_scd2(spark, updates, target, key='emp_id', tracked=('department', 'salary')):
    """Maintain a history table.

    Columns added: effective_from, effective_to, is_current.
    Step 1: close the current row of any employee whose tracked columns changed (MERGE).
    Step 2: insert a new current row for new employees and for the ones just closed.
    """
    from delta.tables import DeltaTable  # available on Databricks

    def with_scd_columns(df):
        return (df.withColumn('effective_from', F.current_date())
                  .withColumn('effective_to', F.lit(None).cast('date'))
                  .withColumn('is_current', F.lit(True)))

    if not spark.catalog.tableExists(target):
        with_scd_columns(updates).write.format('delta').saveAsTable(target)
        return

    dim = DeltaTable.forName(spark, target)
    changed = ' OR '.join(f'NOT (d.{c} <=> u.{c})' for c in tracked)
    (dim.alias('d')
        .merge(updates.alias('u'), f'd.{key} = u.{key} AND d.is_current = true')
        .whenMatchedUpdate(condition=changed,
                           set={'is_current': 'false', 'effective_to': 'current_date()'})
        .execute())

    current_keys = spark.table(target).filter('is_current = true').select(key)
    new_rows = updates.join(current_keys, key, 'left_anti')
    with_scd_columns(new_rows).write.format('delta').mode('append').saveAsTable(target)
