from src.transforms import apply_dq_rules, clean_columns, dedupe_latest

COLS = ['emp_id', 'full_name', 'email', 'department', 'salary', 'hire_date', 'manager_id']


def good_row(**overrides):
    row = {'emp_id': 1, 'full_name': 'Asha Rao', 'email': 'asha@example.com',
           'department': 'HR', 'salary': 500000, 'hire_date': '2020-01-15', 'manager_id': 10}
    row.update(overrides)
    return tuple(row[c] for c in COLS)


def typed_df(spark, *rows):
    """DataFrame with proper types, as it looks after clean_columns."""
    schema = ('emp_id int, full_name string, email string, department string, '
              'salary int, hire_date string, manager_id int')
    df = spark.createDataFrame(list(rows), schema)
    return df.withColumn('hire_date', df['hire_date'].cast('date'))


def failed_rules_for(spark, **overrides):
    valid, quarantine = apply_dq_rules(typed_df(spark, good_row(**overrides)))
    rows = quarantine.collect()
    return valid.count(), (rows[0]['failed_rules'] if rows else None)


def test_clean_columns_casts_types(spark):
    raw = spark.createDataFrame([('1', 'x', 'a@b.com', 'HR', '500000', '2020-01-15', '10')], COLS)
    types = dict(clean_columns(raw).dtypes)
    assert types['emp_id'] == 'int' and types['salary'] == 'int'
    assert types['hire_date'] == 'date' and types['manager_id'] == 'int'


def test_clean_columns_standardises_text(spark):
    raw = spark.createDataFrame([('1', '  asha RAO ', ' A@X.COM ', ' HR ', '1', '2020-01-15', '1')], COLS)
    row = clean_columns(raw).first()
    assert row['email'] == 'a@x.com'
    assert row['full_name'] == 'Asha Rao'
    assert row['department'] == 'HR'


def test_dedupe_keeps_latest_ingest(spark):
    df = spark.createDataFrame(
        [(1, 'old', '2026-01-01', 'a.csv'), (1, 'new', '2026-01-02', 'b.csv'), (2, 'x', '2026-01-01', 'a.csv')],
        ['emp_id', 'v', '_ingest_ts', '_source_file'])
    out = {r['emp_id']: r['v'] for r in dedupe_latest(df).collect()}
    assert out == {1: 'new', 2: 'x'}


def test_valid_row_passes_all_rules(spark):
    valid_count, failed = failed_rules_for(spark)
    assert valid_count == 1 and failed is None


def test_null_email_is_quarantined(spark):
    valid_count, failed = failed_rules_for(spark, email=None)
    assert valid_count == 0 and 'email_not_null' in failed


def test_bad_email_format_is_quarantined(spark):
    valid_count, failed = failed_rules_for(spark, email='not-an-email')
    assert valid_count == 0 and 'email_format' in failed


def test_negative_salary_is_quarantined(spark):
    valid_count, failed = failed_rules_for(spark, salary=-100)
    assert valid_count == 0 and 'salary_positive' in failed


def test_unknown_department_is_quarantined(spark):
    valid_count, failed = failed_rules_for(spark, department='UNKNOWN')
    assert valid_count == 0 and 'dept_allowed' in failed


def test_future_hire_date_is_quarantined(spark):
    valid_count, failed = failed_rules_for(spark, hire_date='2999-01-01')
    assert valid_count == 0 and 'hire_date_not_future' in failed
