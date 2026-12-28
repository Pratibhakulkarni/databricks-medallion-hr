from src.data_gen import generate_changes, generate_employees


def test_generator_injects_expected_bad_rows_and_duplicates():
    df, bad_ids = generate_employees(n=10_000, seed=1, bad_fraction=0.03, duplicate_rows=100)
    assert len(df) == 10_100
    assert df['emp_id'].nunique() == 10_000
    assert df['email'].isna().sum() == 100
    assert (df['salary'] < 0).sum() == 100
    assert (df['department'] == 'UNKNOWN').sum() == 100
    assert len(bad_ids) == 300
    changes = generate_changes(df, bad_ids, n_changes=20)
    assert len(changes) == 20 and not set(changes['emp_id']) & bad_ids
