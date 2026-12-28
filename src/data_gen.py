"""Synthetic HR/employee data with deliberately injected quality problems.

Pure pandas/numpy, so it can run on a laptop or in a Databricks notebook.
"""
import numpy as np
import pandas as pd

DEPARTMENTS = ['Engineering', 'HR', 'Finance', 'Sales', 'Support', 'Marketing']

FIRST_NAMES = [
    'Aarav', 'Vihaan', 'Aditya', 'Arjun', 'Rohan', 'Kabir', 'Ishaan', 'Reyansh', 'Rahul', 'Karan',
    'Ananya', 'Diya', 'Priya', 'Neha', 'Isha', 'Kavya', 'Meera', 'Sneha', 'Pooja', 'Riya',
    'Suresh', 'Ramesh', 'Anil', 'Vijay', 'Manoj', 'Sunita', 'Lakshmi', 'Deepa', 'Asha', 'Nandini',
]
LAST_NAMES = [
    'Sharma', 'Verma', 'Gupta', 'Iyer', 'Nair', 'Reddy', 'Rao', 'Patil', 'Kulkarni', 'Joshi',
    'Mehta', 'Shah', 'Kapoor', 'Singh', 'Das', 'Banerjee', 'Menon', 'Pillai', 'Desai', 'Bhat',
]


def generate_employees(n=200_000, seed=42, bad_fraction=0.03, duplicate_rows=500):
    """Return (dataframe, bad_ids).

    - n unique employees (emp_id 1..n)
    - bad_fraction of them get ONE injected problem: null email, negative salary, or unknown department
    - duplicate_rows exact copies of GOOD rows are appended (the pipeline must de-duplicate them)
    """
    rng = np.random.default_rng(seed)
    emp_id = np.arange(1, n + 1)
    first = rng.choice(FIRST_NAMES, n)
    last = rng.choice(LAST_NAMES, n)
    hire_dates = pd.Timestamp('2018-01-01') + pd.to_timedelta(rng.integers(0, 365 * 8, n), unit='D')

    df = pd.DataFrame({
        'emp_id': emp_id,
        'full_name': [f'{a} {b}' for a, b in zip(first, last)],
        'email': [f'{a.lower()}.{b.lower()}{i}@example.com' for a, b, i in zip(first, last, emp_id)],
        'department': rng.choice(DEPARTMENTS, n),
        'salary': rng.integers(300_000, 3_000_000, n),
        'hire_date': hire_dates.strftime('%Y-%m-%d'),
        'manager_id': rng.integers(1, 2001, n),
    })

    k = int(n * bad_fraction)
    bad_idx = rng.choice(n, k, replace=False)
    third = k // 3
    df.loc[bad_idx[:third], 'email'] = None
    df.loc[bad_idx[third:2 * third], 'salary'] = -100
    df.loc[bad_idx[2 * third:3 * third], 'department'] = 'UNKNOWN'
    bad_ids = set(int(x) for x in df.loc[bad_idx[:3 * third], 'emp_id'])

    good_idx = np.setdiff1d(np.arange(n), bad_idx)
    dup_idx = rng.choice(good_idx, min(duplicate_rows, len(good_idx)), replace=False)
    df = pd.concat([df, df.iloc[dup_idx]], ignore_index=True)
    return df, bad_ids


def split_into_files(df, parts=2):
    """Split into roughly equal chunks, one per output file."""
    size = -(-len(df) // parts)  # ceiling division
    return [df.iloc[i * size:(i + 1) * size] for i in range(parts)]


def generate_changes(df, bad_ids, n_changes=50, seed=7):
    """Rows for employees whose department and salary changed (used to demo SCD Type 2)."""
    rng = np.random.default_rng(seed)
    good = df[~df['emp_id'].isin(bad_ids)].drop_duplicates('emp_id')
    chosen = good.sample(n_changes, random_state=seed).copy()
    new_dept = []
    for current in chosen['department']:
        options = [d for d in DEPARTMENTS if d != current]
        new_dept.append(options[int(rng.integers(0, len(options)))])
    chosen['department'] = new_dept
    chosen['salary'] = (chosen['salary'] * 1.10).round().astype(int)
    return chosen
