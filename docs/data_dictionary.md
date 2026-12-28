# Data dictionary

## bronze_employees (raw, all strings)
emp_id, full_name, email, department, salary, hire_date, manager_id, `_ingest_ts` (timestamp the file was loaded), `_source_file` (file name).

## bronze_api_users
raw_json (one API record as JSON text), `_ingest_ts`, `_source` (`api` or `fallback_file`).

## silver_employees
| Column | Type | Description |
|---|---|---|
| emp_id | int | Employee identifier (unique) |
| full_name | string | Name, title-cased |
| email | string | Lower-case email |
| department | string | One of Engineering, HR, Finance, Sales, Support, Marketing |
| salary | int | Annual salary in INR (must be > 0 and < 10,000,000) |
| hire_date | date | Date of joining (not in the future) |
| manager_id | int | Manager's emp_id |
| _ingest_ts, _source_file | timestamp, string | Lineage |

## quarantine_employees
Same columns as silver_employees plus `failed_rules` (comma-separated rule names).

## dim_employee (SCD Type 2)
emp_id, full_name, email, department, salary, manager_id, hire_date, `effective_from` (date), `effective_to` (date, null while current), `is_current` (boolean).

## dq_run_log
run_ts, target, bronze_rows, unique_rows, valid_rows, quarantined_rows, quarantine_pct.

## gold_headcount_by_dept
department, headcount, avg_salary (current employees only).

## gold_hires_per_year
hire_year, hires.

## silver_api_contacts
contact_id, full_name, email, city, company, _source, _ingest_ts.
