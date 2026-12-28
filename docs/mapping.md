# Source-to-target mapping

| Source | Source column | Bronze (`bronze_employees`) | Silver (`silver_employees`) | Transformation / rule |
|---|---|---|---|---|
| employees_*.csv | emp_id | emp_id (string) | emp_id (int) | cast; rule `emp_id_not_null` |
| employees_*.csv | full_name | full_name (string) | full_name | trim, initcap |
| employees_*.csv | email | email (string) | email | trim, lower; rules `email_not_null`, `email_format` |
| employees_*.csv | department | department (string) | department | trim; rule `dept_allowed` |
| employees_*.csv | salary | salary (string) | salary (int) | cast; rules `salary_positive`, `salary_upper_bound` |
| employees_*.csv | hire_date | hire_date (string) | hire_date (date) | to_date; rule `hire_date_not_future` |
| employees_*.csv | manager_id | manager_id (string) | manager_id (int) | cast |
| (added) | - | _ingest_ts, _source_file | _ingest_ts, _source_file | lineage columns |

| Silver | Target | Logic |
|---|---|---|
| silver_employees | dim_employee | SCD Type 2 on `department` and `salary` via Delta MERGE; adds effective_from, effective_to, is_current |
| dim_employee (current rows) | gold_headcount_by_dept | count and average salary per department |
| silver_employees | gold_hires_per_year | hires grouped by year of hire_date |
| REST API users (raw JSON) | silver_api_contacts | id, name, email, city, company extracted from JSON |

De-duplication: one row per `emp_id`, the most recently ingested row wins (ties broken by file name).
Failed rows: written to `quarantine_employees` with a comma-separated `failed_rules` column.
