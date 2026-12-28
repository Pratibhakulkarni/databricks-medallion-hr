# Medallion Lakehouse Pipeline on Databricks (HR data)

An end-to-end Bronze / Silver / Gold pipeline built with PySpark and Delta Lake. It ingests employee records from
CSV files (an SFTP-style drop) and a REST API, validates them with data quality rules, quarantines bad records with
the reason, keeps history with SCD Type 2 (Delta MERGE), publishes Gold tables, and runs as a 4-task Databricks
Workflow. Transformations are unit-tested with pytest and checked by GitHub Actions on every push and pull request.

> All data is synthetic (generated in `src/data_gen.py`). No real employee data is used.

## Architecture

```mermaid
flowchart LR
  A[CSV files<br/>SFTP-style drop] --> B[(Bronze<br/>raw strings + lineage)]
  X[REST API] --> B
  B --> S[(Silver<br/>typed, de-duplicated, validated)]
  S --> Q[(quarantine_employees<br/>+ failed_rules)]
  S --> D[(dim_employee<br/>SCD Type 2 via MERGE)]
  D --> G[(Gold<br/>headcount, hires per year)]
  W{{Databricks Workflow<br/>retries + alerts}} -.-> B
  W -.-> S
  W -.-> D
  W -.-> G
```

## Data quality rules (7)

| Rule | Type |
|---|---|
| emp_id_not_null | null check |
| email_not_null | null check |
| email_format | format check |
| salary_positive | range check |
| salary_upper_bound | range check |
| hire_date_not_future | range check |
| dept_allowed | allowed values |

Rows failing any rule go to `quarantine_employees` with the failed rule names. Run summaries are appended to `dq_run_log`.

## Repository layout

```
notebooks/   00 setup + data, 01 bronze, 02 silver, 03 dim_scd2, 03b simulate changes, 04 gold
src/         config, data_gen, api_client, transforms (DQ rules), scd2
tests/       pytest unit tests (10)
docs/        source-to-target mapping, data dictionary, workflow setup
data/        sample API response used as an explicit fallback
.github/     CI workflow (pytest on push and pull request)
```

## How to run

1. Create a Databricks Free Edition workspace and add this repo as a Git folder (or import the notebooks).
2. Edit `src/config.py` if your catalog is not `workspace`.
3. Run `00_setup_and_generate_data`, then `01_bronze`, `02_silver`, `03_dim_scd2`, `04_gold`.
4. SCD Type 2 demo: run `03b_simulate_changes`, then re-run 01, 02 and 03 and look at the history query at the bottom of 03.
5. Create the Workflow described in `docs/workflow.md`.

Run the tests locally: `pip install -r requirements-dev.txt` then `pytest -q` (needs Java 17 for PySpark).

## Results from my run

Fill this in with your own numbers after running (query `dq_run_log` and the tables):

| Metric | Value |
|---|---|
| Rows read from CSV (incl. duplicates) | _fill in_ |
| Unique employees | _fill in_ |
| Quarantined rows (and %) | _fill in_ |
| Employees with more than one dimension row after the changes file | _fill in_ |
| Workflow run | _add screenshot to docs/_ |

## Design decisions and next steps

* Bronze stores raw strings so nothing is lost; typing and validation happen in Silver.
* Files already loaded are skipped by file name; Auto Loader would be the production-grade way to do this.
* Next: Auto Loader for incremental ingestion, Unity Catalog permissions on the tables, Delta Live Tables / Lakeflow expectations for the quality rules.
