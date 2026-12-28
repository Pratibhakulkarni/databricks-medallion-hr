# Medallion Lakehouse Pipeline on Databricks (HR data)

This project implements an employee data pipeline using PySpark, Delta Lake and Databricks. Employee records are ingested from CSV files and a REST API, processed through Bronze, Silver and Gold layers, and validated using data quality checks. Invalid records are moved to a quarantine table along with the reasons for rejection. The project also demonstrates SCD Type 2 to maintain employee history and uses Databricks Workflows to orchestrate the pipeline.

All data is synthetic (generated in `src/data_gen.py`). No real employee data is used.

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
| Rows read from CSV (incl. duplicates) | 200,500 |
| Unique employees | 200,000 |
| Quarantined rows (and %) | 6,000 (3%) |
| Employees with history | 50 |


##  Design Decisions and Future Improvements

* **Keeping raw data in Bronze:** I decided to store the incoming employee records as raw strings in the Bronze layer instead of converting everything immediately. This helped preserve the original data and made it easier to investigate issues when records failed validation in the Silver layer.

* **Handling duplicates and invalid records separately:** During ingestion and validation, I wanted to avoid losing records that didn't meet the expected conditions. So I implemented deduplication and data quality checks in the Silver layer. Records that failed validation were moved to a separate quarantine table along with the specific rules they violated. This also made it easier to understand why certain records were excluded from further processing.

* **Using SCD Type 2 for employee history:** Instead of simply overwriting employee details whenever they changed, I used SCD Type 2 to maintain historical versions in the employee dimension table. This allows us to track changes over time, such as an employee moving to a different department or receiving a salary update.

* **Using Delta Lake MERGE:** I used MERGE for the dimension table so that existing employee records could be updated and new records inserted based on the incoming changes. This also helped implement the SCD Type 2 logic without rebuilding the entire dimension table for every run.

* **Handling API availability:** The pipeline supports employee data ingestion from a REST API. I also included a sample API response as a fallback so that the pipeline could still be demonstrated when the external API was unavailable.

* **Orchestrating the pipeline with Databricks Workflows:** I separated the pipeline into individual tasks for Bronze, Silver, dimension processing and Gold. This made it easier to track execution, identify which stage failed and rerun failed tasks without manually executing every notebook.

## Future Improvements

* Replace the current file-based ingestion approach with Auto Loader for handling new files incrementally.
* Add more robust API error handling, logging and retry mechanisms.
* Configure Unity Catalog permissions to manage access to tables across different layers.
* Explore Lakeflow Declarative Pipelines for managing data quality expectations and pipeline monitoring.