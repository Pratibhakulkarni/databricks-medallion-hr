# Databricks Workflow setup

Create a job in Jobs & Pipelines with four tasks, each a notebook task pointing at the notebook in your Git folder:

| Order | Task name | Notebook | Depends on |
|---|---|---|---|
| 1 | bronze | notebooks/01_bronze | - |
| 2 | silver | notebooks/02_silver | bronze |
| 3 | dim_scd2 | notebooks/03_dim_scd2 | silver |
| 4 | gold | notebooks/04_gold | dim_scd2 |

Settings: retries = 2 per task, email notification on failure, a daily schedule (or manual).
Run notebooks 00 once before the first run.

Troubleshooting exercise: rename a table in one notebook, run the job, open the failed task's output, read the
error, fix and use Repair run. Take a screenshot of a successful run and save it in `docs/` for the README.
