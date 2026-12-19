# Weather Pipeline

Weather forecasts change from one run to the next. This pipeline pulls a 14-day hourly forecast for one location from the [Open-Meteo API](https://open-meteo.com/) every 6 hours and keeps every run in Postgres, so you can see how the forecast for the same hour changed over time. It is a batch ETL pipeline: four separate Python stages (extract, transform, validate, load) run in order. They are scheduled by an Apache Airflow DAG (see [Orchestration with Airflow](#orchestration-with-airflow)), which also loads each run into a Delta table in Databricks (see [Databricks branch](#databricks-branch)). There, dbt models the history into a star schema (see [dbt models](#dbt-models)), and a dashboard shows how much the forecast for the same hour drifts as the run gets closer to it (see [Forecast drift dashboard](#forecast-drift-dashboard)). The first version used a small Python scheduler instead; it still works on its own (see [Run it](#run-it)) but Airflow is the recommended way to run the pipeline.

**Quick start:** to run the full pipeline, follow [Orchestration with Airflow](#orchestration-with-airflow). The standalone scheduler is in [Run it](#run-it). To see the result, go to the [Forecast drift dashboard](#forecast-drift-dashboard).

**Contents:** [Architecture](#architecture) · [Pipeline stages](#pipeline-stages) · [Design decisions](#design-decisions) · [Tech stack](#tech-stack) · [Data](#data) · [Run it](#run-it) · [Orchestration with Airflow](#orchestration-with-airflow) · [Databricks branch](#databricks-branch) · [dbt models](#dbt-models) · [Forecast drift dashboard](#forecast-drift-dashboard) · [Project layout](#project-layout) · [Limitations](#limitations)

## Architecture

```mermaid
flowchart TB
    A[Open-Meteo API] --> B[extract]
    subgraph AF["Airflow DAG: weather_pipeline_dag"]
        subgraph PY["Python & Docker"]
            B --> C[transform]
            C --> D[validate]
            D --> E[postgres_load]
            D --> F[databricks_upload]
        end
        subgraph DAB["Databricks"]
            subgraph PS["PySpark"]
                F --> G[run_notebook]
            end
            G --> H[run_dbt]
            subgraph DBT["dbt"]
                H --> I[staging]
                I --> J[marts]
            end
        end
    end
    J --> K[Databricks Dashboard]
```

Everything inside the Airflow box is scheduled by `weather_pipeline_dag`. The dashboard is not part of the DAG: it reads the marts directly. The Python tasks run in the Airflow containers. The Spark and dbt work runs in Databricks. The `dbt` command itself is started from the Airflow worker by a `BashOperator`, and the SQL it sends executes on a Databricks SQL warehouse.

## Pipeline stages

1. **Extract** (`open_api_requests.py`): calls the API with `requests`, saves the JSON response and writes the hourly data to a CSV. It adds a `fetched_at` column, stamped in UTC right after the API call returns, which identifies the run.
2. **Transform** (`transform.py`): converts `time` from text to a timestamp, from IST (Asia/Kolkata) to UTC, and `fetched_at` to a UTC timestamp.
3. **Validate** (`validate.py`): checks the transformed data: row counts (input equals output, 336 rows = 24 hours x 14 days), no nulls, values in plausible ranges, no duplicate (`time`, `fetched_at`) pairs, and a single `fetched_at` per run. Any failure exits with a non-zero code.
4. **Load** (`data_load.py`): creates the `weather_hourly_raw` table if needed and inserts the rows, skipping any that already exist (`ON CONFLICT DO NOTHING`).

Around the stages:

- **Scheduler** (`scheduler.py`, superseded by Airflow, see below): runs the four stages in order using the `schedule` library, once at startup and then on an interval set by `SCHEDULE_INTERVAL_MINUTES` (360 = 6 hours). Each stage's exit code decides whether the next one runs.
- **Postgres**: a Postgres 16 container (`postgres_db_load`, defined in `airflow/docker-compose.yaml`) with a health check. The data lives in the named Docker volume `04weatherpipeline_pgData`.

## Design decisions

- **Append-only history.** Every run adds 336 rows. The primary key is (`time`, `fetched_at`), so the same forecast hour can appear once per run.
- **Idempotent load.** Loading the same run twice inserts nothing (conflicts are skipped); a new run adds new rows.
- **Atomic load.** The table creation and insert run in one transaction, so a failed load leaves all rows or none.
- **Failure handling.** A failed stage is logged with its name and exit code, later stages do not run, and nothing is loaded. The scheduler stays alive and tries again at the next interval.
- **Retry with backoff.** Extract retries timeouts, connection errors and 5xx responses up to 5 times, waiting 5s, 10s, 20s and 40s between attempts. 4xx errors fail immediately because retrying a bad request cannot help. If every attempt fails, Extract exits non-zero and the failure handling above applies.
- **Logging.** Each stage writes its own log file to `output/`.

## Tech stack

- **Language:** Python 3.11 (standalone pipeline image)
  - `requests` 2.34.2 (API calls)
  - `pandas` 3.0.5 (transform and validate)
  - SQLAlchemy 2.1.3 with `psycopg2-binary` 2.9.13 (Postgres load)
  - `schedule` 1.2.2 (standalone scheduler)
- **Database:** Postgres 16 (the weather data, and Airflow's own metadata)
- **Containers:** Docker Compose
- **Orchestration:** Apache Airflow 3.3 (Celery executor, with Redis as the broker)
- **Lakehouse:** Databricks Free Edition
  - Delta Lake (storage)
  - PySpark (the `weather_load` notebook)
  - A SQL warehouse (runs the dbt models)
  - A Databricks dashboard (forecast drift)
- **Modelling:** dbt (`dbt-core` 1.12.7 with `dbt-databricks` 1.13.1), installed in its own virtual environment inside the Airflow image

## Data

Hourly forecasts for one location (set in the API URL in `open_api_requests.py`), stored in the `weather_hourly_raw` table with these columns: `time`, `temperature_2m`, `apparent_temperature`, `precipitation_probability`, `rain`, `showers` and `fetched_at`.

In Databricks (Airflow only) the same rows go into a Delta table of the same name. dbt builds the dimension, fact and drift tables from it (see [dbt models](#dbt-models)).

## Run it

This section starts the standalone version, with the built-in `scheduler.py` and no Airflow. For the Airflow version, see [Orchestration with Airflow](#orchestration-with-airflow). The scheduler service is behind the `standalone` Compose profile, so a plain `docker compose up` at the repo root starts nothing. The standalone version has no database of its own: it connects to the Postgres container defined in `airflow/docker-compose.yaml`. Do not run the standalone version and Airflow at the same time (see [Limitations](#limitations)).

You need Docker and Docker Compose.

1. Create the shared Docker network and the data volume once: `docker network create weather_net` and `docker volume create 04weatherpipeline_pgData`. Both are declared `external` in Compose, so Compose expects them to exist and never creates or deletes them.
2. Start only the database from the Airflow stack: `cd airflow`, `cp .env.example .env`, fill in `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB` (keep `POSTGRES_HOST=my_postgres` and `POSTGRES_PORT=5432`; the Databricks values are only needed for the DAG), then `docker compose up -d postgres_db_load`.
3. Back in the repo root, create your settings file from the template and fill in the values (the same database name, user and password as above):
   ```
   cp .env.example .env
   ```
   It holds the database credentials, `SCHEDULE_INTERVAL_MINUTES`, and `POSTGRES_HOST` / `POSTGRES_PORT` for running the scripts outside Docker (inside Compose, the host and port are set for you).
4. Build and start the scheduler:
   ```
   docker compose --profile standalone up --build -d
   ```
   The first pipeline run starts immediately. Follow it in `output/scheduler.log`.
5. Look at the data: connect any Postgres client (pgAdmin, psql) to `localhost`, port `5433`, with the database name, user and password from your `.env`, and run:
   ```sql
   SELECT fetched_at, COUNT(*) FROM weather_hourly_raw GROUP BY 1 ORDER BY 1 DESC;
   ```
   Each run shows up as one `fetched_at` value with 336 rows.

   ![Sample results](docs/sample_results.png)

To stop the scheduler: `docker compose --profile standalone down`. The database keeps running until you stop the Airflow stack. The whole run history lives in the volume `04weatherpipeline_pgData`, so do not delete that volume.

## Orchestration with Airflow

The `airflow/` folder runs the same four stages as an Airflow 3 DAG (`weather_pipeline_dag`) with the Celery executor, instead of the built-in `scheduler.py`.

**How the DAG works**

- Four `PythonOperator` tasks run in order: `extract >> transform >> validate >> load`. Each task calls the stage's `main()`. The stage modules are imported inside the task functions, so parsing the DAG never runs pipeline code.
- After `validate`, a second branch loads the same CSV into Databricks and builds the dbt models: `databricks_upload >> run_notebook >> run_dbt`. It runs in parallel with `load` and does not depend on it (see [Databricks branch](#databricks-branch) and [dbt models](#dbt-models)).
- Schedule `0 */6 * * *` (00:00, 06:00, 12:00 and 18:00 UTC), `catchup=False` and `max_active_runs=1`.
- If a task fails, the tasks after it are marked `upstream_failed` and do not run. Validation raises an error on any failed check, so bad data never reaches `load`.

**Retries**

| Task | Retries | Why |
|---|---|---|
| `extract` | 1, after 5 minutes | The script already makes up to 5 attempts with backoff on transient errors; this covers a longer outage. |
| `transform` | 0 | Deterministic: the same input always gives the same output, so a retry cannot help. |
| `validate` | 0 | Deterministic: a failed check means the data is bad. Fail fast so nothing bad is loaded. |
| `load` | 2, after 2 minutes each | Database errors can be transient. The load is one transaction and idempotent, so a retry is safe. |
| `databricks_upload` | 1, after 1 minute | The script already retries transient errors with backoff. The upload overwrites the file, so repeating it is safe. |
| `run_notebook` | 1, after 5 minutes | The notebook's MERGE is idempotent, so a retry is safe. Each attempt uses serverless compute quota, so it stays at 1. |
| `run_dbt` | 1, after 5 minutes | `dbt build` rebuilds the tables from the raw table, so repeating it is safe. |

`max_active_runs=1` is there because the stages pass data to each other through CSV files in the shared `output/` folder, so two overlapping runs could overwrite each other's files. `catchup=False` skips missed intervals instead of replaying them, which is what a forecast pipeline wants.

**Run it**

1. Create the shared Docker network and the data volume once: `docker network create weather_net` and `docker volume create 04weatherpipeline_pgData`.
2. `cd airflow`, then `cp .env.example .env` and fill in `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB` (use the same values as the root `.env` if you also run the standalone version). Keep `POSTGRES_HOST=my_postgres` and `POSTGRES_PORT=5432`. The Databricks and dbt values are covered under [Databricks branch](#databricks-branch).
3. First time only: `docker compose up airflow-init`. Then `docker compose up -d --build`. This starts Airflow, Redis, Airflow's metadata database and the weather Postgres. The `--build` is needed because the Airflow image is built from `airflow/Dockerfile` (it adds the Databricks provider and dbt).
4. Open http://localhost:8080 (login `airflow` / `airflow`) and unpause `weather_pipeline_dag`.

Do not enable the standalone profile while Airflow is running, or its scheduler and Airflow would both write to the same `output/` folder and table.

**How the containers connect**

- Airflow's own metadata database is the service `postgres`. The weather database is a separate service, `postgres_db_load`, with the fixed `container_name` `my_postgres`, published on host port 5433. The load connects to `my_postgres` on the container port 5432. `localhost` would mean the worker container itself.
- `weather_net` is a network created outside Compose and declared `external: true` in both Compose files, so Compose uses it and never creates or deletes it. The weather database and the Airflow `worker` join it, and so does the standalone `pipeline` container from the root Compose file, which is how it reaches `my_postgres` without being part of the Airflow stack. Docker's built-in DNS lets containers on it find each other by name.
- The weather data is kept in the external volume `04weatherpipeline_pgData`, separate from Airflow's own metadata volume.

## Databricks branch

Under Airflow, every run is also loaded into a Delta table in Databricks Free Edition, next to the Postgres load. The Postgres path was left as it is: Databricks is a second branch after `validate`, not a rewrite.

**How it works**

- `load` (Postgres) and `databricks_upload >> run_notebook >> run_dbt` both start after `validate`. They do not depend on each other, so a Databricks failure does not stop the Postgres load, and the reverse.
- `databricks_upload` (`databricks_upload.py`) is a `PythonOperator`. It sends `output/transformed_forecast_data.csv` to a Unity Catalog volume (`/Volumes/workspace/default/raw_files/`) with the Databricks Files API (`PUT` with `overwrite=true`, authenticated with a personal access token). It retries timeouts, connection errors, 429 and 5xx responses up to 5 times with backoff (5s, 10s, 20s, 40s). Other 4xx errors, such as an expired token (401), fail immediately because retrying cannot help.
- `run_notebook` is a `DatabricksSubmitRunOperator`. It submits the `weather_load` notebook as a one-time run on serverless compute and waits for it to finish.
- The notebook (PySpark) reads the CSV and merges it into the Delta table `weather_hourly_raw`. Modelling happens afterwards in dbt, not in the notebook.

**Tables**

| Table | Contents |
|---|---|
| `weather_hourly_raw` | Same columns as the Postgres table, one row per (`time`, `fetched_at`). Append-only history of every forecast. |

The tables built from it by dbt are listed under [dbt models](#dbt-models).

**Design decisions**

- **Idempotent load.** The notebook uses `MERGE ... WHEN NOT MATCHED THEN INSERT *` on (`time`, `fetched_at`), the same rule as `ON CONFLICT DO NOTHING` in Postgres. Loading the same CSV twice adds nothing.
- **Delta Lake.** ACID writes, schema enforcement (a badly shaped append is rejected) and time travel on the tables.

**Set it up**

You need a Databricks Free Edition account.

1. In Databricks, create a volume `raw_files` in `workspace.default`, and a notebook named `weather_load` with the PySpark steps above.
2. Create a personal access token. Mine expires after 60 days.
3. In `airflow/.env` set `DATABRICKS_URL` (workspace URL), `DATABRICKS_USER_FOLDER` (the user folder holding the notebook) and `DATABRICKS_TOKEN` for the upload and the notebook run. For dbt, also set `DATABRICKS_HOST` and `DATABRICKS_HTTP_PATH` (the SQL warehouse). `DBT_TARGET_PATH` and `DBT_LOG_PATH` point dbt's output at `/tmp` inside the container. The Airflow connection `databricks_default`, used by `run_notebook`, comes from the environment variable `AIRFLOW_CONN_DATABRICKS_DEFAULT` (a JSON string with the host and the token), so there is no `airflow connections add` step. These values stay out of Git; `airflow/.env.example` has placeholders.
4. From `airflow/`, rebuild with `docker compose up -d --build`. The custom image (`airflow/Dockerfile`) adds `apache-airflow-providers-databricks` (pinned) and a separate virtual environment with dbt.

**Good to know**

- Clearing a `run_notebook` that already succeeded does not run the notebook again: the operator sees the earlier Databricks run and skips it. Start a new DAG run instead.

## dbt models

The `dbt/` folder turns the raw history into a star schema in Databricks (catalog `workspace`, schema `default`). The `run_dbt` task runs `dbt build` after the notebook, so models and their tests run in dependency order, and a failing test fails the task. `dbt/profiles.yml` reads the connection details from environment variables, so no credentials are in Git.

**Models**

| Model | Type | Grain and contents |
|---|---|---|
| `stg_weather_all_runs` | view | Staging. The raw table as it is: one row per forecast hour per run. |
| `dim_date` | table | One row per calendar date (2026-01-01 to 2027-12-31), keyed by `date_key`, with a weekend flag, day name and month name. |
| `dim_hour` | table | One row per hour of the day, keyed by `hour_key` (0 to 23), with a day part (morning, afternoon, evening, night). |
| `dim_weather_run` | table | One row per run, keyed by `run_key` (the `fetched_at` timestamp, in UTC). `run_date_key` is the run date in IST and joins to `dim_date`; `run_hour_key` is the run hour (0 to 23) in IST and joins to `dim_hour`. The facts join to it on `run_key`. |
| `fact_weather_hourly` | table | One row per forecast hour per run, keyed by IST `date_key`, `hour_key` and `run_key`, with the measures `temperature_2m`, `apparent_temperature`, `precipitation_probability`, `rain` and `showers`. |
| `fact_weather_daily_aggregate` | table | One row per IST date, using the latest forecast for each hour: `avg_temp`, `max_feels_like`, `total_rain`. |
| `fact_forecast_drift` | table | One row per forecast hour per run, for runs made before that hour. Adds `lead_time_hours`, the latest run's temperature (`latest_temp`) and the drift (`temp_drift`, `abs_temp_drift`). |

**Lineage**

```mermaid
flowchart LR
    A[("dim_date<br/>table")]
    B[("dim_hour<br/>table")]
    C[("weather_hourly_raw<br/>source table")] --> D["stg_weather_all_runs<br/>view"]
    D --> E[("dim_weather_run<br/>table")]
    D --> F[("fact_weather_hourly<br/>table")]
    E --> G[("fact_forecast_drift<br/>table")]
    F --> G
    F --> H[("fact_weather_daily_aggregate<br/>table")]
    G --> I["Databricks dashboard"]
```

`dim_date` and `dim_hour` have no upstream model: they are generated in SQL. The facts join to them through `relationships` tests, not through `ref()`.

**Tests**

- Column tests in YAML: `not_null`, `unique`, `accepted_values` and `relationships` (every fact key must exist in its dimension).
- Singular SQL tests in `dbt/tests/` for the rules that are not column-level: the grain of `stg_weather_all_runs`, `fact_weather_hourly` and `fact_forecast_drift` is unique, `fact_weather_daily_aggregate` stays in a plausible range, and `fact_forecast_drift` has a positive lead time and a non-negative absolute drift.

**Design decisions**

- **IST dates, not UTC.** The transform stores UTC, but days are meaningful in IST. Grouping by UTC date would split a 14-day forecast into 15 partial dates. The facts convert `time` to IST once, and every date and hour key is in IST.
- **Latest forecast per hour.** The daily aggregate uses a window function (`row_number` over date and hour, newest `run_key` first) and keeps one forecast per hour before aggregating. This is also why it cannot show drift: it keeps only the last run. The drift model reads every run instead.
- **Lead time.** The hours between the run and the forecast hour. Only hours after the run (lead time above 0) are kept, filtered early, before the join. The reference for each hour is the latest run, which for past hours has a lead time of 0 or less.
- **Drift is signed and absolute.** `temp_drift` is the latest temperature minus the earlier forecast, so a positive value means the earlier forecast was colder. `abs_temp_drift` measures the size of the error, because signed values cancel out when averaged.
- **Staging as a view, marts as tables.** A view would re-run its query on every read. With one refresh every 6 hours, tables are cheaper for the dashboard, and each run rebuilds them in full.

**Run it on its own**

Set `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` in your shell, then from the repo root (with dbt and the `dbt-databricks` adapter installed):

```
dbt build --project-dir dbt --profiles-dir dbt
```

dbt does not drop a table when its model is renamed or removed, so an old table has to be dropped by hand in Databricks.

## Forecast drift dashboard

A two-page Databricks dashboard, "Weather Temperature Drift", reads `fact_forecast_drift`:

1. **Average absolute drift by lead day** (line chart): how far an earlier forecast is from the latest one, on average, as the lead time grows.
2. **Average signed drift by lead day** (bar chart): the direction of that difference.

Only complete lead days are plotted (days where all runs have 24 hours of data), which leaves 13 lead days.

![Average absolute temperature drift by lead time](docs/abs_drift_dashboard.png)

![Average signed temperature drift by lead time](docs/signed_drift_dashboard.png)

**What it shows.** The further ahead a forecast was made, the more it drifts from the latest one: about 0.2 °C one day ahead, rising to about 0.5 °C a week out, in the data so far.

**Caveat.** Drift is measured against the latest forecast, not against observed weather. It shows how much the forecast changes, not how accurate it is.

## Project layout

```
open_api_requests.py   extract: fetch the API data, write JSON and CSV
transform.py           transform: fix timestamps and time zones
validate.py            validate: data quality checks
data_load.py           load: append the rows into Postgres
databricks_upload.py   upload: send the transformed CSV to a Databricks volume (Airflow only)
scheduler.py           run extract, transform, validate and load in order, on a schedule (standalone mode, without Airflow)
Dockerfile             image used by the pipeline service
docker-compose.yml     the standalone pipeline service (profile `standalone`)
requirements.txt       pinned Python dependencies
.env.example           template for the settings
airflow/               Airflow stack: docker-compose.yaml (Airflow, Redis and the weather Postgres), Dockerfile (Databricks provider and dbt), dags/weather_pipeline_dag.py, .env.example
dbt/                   dbt project: models/staging, models/marts, tests/, profiles.yml (credentials come from environment variables)
docs/                  images used in this README
```

## Limitations

### Addressed since the first version

| Early limitation | How it was addressed |
|---|---|
| The load replaced the whole table on every run, so no history was kept. | The load is append-only with a (`time`, `fetched_at`) key and `ON CONFLICT DO NOTHING`, so every run is kept and a repeated run adds nothing. |
| `time` was stored as text. | The transform stage converts `time` and `fetched_at` to UTC timestamps before loading. |
| There was no scheduler. | `scheduler.py` runs the stages on an interval, and the Airflow DAG now schedules them with per-task retries, `catchup=False` and `max_active_runs=1`. |
| Retries covered only the API call, and a failed stage waited for the next interval. | Under Airflow, `load`, `databricks_upload`, `run_notebook` and `run_dbt` have their own retries. |
| No resume from the failed stage: the next run started again from Extract. | Airflow replaces the standalone scheduler. Clearing a failed task re-runs it and the tasks after it, without fetching the data again. |
| Only a raw landing table, with nothing built on top of it. | dbt builds a star schema on the raw table (dimensions, an hourly fact, a daily aggregate and a forecast-drift fact), covered by data tests and feeding a dashboard. |

### Still open

**Pipeline**

- No alerting. A failed run is only visible in the Airflow UI or the logs, so someone has to check. I would add failure callbacks (email or Slack), plus a freshness check that alerts when no new `fetched_at` has landed in the last few hours.
- The stages share files in the `output/` folder, so safety against overlapping runs comes from `max_active_runs=1`, not from the design. It would also break with workers on different machines.
- The standalone `pipeline` service (`scheduler.py`) is superseded by Airflow and now sits behind the `standalone` Compose profile, so a plain `docker compose up` at the repo root starts nothing. It still writes to the same `output/` folder as Airflow, so enabling the profile while Airflow runs can overwrite a CSV while another stage is using it, and the two stores then receive different batches. The full fix is to retire the service, or to give each run its own output path.
- The Postgres table grows without limit (336 rows per run, about 1,344 a day at 6-hour intervals) and there is no retention policy.
- The location and forecast length are fixed in the script.

**Modelling and dashboard**

- Drift is measured against the latest forecast, not against observed weather, so it does not say how accurate the forecast is. That would need a source of observations to compare with.
- The history is short (16 runs at the time of writing), so the longer lead days rest on few data points and are noisy.
- The marts are rebuilt in full on every run. That is fine at this size, but a large table would need incremental models.
- `dim_date` has a fixed range that ends on 2027-12-31 and has to be extended by hand.
- The dashboard lives in the Databricks workspace and is not stored in this repo.

**Security (local setup)**

- The Airflow stack reads its Fernet key from `FERNET_KEY` in `airflow/.env`, and the template leaves it unset, so anything saved as an Airflow connection or variable would be stored unencrypted in the metadata database. The Databricks connection comes from an environment variable instead, but the token sits in plain text in `airflow/.env` (kept out of Git).
- The Airflow web login is the default `airflow` / `airflow` and the example DAGs are loaded. That is fine on a local machine, but not for anything shared.

**Databricks branch**

- The calls use a personal access token that expires (60 days in my setup). After that the upload fails with a 401 and the Databricks branch stops until a new token is created and put in `airflow/.env`. The Postgres branch is not affected.
- Databricks Free Edition has a daily compute quota, and a 6-hourly schedule means 4 serverless notebook runs a day, each followed by a `dbt build` on the SQL warehouse. When the quota runs out, `run_notebook` fails until it resets. The edition is also for non-commercial use, and inactive accounts can be removed.
- Postgres and Databricks load independently and are not atomic together, so they can hold different batches. Each run loads the CSV it fetched, and neither store backfills the other.
- The `weather_load` notebook lives in the Databricks workspace and is not stored in this repo, so its code is not version-controlled.
- Airflow runs on a local machine, so runs only happen while it is on and Docker is running. Missed intervals are not replayed (`catchup=False`).
