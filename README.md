# Retail Sales Batch Data Pipeline

An end-to-end **batch ETL** project sized for a **~2 years of experience** data
engineering portfolio. It exercises the tools interviewers expect at that level:
Python ingestion, MySQL, distributed processing with **PySpark**, modeling and
data-quality tests with **dbt**, and orchestration with **Airflow** — all
Dockerized and testable.

## Architecture

```
                 data/raw/*.csv
                       │
              (Python ingestion, idempotent load)
                       ▼
        MySQL  `raw` schema      ── all VARCHAR, dirty on purpose
                       │
              (PySpark cleaning / validation via JDBC)
                       ▼
        MySQL  `clean` schema    ── typed, deduplicated, line totals
                       │
              (dbt staging views → mart tables)
                       ▼
        MySQL  `analytics` schema ── star schema + daily sales mart
                       ▲
                       │
        Airflow DAG `retail_batch_pipeline` orchestrates every step
```

## Why this project

- **Ingestion**: pulls free, no-key retail data from the **DummyJSON REST API**
  (`users`, `products`, `carts`) into CSV, with automatic fallback to a Faker
  generator when the API is unreachable; then CSV → MySQL with
  `TRUNCATE + INSERT`, making loads idempotent and safe to re-run.
- **PySpark**: reads from MySQL over JDBC, cleans/normalizes data, computes line
  totals, and writes back — a realistic "Spark as a transform engine" pattern.
- **dbt**: layered models (`staging` views → `marts` tables), a star schema, and
  generic data tests (`not_null`, `unique`, `accepted_values`, `relationships`).
- **Airflow**: dependency chain with retries, so a failing step is easy to
  diagnose and replay.
- **Docker**: one command brings up MySQL, Postgres (Airflow metadata), the
  Airflow webserver/scheduler, and all dependencies.

## Stack

| Layer | Tool |
|-------|------|
| Language | Python 3.11 |
| Source / Warehouse | MySQL 8 |
| Processing | PySpark 3.5 (local mode, JDBC) |
| Transformation | dbt 1.7 (`dbt-mysql`) |
| Orchestration | Airflow 2.9 (LocalExecutor) |
| Packaging | Docker Compose |

## Project layout

```
.
├── airflow/
│   ├── Dockerfile                 # Airflow image: Java + MySQL JDBC jar + deps
│   └── dags/retail_pipeline.py    # Orchestration DAG
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/               # sources.yml + stg_* views
│       └── marts/                 # dims, facts, daily sales, schema tests
├── ingestion/
│   ├── config.py                  # env-driven config, JDBC URLs
│   ├── fetch_api_data.py          # DummyJSON API -> raw CSVs (with fallback)
│   ├── generate_sample_data.py    # writes dirty sample CSVs
│   └── load_raw.py                # CSV -> MySQL raw
├── spark_jobs/
│   └── clean_raw.py               # raw -> clean (pure, testable transforms)
├── sql/init/01_init.sql           # databases, grants, raw/clean tables
├── scripts/run_pipeline.ps1       # local Windows runner
├── tests/                         # pytest: generator + Spark transforms
├── docker-compose.yml
├── Makefile
└── requirements.txt
```

## Quickstart (Docker — recommended)

```bash
cp .env.example .env          # Windows: Copy-Item .env.example .env
docker compose up -d --build
```

Then:

1. Wait for the stack to become healthy (first build downloads Spark/dbt).
2. Open Airflow at <http://localhost:8080> — login `admin` / `admin`.
3. Unpause and trigger the DAG **`retail_batch_pipeline`**.
4. Inspect results in MySQL (`localhost:3306`, user `retail` / `retail`):

```sql
SELECT * FROM analytics.fct_orders ORDER BY order_date DESC LIMIT 10;
SELECT * FROM analytics.mart_daily_sales ORDER BY order_date DESC LIMIT 10;
```

> The DAG fetches fresh data from the free DummyJSON API on each run and falls
> back to synthetic Faker data if the API is unavailable, so it is self-contained.

## Local development (no Airflow)

Prerequisites: Python 3.11, Java 8/11/17, and a MySQL instance with the schema
from `sql/init/01_init.sql` applied. Set env vars from `.env` (the PowerShell
runner does this automatically).

```bash
pip install -r requirements.txt

python -m ingestion.fetch_api_data --fallback
python -m ingestion.load_raw
python -m spark_jobs.clean_raw          # needs MYSQL_JDBC_JAR set

dbt run  --project-dir dbt_project --profiles-dir dbt_project
dbt test --project-dir dbt_project --profiles-dir dbt_project
```

Or on Windows:

```powershell
./scripts/run_pipeline.ps1
```

## Data model

**Sources (clean schema):** `customers`, `products`, `orders`, `order_items`.

**Staging (views):** `stg_customers`, `stg_products`, `stg_orders`,
`stg_order_items` — typing, trimming, derived fields (e.g. `full_name`,
`gross_margin`).

**Marts (tables):**

| Model | Grain | Notes |
|-------|-------|-------|
| `dim_customers` | customer | customer attributes |
| `dim_products` | product | price, cost, margin |
| `fct_orders` | order | revenue + line metrics per order |
| `fct_order_items` | order line | enriched with customer & product keys |
| `mart_daily_sales` | date × status | daily volume & revenue rollup |

Data quality is enforced with dbt tests declared in
`dbt_project/models/marts/schema.yml`.

## Environment variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `MYSQL_HOST` | `localhost` | MySQL host |
| `MYSQL_PORT` | `3306` | MySQL port |
| `MYSQL_USER` | `retail` | app user |
| `MYSQL_PASSWORD` | `retail` | app password |
| `MYSQL_RAW_DB` | `raw` | landing schema |
| `MYSQL_CLEAN_DB` | `clean` | cleaned schema |
| `MYSQL_ANALYTICS_DB` | `analytics` | warehouse schema |
| `MYSQL_JDBC_JAR` | `/opt/airflow/jars/mysql-connector-j-8.4.0.jar` | Spark JDBC driver |
| `SPARK_MASTER` | `local[*]` | Spark master |

## Testing

```bash
pytest -q
```

- `tests/test_ingestion.py` — generator output shape/headers.
- `tests/test_api_ingestion.py` — DummyJSON field mapping and API-failure fallback.
- `tests/test_spark_cleaning.py` — dedupe, normalization, invalid-row filtering,
  and line-total computation (auto-skips if no local Java/Spark).

## Interview talking points

- **Idempotency**: every stage can be re-run safely (TRUNCATE+INSERT,
  overwrite+truncate, dbt table materializations).
- **Why a raw VARCHAR zone**: decouples ingestion from source quirks; all typing
  and validation happen once in Spark.
- **Spark vs dbt**: Spark does heavy row-level cleaning; dbt does business
  modeling/tests near the warehouse.
- **Data quality**: dbt generic tests fail the pipeline, so bad data is caught
  before dashboards consume it.
- **Orchestration**: linear dependency chain with retries; each task is a
  `BashOperator` calling a standalone, testable module.

## Possible extensions

- SCD Type 2 history on `dim_customers`.
- Incremental dbt models keyed on `order_date`.
- Partitioned Parquet lake layer between Spark and MySQL.
- Great Expectations / dbt-expectations for richer checks.
- CI with GitHub Actions running `pytest` + `dbt build` against a MySQL service.
