"""Airflow DAG: API/CSV -> MySQL raw -> PySpark clean -> dbt marts."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = "/opt/airflow/project"
DBT_DIR = f"{PROJECT_ROOT}/dbt_project"
JDBC_JAR = "/opt/airflow/jars/mysql-connector-j-8.4.0.jar"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="retail_batch_pipeline",
    description="DummyJSON API (fallback: synthetic CSV) -> MySQL raw -> PySpark clean -> dbt staging/marts",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["retail", "batch", "spark", "dbt"],
) as dag:
    fetch_api = BashOperator(
        task_id="fetch_api_data",
        bash_command=f"cd {PROJECT_ROOT} && python -m ingestion.fetch_api_data --fallback",
    )

    load_raw = BashOperator(
        task_id="load_raw_to_mysql",
        bash_command=f"cd {PROJECT_ROOT} && python -m ingestion.load_raw",
    )

    spark_clean = BashOperator(
        task_id="spark_clean",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"MYSQL_JDBC_JAR={JDBC_JAR} python -m spark_jobs.clean_raw"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} "
            f"--target-path /tmp/dbt/target --log-path /tmp/dbt/logs"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} "
            f"--target-path /tmp/dbt/target --log-path /tmp/dbt/logs"
        ),
    )

    fetch_api >> load_raw >> spark_clean >> dbt_run >> dbt_test
