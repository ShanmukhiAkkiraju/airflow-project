.PHONY: up down logs generate load spark dbt-run dbt-test pipeline test clean

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f airflow-scheduler

generate:
	python -m ingestion.generate_sample_data

load:
	python -m ingestion.load_raw

spark:
	python -m spark_jobs.clean_raw

dbt-run:
	dbt run --project-dir dbt_project --profiles-dir dbt_project

dbt-test:
	dbt test --project-dir dbt_project --profiles-dir dbt_project

pipeline: generate load spark dbt-run dbt-test

test:
	pytest -q

clean:
	rm -rf data/raw/*.csv dbt_project/target dbt_project/logs spark-warehouse metastore_db derby.log
