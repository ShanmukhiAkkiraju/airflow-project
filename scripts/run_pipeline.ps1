# Local pipeline runner for Windows (no Airflow).
# Prereqs: Python 3.11+, Java 8/11/17, a running MySQL with the schemas/tables
# from sql/init/01_init.sql, and `pip install -r requirements.txt`.
#
# Usage:  ./scripts/run_pipeline.ps1
$ErrorActionPreference = "Stop"

if (Test-Path ".env") {
    Get-Content ".env" | ForEach-Object {
        if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
            Set-Item -Path "Env:$($matches[1].Trim())" -Value $matches[2].Trim()
        }
    }
}

Write-Host "==> Generating sample data"
python -m ingestion.generate_sample_data

Write-Host "==> Loading raw data into MySQL"
python -m ingestion.load_raw

Write-Host "==> Cleaning with PySpark"
python -m spark_jobs.clean_raw

Write-Host "==> dbt run"
dbt run --project-dir dbt_project --profiles-dir dbt_project

Write-Host "==> dbt test"
dbt test --project-dir dbt_project --profiles-dir dbt_project

Write-Host "Pipeline complete."
