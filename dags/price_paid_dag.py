"""Airflow DAG: monthly Price Paid refresh.

download -> load/merge -> quality checks -> dbt build

Land Registry publishes a monthly update; the DAG runs late in the month (adjust the
schedule to the published release calendar). Each task is idempotent and safe to retry.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task

PROJECT = Path(__file__).resolve().parents[1]
MONTHLY_FILE = "pp-monthly-update-new-version.csv"


@dag(
    schedule="0 6 25 * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["land-registry", "dbt"],
)
def price_paid_monthly():

    @task
    def download_file() -> str:
        from pipeline.ingest import download

        return str(download(MONTHLY_FILE, PROJECT / "data"))

    @task
    def load(path: str) -> dict | None:
        import duckdb

        from pipeline.ingest import load_file
        from pipeline.run import WAREHOUSE

        with duckdb.connect(str(WAREHOUSE)) as con:
            return load_file(con, Path(path))

    @task
    def quality_checks(_: dict | None) -> None:
        import duckdb

        from pipeline.quality import run_checks
        from pipeline.run import WAREHOUSE

        with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
            errors, warnings = run_checks(con)
        for w in warnings:
            print("WARN", w)
        if errors:
            raise ValueError("Data quality failed: " + "; ".join(errors))

    @task
    def dbt_build() -> None:
        from pipeline.run import WAREHOUSE
        from pipeline.run import dbt_build as run_dbt

        run_dbt(WAREHOUSE)

    checked = quality_checks(load(download_file()))
    checked >> dbt_build()


price_paid_monthly()
