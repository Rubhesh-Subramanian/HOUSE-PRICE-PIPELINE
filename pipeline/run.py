"""Run the whole pipeline without Airflow:  python -m pipeline.run pp-2025.csv pp-monthly-update-new-version.csv

Steps: download (unless --local) -> load/merge -> quality checks -> dbt build (models + tests).
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

import duckdb

from .ingest import download, load_file
from .quality import run_checks

ROOT = Path(__file__).resolve().parents[1]
WAREHOUSE = Path(os.getenv("WAREHOUSE_PATH", ROOT / "warehouse" / "price_paid.duckdb"))


def dbt_build(warehouse: Path) -> None:
    env = {**os.environ, "WAREHOUSE_PATH": str(warehouse.resolve())}
    subprocess.run(["dbt", "build", "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt")],
                   check=True, env=env)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("files", nargs="+", help="file names to download, or paths with --local")
    p.add_argument("--local", action="store_true", help="files are already on disk")
    p.add_argument("--skip-dbt", action="store_true")
    args = p.parse_args(argv)

    WAREHOUSE.parent.mkdir(parents=True, exist_ok=True)
    paths = [Path(f) for f in args.files] if args.local else [download(f, ROOT / "data") for f in args.files]

    with duckdb.connect(str(WAREHOUSE)) as con:
        for path in paths:
            counts = load_file(con, path)
            print(f"{path.name}: {'already loaded, skipped' if counts is None else counts}")
        errors, warnings = run_checks(con)
    for w in warnings:
        print("WARN ", w)
    if errors:
        for e in errors:
            print("ERROR", e)
        print("Quality checks failed; transformation not run.")
        return 1
    if not args.skip_dbt:
        dbt_build(WAREHOUSE)
    return 0


if __name__ == "__main__":
    sys.exit(main())
