"""Data-quality checks on the raw table, run before transformation.

Errors stop the pipeline; warnings are reported but let it continue.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb


@dataclass
class Check:
    name: str
    sql: str          # returns the number of offending rows
    severity: str     # "error" | "warn"
    max_bad: int = 0


CHECKS = [
    Check("table_not_empty", "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM raw_price_paid", "error"),
    Check("transaction_id_unique",
          "SELECT count(*) - count(DISTINCT transaction_id) FROM raw_price_paid", "error"),
    Check("price_positive", "SELECT count(*) FROM raw_price_paid WHERE price IS NULL OR price <= 0", "error"),
    Check("date_parses",
          "SELECT count(*) FROM raw_price_paid WHERE try_strptime(transfer_date, '%Y-%m-%d %H:%M') IS NULL", "error"),
    Check("property_type_valid",
          "SELECT count(*) FROM raw_price_paid WHERE property_type NOT IN ('D','S','T','F','O')", "error"),
    Check("postcode_present", "SELECT count(*) FROM raw_price_paid WHERE postcode IS NULL OR postcode = ''", "warn",
          max_bad=10_000),  # some genuine records have no postcode
    Check("price_outliers", "SELECT count(*) FROM raw_price_paid WHERE price > 50000000", "warn", max_bad=500),
]


def run_checks(con: duckdb.DuckDBPyConnection) -> tuple[list[str], list[str]]:
    errors, warnings = [], []
    for c in CHECKS:
        bad = con.execute(c.sql).fetchone()[0]
        if bad > c.max_bad:
            msg = f"{c.name}: {bad} offending rows (allowed {c.max_bad})"
            (errors if c.severity == "error" else warnings).append(msg)
    return errors, warnings
