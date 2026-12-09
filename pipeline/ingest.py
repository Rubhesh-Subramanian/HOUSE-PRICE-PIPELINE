"""Download Price Paid files and merge them into a DuckDB warehouse.

Files have no header row. Monthly update files carry a record status per row:
  A = addition, C = change (replace the earlier row), D = deletion.
Loads are idempotent: each file is recorded in `load_log` and skipped if seen before.

Contains HM Land Registry data © Crown copyright and database right. Licensed under the OGL v3.0.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb
import requests

# Current links: https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads
BASE_URL = "http://prod.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"

COLUMNS = {
    "transaction_id": "VARCHAR", "price": "BIGINT", "transfer_date": "VARCHAR", "postcode": "VARCHAR",
    "property_type": "VARCHAR", "new_build": "VARCHAR", "tenure": "VARCHAR", "paon": "VARCHAR",
    "saon": "VARCHAR", "street": "VARCHAR", "locality": "VARCHAR", "town": "VARCHAR", "district": "VARCHAR",
    "county": "VARCHAR", "ppd_category": "VARCHAR", "record_status": "VARCHAR",
}


def download(file_name: str, dest_dir: Path) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / file_name
    with requests.get(f"{BASE_URL}/{file_name}", stream=True, timeout=600) as r:
        r.raise_for_status()
        with target.open("wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    return target


def _ensure_tables(con: duckdb.DuckDBPyConnection) -> None:
    cols = ", ".join(f"{c} {t}" for c, t in COLUMNS.items())
    con.execute(f"CREATE TABLE IF NOT EXISTS raw_price_paid ({cols}, source_file VARCHAR)")
    con.execute("""CREATE TABLE IF NOT EXISTS load_log (
                     file_name VARCHAR, sha256 VARCHAR PRIMARY KEY, rows_in BIGINT,
                     added BIGINT, changed BIGINT, deleted BIGINT, loaded_at TIMESTAMP DEFAULT now())""")


def file_hash(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def load_file(con: duckdb.DuckDBPyConnection, path: Path) -> dict[str, int] | None:
    """Merge one CSV into raw_price_paid. Returns counts, or None if already loaded."""
    _ensure_tables(con)
    digest = file_hash(path)
    if con.execute("SELECT 1 FROM load_log WHERE sha256 = ?", [digest]).fetchone():
        return None

    col_spec = "{" + ", ".join(f"'{c}': '{t}'" for c, t in COLUMNS.items()) + "}"
    con.execute("BEGIN")
    try:
        con.execute(f"""CREATE OR REPLACE TEMP TABLE incoming AS
                        SELECT *, '{path.name}' AS source_file
                        FROM read_csv('{path.as_posix()}', header = false, columns = {col_spec},
                                      quote = '"', strict_mode = false)""")
        counts = dict(zip(["rows_in", "added", "changed", "deleted"], con.execute("""
            SELECT count(*), count(*) FILTER (record_status = 'A'),
                   count(*) FILTER (record_status = 'C'), count(*) FILTER (record_status = 'D')
            FROM incoming""").fetchone()))
        # Changes and deletions remove the existing row; additions and changes insert the new version
        con.execute("""DELETE FROM raw_price_paid WHERE transaction_id IN
                       (SELECT transaction_id FROM incoming WHERE record_status IN ('C', 'D'))""")
        con.execute("INSERT INTO raw_price_paid SELECT * FROM incoming WHERE record_status IN ('A', 'C')")
        con.execute("INSERT INTO load_log (file_name, sha256, rows_in, added, changed, deleted) VALUES (?, ?, ?, ?, ?, ?)",
                    [path.name, digest, counts["rows_in"], counts["added"], counts["changed"], counts["deleted"]])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")  # all-or-nothing: a bad file leaves the warehouse untouched
        raise
    return counts
