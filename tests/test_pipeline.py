import csv
import os
import shutil
import subprocess
from pathlib import Path

import duckdb
import pytest

from pipeline.ingest import load_file
from pipeline.quality import run_checks
from pipeline.run import ROOT


def row(tid, price, date, ptype="T", district="NOTTINGHAM", category="A", status="A"):
    return [tid, price, f"{date} 00:00", "NG1 1AA", ptype, "N", "F", "1", "", "HIGH STREET", "", "NOTTINGHAM",
            district, "NOTTINGHAMSHIRE", category, status]


def write_csv(path: Path, rows: list[list]) -> Path:
    with path.open("w", newline="") as f:
        csv.writer(f, quoting=csv.QUOTE_ALL).writerows(rows)  # Land Registry quotes every field, no header
    return path


@pytest.fixture
def con(tmp_path):
    c = duckdb.connect(str(tmp_path / "wh.duckdb"))
    yield c
    c.close()


def test_load_then_apply_changes_and_deletions(tmp_path, con):
    base = write_csv(tmp_path / "pp-2025.csv", [
        row("{T1}", 200000, "2025-03-01"), row("{T2}", 300000, "2025-03-02"), row("{T3}", 150000, "2025-03-03"),
    ])
    assert load_file(con, base) == {"rows_in": 3, "added": 3, "changed": 0, "deleted": 0}

    update = write_csv(tmp_path / "pp-monthly.csv", [
        row("{T2}", 310000, "2025-03-02", status="C"),   # price corrected
        row("{T3}", 150000, "2025-03-03", status="D"),   # withdrawn
        row("{T4}", 250000, "2025-04-01", status="A"),
    ])
    load_file(con, update)
    rows = dict(con.execute("SELECT transaction_id, price FROM raw_price_paid").fetchall())
    assert rows == {"{T1}": 200000, "{T2}": 310000, "{T4}": 250000}


def test_reloading_same_file_is_skipped(tmp_path, con):
    f = write_csv(tmp_path / "pp.csv", [row("{T1}", 200000, "2025-03-01")])
    load_file(con, f)
    assert load_file(con, f) is None
    assert con.execute("SELECT count(*) FROM raw_price_paid").fetchone()[0] == 1


def test_bad_file_rolls_back(tmp_path, con):
    load_file(con, write_csv(tmp_path / "ok.csv", [row("{T1}", 200000, "2025-03-01")]))
    bad = write_csv(tmp_path / "bad.csv", [row("{T2}", "not-a-number", "2025-03-01")])
    with pytest.raises(duckdb.Error):
        load_file(con, bad)
    assert con.execute("SELECT count(*) FROM raw_price_paid").fetchone()[0] == 1
    assert con.execute("SELECT count(*) FROM load_log").fetchone()[0] == 1


def test_quality_checks_catch_errors(tmp_path, con):
    load_file(con, write_csv(tmp_path / "pp.csv", [
        row("{T1}", 200000, "2025-03-01"), row("{T2}", 0, "2025-03-01"), row("{T3}", 100000, "2025-03-01", ptype="X"),
    ]))
    errors, _ = run_checks(con)
    assert any(e.startswith("price_positive") for e in errors)
    assert any(e.startswith("property_type_valid") for e in errors)


@pytest.mark.skipif(shutil.which("dbt") is None, reason="dbt not installed")
def test_dbt_models_and_tests_pass(tmp_path, con):
    rows = []
    # Two years of sales in two districts, plus rows the staging model must exclude
    for year, uplift in [(2024, 0), (2025, 20000)]:
        for i in range(40):
            rows.append(row(f"{{N{year}{i}}}", 180000 + i * 1000 + uplift, f"{year}-0{1 + i % 9}-15"))
            rows.append(row(f"{{L{year}{i}}}", 400000 + i * 2000 + uplift, f"{year}-0{1 + i % 9}-15",
                            ptype="F", district="LEEDS"))
    rows.append(row("{B1}", 90000, "2025-05-01", category="B"))   # repossession etc. -> excluded
    rows.append(row("{O1}", 900000, "2025-05-01", ptype="O"))     # non-residential -> excluded
    load_file(con, write_csv(tmp_path / "pp.csv", rows))
    con.close()

    env = {**os.environ, "WAREHOUSE_PATH": str(tmp_path / "wh.duckdb")}
    result = subprocess.run(["dbt", "build", "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt")],
                            capture_output=True, text=True, env=env, cwd=tmp_path, check=False)
    assert result.returncode == 0, result.stdout[-3000:]

    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as c:
        assert c.execute("SELECT count(*) FROM stg_price_paid").fetchone()[0] == 160
        change = dict(c.execute("SELECT district, pct_change FROM district_annual_change WHERE year = 2025").fetchall())
        assert set(change) == {"Nottingham", "Leeds"}
        assert change["Nottingham"] > 0
