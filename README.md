# House Price Pipeline

![CI](https://github.com/USERNAME/house-price-pipeline/actions/workflows/ci.yml/badge.svg)

A production-style data pipeline for **every residential property sale in England and Wales**: HM Land Registry's Price Paid Data, with tens of millions of rows going back to 1995. It loads monthly updates incrementally, checks data quality before anything is transformed, and builds analysis tables with dbt.

**Stack:** Python · DuckDB · dbt · Apache Airflow · pytest · GitHub Actions
**Data:** [HM Land Registry Price Paid Data](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads)

## Pipeline
```
 Land Registry CSV ──► ingest (merge A/C/D) ──► quality checks ──► dbt staging ──► dbt marts ──► dbt tests
   (no header,          idempotent,             stop on error       typed &         medians,       uniqueness,
    monthly updates)    transactional                               filtered        YoY change     accepted values
```
Orchestrated by an Airflow DAG (`dags/price_paid_dag.py`) with retries, or run locally with `python -m pipeline.run`.

## Engineering decisions
| Problem | How it's handled |
|---|---|
| Monthly files contain **changes and deletions**, not just new rows | Each row's record status is applied: `A` inserts, `C` replaces the earlier version, `D` deletes. A plain append would double-count corrected sales. |
| Re-running a job must not duplicate data | Each file's SHA-256 is recorded in `load_log`; the same file is never loaded twice. |
| A malformed file must not half-load | Each merge runs in a transaction and rolls back on any error (tested). |
| Bad data shouldn't reach the dashboards | Python quality checks (unique IDs, positive prices, parseable dates, valid property types) **block** the dbt step. Softer issues (missing postcodes, extreme prices) only warn. |
| Repossessions and bulk sales distort prices | Staging keeps PPD category A (standard market sales) and residential property types only. |
| Averages are skewed by a few very expensive sales | Marts use **median** and interquartile prices, and flag year-on-year changes based on fewer than 30 sales as low-confidence. |

## Models
| Model | Grain | Use |
|---|---|---|
| `stg_price_paid` | one sale | Cleaned, typed, readable labels |
| `district_monthly_prices` | district × month × property type | Median, p25, p75 price and volume |
| `district_annual_change` | district × year | Year-on-year median change with a confidence flag |

## Run it
```bash
pip install -e ".[dev]"
python -m pipeline.run pp-2025.csv                         # downloads, loads, checks, runs dbt
python -m pipeline.run pp-monthly-update-new-version.csv   # apply the latest monthly changes
duckdb warehouse/price_paid.duckdb "select * from district_annual_change where year = 2025 order by pct_change desc limit 10"
```
For Airflow, put this repo on the scheduler's `PYTHONPATH` and copy `dags/` into your DAGs folder.

## Tests
`pytest -q` covers:
- Merge semantics for A/C/D statuses
- Idempotent reloads, and rollback on a bad file
- The quality checks
- An **end-to-end `dbt build`** on synthetic rows, checking that category B and non-residential sales are excluded and the year-on-year change is calculated

## Licence
Contains HM Land Registry data © Crown copyright and database right. This data is licensed under the Open Government Licence v3.0.

## What I'd do next
- Join the ONS postcode directory to add local authority and region codes
- A Streamlit or Power BI dashboard on top of the marts
- Move the warehouse to BigQuery or Snowflake (dbt models are portable; only the DuckDB-specific macro changes)
