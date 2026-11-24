# Finance price pipeline

![CI](https://github.com/destiny231/finance-pipeline/actions/workflows/ci.yml/badge.svg)

A prototype data pipeline that turns free daily stock prices into clean, analysis-ready
tables on Databricks, with data-quality checks, tests and CI.

**Status:** working prototype, in progress. The full Bronze / Silver / Gold build comes next.

## Why I built this

I wanted hands-on data engineering experience with the kind of data finance teams rely on
every day: market prices, where small problems such as stock splits, holidays and missing
days quietly change the numbers people trust. This project is where I practise doing that
properly: landing raw data, cleaning it with clear rules, checking it before anyone uses it,
and making every step rerunnable and tested. I'm building it in stages, with each decision
and its trade-offs written down.

## What it does

1. **Download** (`src/download_prices.py`): one `yfinance` call for 20 US stocks, daily data
   for 2019–2024, keeping both raw and adjusted close plus dividends and splits. Each stock is
   saved as its own Parquet file, exactly as received. Any stock that comes back empty is
   reported and the script exits with an error, so a partial download can't pass as success.
2. **Land** (`notebooks/01_setup.py`): a Unity Catalog schema and Volume on Databricks; the raw
   files are uploaded to the Volume.
3. **Process** (`notebooks/02_prototype.py`, PySpark):
   - read all files, taking the ticker from the file path
   - deduplicate on (ticker, date) with a `row_number` window
   - calculate daily returns with `LAG` over adjusted close
   - summarise each ticker (annualised volatility)
   - broadcast-join a small reference table (company name, sector)
   - write a Delta table that accepts `MERGE` upserts; rerunning the MERGE creates no duplicates,
     and Delta time travel (`RESTORE`) undoes test data
4. **Query** (`sql/window_queries.sql`, Databricks SQL): the same logic in SQL, plus a
   missing-trading-day check (an anti-join against a calendar).
5. **Test and CI**: pytest tests written test-first; GitHub Actions runs `ruff` and `pytest` on
   every push.

## Findings so far

- 20 stocks × 1,510 trading days = 30,200 rows, 2 Jan 2019 to 31 Dec 2024.
- Anti-join against a weekday calendar: 56 dates with no data, each missing for **all 20**
  stocks. All 56 are US exchange holidays (including Good Friday, and Juneteenth from 2022),
  so no stock has a gap of its own. A real exchange calendar is the right reference.
- The first download lost 2 stocks to a SQLite "database is locked" error from yfinance's
  parallel downloads. yfinance returned empty columns rather than an error; the empty-stock
  check caught it, and downloading sequentially fixed it.
- Most volatile: TSLA (about 64% a year) and NVDA (about 52%). Least: JNJ (about 19%).

## Repository layout

    src/download_prices.py      download raw prices, one Parquet file per stock
    src/cleaning.py             pandas deduplication on (ticker, date)
    tests/test_cleaning.py      pytest tests
    notebooks/01_setup.py       Databricks schema and Volume setup
    notebooks/02_prototype.py   PySpark prototype: dedupe, returns, join, Delta MERGE
    sql/window_queries.sql      Databricks SQL window queries and missing-day check
    .github/workflows/ci.yml    ruff + pytest on every push

## How to run

Locally (Python 3.12):

    python3.12 -m venv finance-pipeline-env
    source finance-pipeline-env/bin/activate
    python -m pip install -r requirements.txt
    python src/download_prices.py
    python -m pytest
    ruff check .

On Databricks (Free Edition works): run `notebooks/01_setup.py`, upload
`data/raw/prices/*.parquet` to `/Volumes/workspace/finance/raw/prices/`, then Run all on
`notebooks/02_prototype.py`. The SQL runs in the SQL Editor.

## Limitations and next steps

- Prototype: all stages sit in one notebook. Next: separate Bronze, Silver and Gold tables,
  with cleaning rules based on profiling.
- Files are uploaded to Databricks by hand; the download has no retries.
- Only the pandas deduplication is unit-tested, not the Spark code.
- CI only: no automated deployment (CD) yet.
- Data comes from Yahoo Finance through `yfinance`, an unofficial API. No data is stored in
  this repository.