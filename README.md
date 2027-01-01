# Yahoo Finance daily bars: Bronze, Silver, Gold

Solution to [Spark Homework 1](https://github.com/EcZachly/medallion-architecture-lakeflow-homework). `job_driver.py` is the entry point. It runs Bronze, Silver, Gold, and verification in order, and passes the batch ID from Bronze to Silver. A failed stage stops the run.

| File | Purpose |
| --- | --- |
| `src/pipelines/finance_bars/job_driver.py` | Driver notebook: run this one |
| `01_bronze.py`, `02_silver.py`, `03_gold.py` | The three stages (same folder) |
| `04_verify.py` | Checks the published tables, replays the batch, and builds the evidence report |
| `bar_rules.py` | Validation, rollup, and crossover logic |
| `inline_checks.py` | Constructed cases that live data may not cover |
| `fetch_yahoo.py` | Yahoo download with retries |
| `evidence.md`, `lake-flow.md` | Run results and diagram |
| `run_local.py` | Runs the same notebooks on local Spark and Delta |

## Run on Databricks

1. Open this repo in a Databricks Git folder. Free Edition has no charge.
2. Open `job_driver.py`, select **Serverless** compute, and run the first code cell to show the parameters.
3. Set `catalog` and `schema` to a Unity Catalog schema where you can create tables. Leave `prefix` blank to get a fresh one.
4. Run all cells. The last cell prints the evidence report as Markdown.

Bronze installs `yfinance==1.9.0` itself and needs outbound access to Yahoo.

## Run locally

Needs Python 3.10+ and Java 17 or 21.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-local.txt
.venv/bin/python run_local.py
```

This writes `evidence.md` and keeps the tables in `.local/`. Override any parameter with `name=value`, for example `symbols=AAPL,MSFT start=2024-01-01`.

## Behavior to know about

- Bronze fails without writing if any ticker is still missing after 3 attempts. The lab skips failed tickers instead.
- The weekend rule covers only AAPL, MSFT, and NVDA, because tickers such as `BTC-USD` trade on weekends.
- SMAs use decimal averages. With floating point, a flat price can produce a false crossover from rounding.
- Market holidays and stale prices are not checked.
