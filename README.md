# Yahoo Finance daily bars: Bronze, Silver, Gold

Solution to [Spark Homework 1](https://github.com/EcZachly/medallion-architecture-lakeflow-homework). `job_driver.py` is the entry point. It runs Bronze, Silver, Gold, and verification in order, and passes the batch ID from Bronze to Silver. A failed stage stops the run.

| File | Purpose |
| --- | --- |
| `src/pipelines/finance_bars/job_driver.py` | Driver notebook: run this one |
| `01_bronze.py`, `02_silver.py`, `03_gold.py` | The three stages (same folder) |
| `04_verify.py` | Checks the published tables, replays the batch, and builds the evidence report |
| `bar_rules.py` | Validation, rollup, and crossover logic |
| `inline_checks.py` | Constructed cases that live data may not cover |
| `fetch_yahoo.py` | Yahoo download with retries, and the saved-download loader |
| `fetch_snapshot.py`, `yahoo_snapshot.json` | Saves a Yahoo download for workspaces that cannot reach Yahoo |
| `evidence.md` | Databricks run, using a saved Yahoo download |
| `databricks-run.txt`, `databricks-run.html` | Notebook exported from that run, with its output, as plain text and as exported |
| `databricks-yahoo-failure.md` | Errors showing that Databricks cannot reach Yahoo |
| `evidence-live.md`, `evidence-live-output.txt` | Live Yahoo run on local Spark, with its notebook output |
| `lake-flow.md` | Diagram |
| `run_local.py` | Runs the same notebooks on local Spark and Delta |

## Run on Databricks

1. Open this repo in a Databricks Git folder. Free Edition has no charge.
2. Open `job_driver.py`, select **Serverless** compute, and run the first code cell to show the parameters.
3. Set `catalog` and `schema` to a Unity Catalog schema where you can create tables. Leave `prefix` blank to get a fresh one.
4. Run all cells. The last cell prints the evidence report as Markdown.

Bronze installs `yfinance==1.9.0` itself and needs outbound access to Yahoo.

### If Databricks cannot reach Yahoo

Free Edition restricts outbound access, so Bronze can fail with `Could not resolve host`. Load a saved download instead:

1. On a machine that can reach Yahoo, run `.venv/bin/python fetch_snapshot.py`. It writes `yahoo_snapshot.json` next to the notebooks. Commit the file.
2. In `job_driver.py`, set `snapshot_file` to `yahoo_snapshot.json`, and keep the same `symbols`, `start`, and `end`.

Bronze rejects the file if it does not match those settings or has been edited. The evidence report states that a saved download was used.

## Run locally

Needs Python 3.10+ and Java 17 or 21.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-local.txt
.venv/bin/python run_local.py
```

This writes its report to `.local/evidence.md` and keeps the tables in `.local/`. The `evidence.md` in this folder is from the Databricks run, and `evidence-live.md` is a saved local run. Override any parameter with `name=value`, for example `symbols=AAPL,MSFT start=2024-01-01`.

## Behavior to know about

- Bronze fails without writing if any ticker is still missing after 3 attempts. The lab skips failed tickers instead.
- The weekend rule covers only AAPL, MSFT, and NVDA, because tickers such as `BTC-USD` trade on weekends.
- Crossovers use `1d` bars only. The monthly rollup keeps every interval.
- SMAs average the closes exactly as stored in Silver and round once, to the nearest double. A plain floating-point average can produce a false crossover on a flat price. Signals compare the published SMA values.
- Market holidays and stale prices are not checked.
