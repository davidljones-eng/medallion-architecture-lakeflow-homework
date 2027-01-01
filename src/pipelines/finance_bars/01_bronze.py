# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: ingest stock snapshots
# MAGIC Fetch daily bars from Yahoo Finance and save one raw snapshot per ticker. The notebook
# MAGIC returns the batch ID to `job_driver`. It fails before writing if any ticker is missing.
# MAGIC If this workspace cannot reach Yahoo, set `snapshot_file` to a file saved by `fetch_snapshot.py`.
# MAGIC Keep `fetch_yahoo.py` and `bar_rules.py` in the same folder.

# COMMAND ----------
# MAGIC %pip install -q yfinance==1.9.0

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_lab",
    "symbols": "AAPL,MSFT,NVDA",
    "start": "",
    "end": "",
    "snapshot_file": "",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
import re
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F, types as T

from bar_rules import table_namer

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
bronze = table_namer(catalog, schema, prefix)("bronze")

# COMMAND ----------
page_fields = ("batch_id", "source", "symbol", "bar_interval", "requested_from",
               "requested_to_exclusive", "fetched_at", "payload")
page_schema = T.StructType([T.StructField(name, T.StringType()) for name in page_fields])

symbols = sorted({value.strip().upper() for value in dbutils.widgets.get("symbols").split(",")
                  if value.strip()})
if not symbols or any(not re.fullmatch(r"[A-Z0-9.^=_-]+", symbol) or symbol == "__DQ_TEST__"
                      for symbol in symbols):
    raise ValueError("Set symbols to a comma-separated list of Yahoo tickers, e.g. AAPL,MSFT,NVDA.")

today = datetime.now(ZoneInfo("America/New_York")).date()
start_arg, end_arg = (dbutils.widgets.get(name).strip() for name in ("start", "end"))
try:
    end = date.fromisoformat(end_arg) if end_arg else today
    start = date.fromisoformat(start_arg) if start_arg else end - timedelta(days=90)
except ValueError as exc:
    raise ValueError("Use YYYY-MM-DD for start and end, or leave them blank.") from exc
if not start < end <= today:
    raise ValueError("Require start < end <= today's New York date. The end date is exclusive.")

try:
    from fetch_yahoo import fetch_complete_pages, load_snapshot
except ModuleNotFoundError as exc:
    raise RuntimeError("Keep fetch_yahoo.py next to Bronze as a Python workspace file.") from exc

snapshot_file = dbutils.widgets.get("snapshot_file").strip()
if snapshot_file:
    snapshots = load_snapshot(snapshot_file, symbols, start, end)
    print(f"Loaded Yahoo snapshots from {snapshot_file}, downloaded {snapshots[0]['fetched_at']}")
else:
    try:
        import yfinance as yf
    except ModuleNotFoundError as exc:
        raise RuntimeError("Install yfinance==1.9.0 in this notebook's environment.") from exc
    try:
        snapshots = fetch_complete_pages(yf, symbols, start, end)
    except Exception as exc:
        raise RuntimeError(
            f"Yahoo Finance download failed ({type(exc).__name__}: {exc}). "
            "Check the tickers and dates and confirm that your workspace can reach Yahoo. "
            "If Yahoo throttles the request, retry later."
        ) from exc

pages = spark.createDataFrame([tuple(page[name] for name in page_fields) for page in snapshots],
                              page_schema)

invalid_page = F.lit(False)
for name in page_fields:
    invalid_page = invalid_page | F.col(name).isNull() | (F.trim(F.col(name)) == "")
invalid_page = (invalid_page | (F.col("source") != "yahoo") |
                (F.col("bar_interval") != "1d") |
                ~F.col("symbol").rlike(r"^[A-Z0-9.^=_-]+$") |
                (F.col("symbol") == "__DQ_TEST__") |
                F.expr("""try_cast(requested_from AS DATE) IS NULL
                    OR try_cast(requested_to_exclusive AS DATE) IS NULL
                    OR try_cast(requested_from AS DATE) >= try_cast(requested_to_exclusive AS DATE)"""))
if pages.where(invalid_page).take(1):
    raise ValueError("Invalid Yahoo Finance snapshot metadata.")
batches = pages.select("batch_id").distinct().take(2)
if len(batches) != 1 or pages.groupBy("symbol").count().where("count > 1").take(1):
    raise ValueError("Expected one batch ID and one snapshot per ticker.")
batch_id = batches[0]["batch_id"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Save the snapshot
# MAGIC Identical downloads get the same batch ID. The insert-only `MERGE` keeps the first copy.

# COMMAND ----------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {bronze} (
  batch_id STRING NOT NULL, source STRING NOT NULL, symbol STRING NOT NULL,
  bar_interval STRING NOT NULL, requested_from STRING NOT NULL, requested_to_exclusive STRING NOT NULL,
  fetched_at STRING NOT NULL, payload STRING NOT NULL
) USING DELTA
""")
pages.createOrReplaceTempView("lab_input_pages")
written = spark.sql(f"""
  MERGE INTO {bronze} t USING lab_input_pages s
  ON t.batch_id = s.batch_id AND t.source = s.source AND t.symbol = s.symbol
  WHEN NOT MATCHED THEN INSERT *
""").first()
print(f"Bronze MERGE into {bronze} inserted {written.num_inserted_rows} snapshot rows")
print(f"Bronze batch ID for Silver: {batch_id}")
display(spark.table(bronze).where(F.col("batch_id") == batch_id)
        .select("source", "symbol", "requested_from", "requested_to_exclusive").orderBy("symbol"))

# COMMAND ----------
dbutils.notebook.exit(batch_id)
