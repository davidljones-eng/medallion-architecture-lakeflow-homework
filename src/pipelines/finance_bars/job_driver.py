# Databricks notebook source
# MAGIC %md
# MAGIC # Entry point: Bronze -> Silver -> Gold -> Verify
# MAGIC Run all cells. Bronze's batch ID goes to Silver automatically. If a stage fails, its error
# MAGIC stops this notebook, so later stages do not run. Leave `prefix` blank to get a fresh one.
# MAGIC If this workspace cannot reach Yahoo, set `snapshot_file` to `yahoo_snapshot.json`.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "",
    "symbols": "AAPL,MSFT,NVDA",
    "start": "2023-01-01",
    "end": "2026-12-31",
    "snapshot_file": "",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
from datetime import datetime, timezone

TIMEOUT_SECONDS = 1800
shared = {name: dbutils.widgets.get(name).strip() for name in ("catalog", "schema", "prefix")}
shared["prefix"] = shared["prefix"] or datetime.now(timezone.utc).strftime("hw1_%Y%m%d_%H%M%S")
fetch = {name: dbutils.widgets.get(name).strip() for name in ("symbols", "start", "end", "snapshot_file")}
if not fetch["start"] or not fetch["end"]:
    raise ValueError("Set start and end. The run needs at least 201 accepted bars per ticker.")
print({**shared, **fetch})

# COMMAND ----------
batch_id = dbutils.notebook.run("01_bronze", TIMEOUT_SECONDS, {**shared, **fetch})

# COMMAND ----------
silver_args = {**shared, "batch_id": batch_id, "inject_bad_bar": "no", "run_storage_lab": "no"}
silver_result = dbutils.notebook.run("02_silver", TIMEOUT_SECONDS, silver_args)
print(silver_result)

# COMMAND ----------
dbutils.notebook.run("03_gold", TIMEOUT_SECONDS, shared)

# COMMAND ----------
report = dbutils.notebook.run("04_verify", TIMEOUT_SECONDS, {
    **shared, **fetch, "batch_id": batch_id, "silver_result": silver_result})
print(report)
dbutils.notebook.exit(report)
