# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: monthly stock summary and crossover events
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook rebuilds two managed
# MAGIC Delta tables from all current Silver rows. It never reads Bronze or quarantine.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_lab",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
from bar_rules import crossover_events, monthly_rollup, table_namer

table = table_namer(*(dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix")))
silver, gold, crossovers = (table(s) for s in ("silver", "gold_monthly", "gold_crossovers"))
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")
bars = spark.table(silver)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------
monthly_rollup(bars).createOrReplaceTempView("lab_monthly")
spark.sql(f"CREATE OR REPLACE TABLE {gold} USING DELTA AS SELECT * FROM lab_monthly")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == bars.count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Publish crossover events
# MAGIC Averages use the last 50 and 200 accepted bars, including the current one. The 201st bar
# MAGIC is the first that can signal. The table is published even when there are no events.

# COMMAND ----------
crossover_events(bars).createOrReplaceTempView("lab_crossovers")
spark.sql(f"CREATE OR REPLACE TABLE {crossovers} USING DELTA AS SELECT * FROM lab_crossovers")
print(f"Crossover events: {spark.table(crossovers).count()}")
display(spark.table(crossovers).orderBy("source", "symbol", "bar_date"))
