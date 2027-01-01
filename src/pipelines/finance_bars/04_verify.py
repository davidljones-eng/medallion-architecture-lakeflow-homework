# Databricks notebook source
# MAGIC %md
# MAGIC # Verify the published tables, replay, and uncovered cases
# MAGIC Run by `job_driver` after Gold. It replays Silver and Gold from the saved Bronze batch
# MAGIC without calling Yahoo, and returns the evidence as Markdown.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog, "schema": active_schema, "prefix": "", "batch_id": "",
    "symbols": "AAPL,MSFT,NVDA", "start": "", "end": "", "silver_result": "",
    "snapshot_file": "",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
import json
from fractions import Fraction

from pyspark.sql import functions as F

from bar_rules import (COLUMNS, KEY, accepted_bars, classify_bars, crossover_details, parse_batch,
                       table_namer)
from inline_checks import run_inline_checks

MIN_BARS = 201
params = {name: dbutils.widgets.get(name).strip() for name in (
    "catalog", "schema", "prefix", "symbols", "start", "end", "snapshot_file", "batch_id")}
shared = {name: params[name] for name in ("catalog", "schema", "prefix")}
batch_id = params["batch_id"]
first_result = json.loads(dbutils.widgets.get("silver_result"))
table = table_namer(**shared)
symbols = sorted({s.strip().upper() for s in params["symbols"].split(",") if s.strip()})
bronze, silver = spark.table(table("bronze")).where(F.col("batch_id") == batch_id), spark.table(table("silver"))

report = []
def section(title, *lines):
    report.extend([f"## {title}", "", *lines, ""])

def md_table(header, rows):
    return ["| " + " | ".join(map(str, line)) + " |"
            for line in (header, ["---"] * len(header), *rows)]

# COMMAND ----------
section("Run settings", *md_table(("Parameter", "Value"), [
    *((k, f"`{v}`" if v else "(blank)") for k, v in params.items()), ("inject_bad_bar", "`no`"), ("run_storage_lab", "`no`"),
    ("Spark version", f"`{spark.version}`")]), "", "`end` is exclusive.")

pages = bronze.orderBy("symbol").collect()
assert [p.symbol for p in pages] == symbols, "Bronze does not hold one snapshot per configured ticker."
section("Bronze snapshots for this batch", *md_table(
    ("Ticker", "From", "To (exclusive)", "Fetched at (UTC)", "Raw bars"),
    [(p.symbol, p.requested_from, p.requested_to_exclusive, p.fetched_at, len(json.loads(p.payload)))
     for p in pages]), "",
    f"These are real Yahoo Finance downloads, made outside this workspace by `fetch_snapshot.py` and "
    f"loaded by Bronze from `{params['snapshot_file']}`." if params["snapshot_file"]
    else "Bronze downloaded these directly from Yahoo Finance during this run.")

# COMMAND ----------
# Reclassify the saved Bronze batch and compare it with what Silver published.
assert first_result["batch_id"] == batch_id, "Silver reported a different batch."
accepted = accepted_bars(classify_bars(parse_batch(bronze)))
assert not accepted.exceptAll(silver.select(*COLUMNS)).take(1), "Accepted bars are missing from Silver."
assert not silver.select(*COLUMNS).exceptAll(accepted).take(1), (
    "Silver holds bars from another batch. Use a fresh prefix.")
counts = silver.groupBy("symbol").agg(
    F.count(F.lit(1)).alias("n"), F.min("bar_date").alias("first"), F.max("bar_date").alias("last")
).orderBy("symbol").collect()
short = [s for s in symbols if {c.symbol: c.n for c in counts}.get(s, 0) < MIN_BARS]
assert not short, f"Fewer than {MIN_BARS} accepted bars for {short}. Use an earlier start date."
section("Accepted bars in published Silver",
        f"Silver holds exactly the accepted bars of batch `{batch_id}`.", "",
        *md_table(("Ticker", "Accepted bars", "First", "Last"), counts), "", "Sample rows:", "",
        *md_table(("Ticker", "Date", "Close", "Volume"), [
            (r.symbol, r.bar_date, f"{r.close:.2f}", f"{r.volume:,.0f}")
            for s in symbols for r in silver.where(F.col("symbol") == s).orderBy(F.desc("bar_date")).limit(2).collect()]))

quarantined = {r.reject_reason: r["count"] for r in spark.table(table("quarantine")).where(
    F.col("batch_id") == batch_id).groupBy("reject_reason").count().collect()}
assert quarantined == first_result["rejected"], "Quarantine does not match Silver's report."
section("Quarantine and warnings for this batch",
        *(md_table(("Reject reason", "Rows"), sorted(quarantined.items()))
          if quarantined else ["The batch has no rejected rows."]), "",
        f"`zero_volume` warning count: **{first_result['warnings']['zero_volume']}**")

section("Notebook output", "```text", f"01_bronze returned: {batch_id}",
        f"02_silver returned: {json.dumps(first_result, sort_keys=True)}",
        *(f"03_gold published: {name} ({spark.table(table(name)).count()} rows)"
          for name in ("gold_monthly", "gold_crossovers")), "```")

# COMMAND ----------
gold_rows = {(r.symbol, r.bar_month): (r.observed_sessions, r.total_volume)
             for r in spark.table(table("gold_monthly")).collect()}
silver_rows = {(r.symbol, r.m): (r.n, r.v) for r in silver.groupBy(
    "symbol", F.trunc("bar_date", "MONTH").alias("m")).agg(
    F.count(F.lit(1)).alias("n"), F.sum("volume").alias("v")).collect()}
assert gold_rows == silver_rows, "Monthly Gold does not reconcile to Silver."
pick = max(k for k in gold_rows if k[0] == symbols[0])
section("Monthly Gold reconciled to Silver", f"{pick[0]}, {pick[1]:%Y-%m}:", "", *md_table(
    ("Source", "Sessions", "Total volume"),
    [(name, rows[pick][0], f"{rows[pick][1]:,.0f}")
     for name, rows in (("Gold", gold_rows), ("Silver", silver_rows))]),
    "", f"All {len(gold_rows)} ticker-months match.")

# COMMAND ----------
# Recompute the signals in plain Python with exact fractions, independently of the Spark logic.
expected = []
for symbol in symbols:
    bars = [(r.bar_date, Fraction(r.close)) for r in
            silver.where(F.col("symbol") == symbol).orderBy("bar_date").select("bar_date", "close").collect()]
    def gap(i):
        return sum(c for _, c in bars[i - 49:i + 1]) / 50 - sum(c for _, c in bars[i - 199:i + 1]) / 200
    for i in range(200, len(bars)):
        before, now = gap(i - 1), gap(i)
        if before <= 0 < now or now < 0 <= before:
            expected.append((symbol, bars[i][0], "golden_cross" if now > 0 else "death_cross"))
events = spark.table(table("gold_crossovers")).orderBy("symbol", "bar_date").collect()
assert [(e.symbol, e.bar_date, e.signal_type) for e in events] == expected, "Crossovers do not match."
details = crossover_details(silver).orderBy("symbol", "bar_date").collect()
section("Published crossover events", *(md_table(
    ("Ticker", "Date", "Bar no.", "Signal", "Previous SMA 50", "Previous SMA 200", "SMA 50", "SMA 200"),
    [(d.symbol, d.bar_date, d.session_number, d.signal_type,
      *(f"{v:.4f}" for v in (d.prev_sma_50, d.prev_sma_200, d.sma_50, d.sma_200))) for d in details])
    if events else ["The table is published and empty."]),
    "", "An independent plain-Python calculation from Silver gives the same events.")

# COMMAND ----------
OUTPUTS = ("silver", "quarantine", "gold_monthly", "gold_crossovers")
def capture():
    result = {}
    for name in OUTPUTS:
        df = spark.table(table(name))
        if name == "quarantine":
            df = df.where(F.col("batch_id") == batch_id)
        result[name] = sorted(map(repr, df.collect()))
    return result

before = capture()
replay_result = json.loads(dbutils.notebook.run("02_silver", 1800, {
    **shared, "batch_id": batch_id, "inject_bad_bar": "no", "run_storage_lab": "no"}))
dbutils.notebook.run("03_gold", 1800, shared)
after = capture()
assert replay_result == first_result, "Silver reported different results on replay."
duplicates = spark.table(table("silver")).groupBy(*KEY).count().where("count > 1").count()
assert duplicates == 0, "Silver has duplicate bar keys after replay."
assert before == after, f"Replay changed: {[n for n in OUTPUTS if before[n] != after[n]]}"
section("Replay", "Silver and Gold were rerun from the saved Bronze batch without calling Yahoo.", "",
        *md_table(("Table", "Rows before", "Rows after", "Contents identical"),
                  [(n, len(before[n]), len(after[n]), "yes") for n in OUTPUTS]),
        "", f"Duplicate bar keys in Silver after replay: **{duplicates}**")

# COMMAND ----------
section("Inline checks", "These use constructed rows, not live data, and call the same functions as "
        "the pipeline. Source: `inline_checks.py`.", "",
        "Crossover results are listed as (bar number, signal, previous SMA 50, previous SMA 200, SMA 50, SMA 200).",
        "", *md_table(("Case", "Expected", "Actual"),
                      [(n, f"`{e}`", f"`{a}`") for n, e, a in run_inline_checks(spark)]))

# COMMAND ----------
dbutils.notebook.exit("\n".join(report))
