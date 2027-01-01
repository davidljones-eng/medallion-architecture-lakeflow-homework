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

from bar_rules import (COLUMNS, KEY, accepted_bars, classify_bars, parse_batch, table_namer)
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
symbol, month = pick
silver_sql = f"""SELECT bar_date, volume
FROM {table('silver')}
WHERE symbol = '{symbol}' AND bar_interval = '1d' AND trunc(bar_date, 'MONTH') = DATE '{month}'
ORDER BY bar_date"""
gold_sql = f"""SELECT observed_sessions, total_volume
FROM {table('gold_monthly')}
WHERE symbol = '{symbol}' AND bar_interval = '1d' AND bar_month = DATE '{month}'"""
days = spark.sql(silver_sql).collect()
gold_row = spark.sql(gold_sql).first()
payload = next(json.loads(p.payload) for p in pages if p.symbol == symbol)
bronze_volume = {bar["date"]: bar["volume"] for bar in payload}
assert all(bronze_volume[str(d.bar_date)] == d.volume for d in days), "Silver and Bronze volumes differ."
total = sum(d.volume for d in days)
assert (len(days), total) == (gold_row.observed_sessions, gold_row.total_volume), "Gold and Silver differ."
section("Monthly Gold reconciled to Silver", f"{symbol}, {month:%Y-%m}, batch `{batch_id}`.", "",
        "```sql", "-- Silver", silver_sql + ";", "", "-- Gold", gold_sql + ";", "```", "",
        "Silver rows returned, next to the same dates in this batch's Bronze snapshot:", "",
        *md_table(("Date", "Silver volume", "Bronze volume"),
                  [(d.bar_date, f"{d.volume:,.0f}", f"{bronze_volume[str(d.bar_date)]:,.0f}") for d in days]),
        "", *md_table(("Source", "Sessions", "Total volume"), [
            ("Silver rows above, added up", len(days), f"{total:,.0f}"),
            ("Gold row", gold_row.observed_sessions, f"{gold_row.total_volume:,.0f}")]),
        "", f"All {len(gold_rows)} ticker-months match.")

# COMMAND ----------
# Recompute signals and SMAs in plain Python from Silver closes, without the pipeline's functions.
CROSSOVER_COLUMNS = ("source", "symbol", "bar_interval", "bar_date", "sma_50", "sma_200", "signal_type")
def stored_crossovers():
    rows = spark.table(table("gold_crossovers")).select(*CROSSOVER_COLUMNS).orderBy("symbol", "bar_date")
    return [tuple(r) for r in rows.collect()]

expected, explained = [], []
for symbol in symbols:
    bars = [(r.bar_date, r.close) for r in
            silver.where((F.col("symbol") == symbol) & (F.col("bar_interval") == "1d"))
            .orderBy("bar_date").select("bar_date", "close").collect()]
    def sma(i, size):
        return float(sum(Fraction(c) for _, c in bars[i - size + 1:i + 1]) / size)
    for i in range(200, len(bars)):
        old50, old200, new50, new200 = sma(i - 1, 50), sma(i - 1, 200), sma(i, 50), sma(i, 200)
        if (old50 <= old200 and new50 > new200) or (old50 >= old200 and new50 < new200):
            signal = "golden_cross" if new50 > new200 else "death_cross"
            expected.append(("yahoo", symbol, "1d", bars[i][0], new50, new200, signal))
            (day, added), (dropped_day, dropped) = bars[i], bars[i - 50]
            explained.append((symbol, day, i + 1, signal, f"{old50:.4f}", f"{old200:.4f}",
                              f"{new50:.4f}", f"{new200:.4f}", f"{added:.2f}", f"{dropped:.2f} ({dropped_day})",
                              f"{(added - dropped) / 50:+.4f}", f"{new50 - old50:+.4f}"))
stored_before = stored_crossovers()
assert stored_before == expected, "Stored crossovers differ from the plain-Python calculation."
section("Crossover events explained",
        "Each event in the stored table, with the previous session's averages. The last two columns "
        "should agree: SMA 50 moves by (close added - close dropped) / 50.", "",
        *(md_table(("Ticker", "Date", "Bar no.", "Signal", "Previous SMA 50", "Previous SMA 200", "SMA 50",
                    "SMA 200", "Close added", "Close dropped from the 50-bar window",
                    "(added - dropped) / 50", "SMA 50 change"), explained)
          if explained else ["The table is published and empty."]),
        "", "A plain-Python calculation from Silver closes matches every stored date, signal, and SMA exactly.")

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

stored_after = stored_crossovers()
assert stored_before == stored_after, "Stored crossover rows changed on replay."
for label, rows in (("before", stored_before), ("after", stored_after)):
    section(f"Stored crossover rows {label} replay",
            f"Every column of `{shared['prefix']}_gold_crossovers`, read from the table at full precision.", "",
            *(md_table(CROSSOVER_COLUMNS, rows) if rows else ["The table is published and empty."]))

history = []
for name in ("bronze", *OUTPUTS):
    for h in spark.sql(f"DESCRIBE HISTORY {table(name)}").orderBy("version").collect():
        metrics = h.operationMetrics or {}
        history.append((name, h.version, h.timestamp, h.operation, metrics.get("numTargetRowsInserted", ""),
                        metrics.get("numTargetRowsUpdated", ""), metrics.get("numOutputRows", "")))
section("Delta table history", "Writes recorded by Delta for this run's tables, including the replay.", "",
        *md_table(("Table", "Version", "Timestamp", "Operation", "Inserted", "Updated", "Output rows"), history))

# COMMAND ----------
section("Inline checks", "These use constructed rows, not live data, and call the same functions as "
        "the pipeline. Source: `inline_checks.py`.", "",
        "Crossover results are listed as (bar number, signal, previous SMA 50, previous SMA 200, SMA 50, SMA 200).",
        "", *md_table(("Case", "Expected", "Actual"),
                      [(n, f"`{e}`", f"`{a}`") for n, e, a in run_inline_checks(spark)]))

# COMMAND ----------
dbutils.notebook.exit("\n".join(report))
