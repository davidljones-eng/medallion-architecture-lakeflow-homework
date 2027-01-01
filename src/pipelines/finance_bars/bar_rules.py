"""Validation and aggregation logic shared by the notebooks and the inline checks."""

import os
import re

from pyspark.sql import Window, functions as F

PRICES = ("open", "high", "low", "close", "volume")
SERIES = ("source", "symbol", "bar_interval")
KEY = (*SERIES, "bar_date")
COLUMNS = (*KEY, *PRICES)
BAR_SCHEMA = "array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>"
# Other Yahoo tickers, such as BTC-USD, can trade on weekends.
WEEKDAY_SYMBOLS = ("AAPL", "MSFT", "NVDA")

_FINITE = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)
VALID_OHLCV = f"""
  {_FINITE}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""


def table_namer(catalog, schema, prefix):
    """Validate the shared parameters and return a function that builds full table names."""
    if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
        raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
    local = os.environ.get("MEDALLION_LOCAL") == "1"  # set only by run_local.py
    if catalog.lower() in {"hive_metastore", "spark_catalog"} and not local:
        raise ValueError("Set catalog to a writable Unity Catalog catalog from Catalog Explorer.")
    return lambda suffix: f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"


def parse_batch(batch):
    """Explode Bronze snapshots into one row per daily record."""
    return (
        batch.withColumn("record", F.explode_outer(F.from_json("payload", BAR_SCHEMA)))
        .select(*SERIES, "requested_from", "requested_to_exclusive",
                F.col("record").isNull().alias("missing_record"),
                F.col("record.date").alias("raw_date"),
                *(F.col(f"record.{name}").alias(name) for name in PRICES))
        .withColumn("bar_date", F.expr("try_cast(raw_date AS DATE)"))
    )


def classify_bars(bars):
    """Add reject_reason: baseline, then weekend, then fractional volume, then conflicts."""
    yahoo_daily = (F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")
    weekend = yahoo_daily & F.col("symbol").isin(*WEEKDAY_SYMBOLS) & F.dayofweek("bar_date").isin(1, 7)
    fractional = yahoo_daily & (F.col("volume") % 1 != 0)
    classified = bars.dropDuplicates().withColumn(
        "reject_reason",
        F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
         .when(~F.coalesce(F.expr("""
             raw_date = CAST(bar_date AS STRING)
             AND bar_date >= CAST(requested_from AS DATE)
             AND bar_date < CAST(requested_to_exclusive AS DATE)
         """), F.lit(False)), F.lit("invalid_session_date"))
         .when(~F.coalesce(F.expr(VALID_OHLCV), F.lit(False)), F.lit("invalid_ohlcv"))
         .when(weekend, F.lit("weekend_session"))
         .when(fractional, F.lit("fractional_volume")),
    )
    return classified.withColumn(
        "valid_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*KEY)),
    ).withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
               F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason")),
    )


def accepted_bars(classified):
    return classified.where("reject_reason IS NULL").select(*COLUMNS)


def zero_volume_count(accepted):
    """Count the warning on accepted bars only, so it runs after conflict handling."""
    return accepted.where(
        "source = 'yahoo' AND bar_interval = '1d' AND volume = 0").count()


def monthly_rollup(bars):
    return (
        bars.groupBy(*SERIES, F.trunc("bar_date", "MONTH").alias("bar_month"))
        .agg(F.min("bar_date").alias("first_session"), F.max("bar_date").alias("last_session"),
             F.count(F.lit(1)).alias("observed_sessions"),
             F.min_by("open", "bar_date").alias("first_open"),
             F.max("high").alias("period_high"), F.min("low").alias("period_low"),
             F.min_by("close", "bar_date").alias("first_close"),
             F.max_by("close", "bar_date").alias("last_close"),
             F.sum("volume").alias("total_volume"))
        .withColumn("close_change_pct", F.when(
            F.col("observed_sessions") > 1,
            100.0 * (F.col("last_close") / F.col("first_close") - 1.0)))
    )


def _exact_mean():
    """Return a UDF for the arithmetic mean of doubles, rounded once to the nearest double.

    Closes are used exactly as stored in Silver, at any size a double can hold. A plain
    floating-point average rounds at every step, so a flat price of 100.1 gives different 50- and
    200-bar averages and a false cross. The function is nested so Spark sends its code to the
    workers, which may not be able to import this file.
    """
    def mean(closes):
        from fractions import Fraction
        return float(sum(map(Fraction, closes)) / len(closes))
    return F.udf(mean, "double")


def sma_by_session(bars):
    """Add current and previous SMAs to daily bars, null until 50 or 200 bars are available."""
    bars = bars.where("bar_interval = '1d'")  # crossover signals are daily only
    series = Window.partitionBy(*SERIES).orderBy("bar_date")
    mean = _exact_mean()
    result = bars.withColumn("session_number", F.row_number().over(series))
    for size in (50, 200):
        window = series.rowsBetween(-(size - 1), 0)
        result = result.withColumn(f"closes_{size}", F.collect_list("close").over(window))
    for size in (50, 200):
        result = result.withColumn(f"sma_{size}", F.when(
            F.col("session_number") >= size, mean(f"closes_{size}"))).drop(f"closes_{size}")
    for size in (50, 200):
        result = result.withColumn(f"prev_sma_{size}", F.lag(f"sma_{size}").over(series))
    return result


def crossover_details(bars):
    """Return one row per event, including the previous SMAs used in the comparison."""
    signal = F.when(
        (F.col("prev_sma_50") <= F.col("prev_sma_200")) & (F.col("sma_50") > F.col("sma_200")),
        F.lit("golden_cross"),
    ).when(
        (F.col("prev_sma_50") >= F.col("prev_sma_200")) & (F.col("sma_50") < F.col("sma_200")),
        F.lit("death_cross"),
    )
    smas = ("prev_sma_50", "prev_sma_200", "sma_50", "sma_200")
    return (sma_by_session(bars).withColumn("signal_type", signal).where("signal_type IS NOT NULL")
            .select(*KEY, "session_number", *smas, "signal_type"))


def crossover_events(bars):
    return crossover_details(bars).select(*KEY, "sma_50", "sma_200", "signal_type")
