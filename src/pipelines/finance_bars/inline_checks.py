"""Inline Spark checks for quality rules and signals. They never touch the live tables."""

import json
import math
from datetime import date, timedelta

from bar_rules import (accepted_bars, classify_bars, crossover_details, monthly_rollup,
                       parse_batch, zero_volume_count)

SAT, MON, TUE, WED, THU = (f"2025-02-{day:02d}" for day in (1, 3, 4, 5, 6))


def record(day, volume, close=101.0):
    return dict(date=day, open=100.0, high=max(102.0, close), low=min(99.0, close),
                close=close, volume=volume)


def snapshot_rows(symbol, records):
    return ("inline", "yahoo", symbol, "1d", "2025-02-01", "2025-03-01", json.dumps(records))


def close_series(spark, closes, interval="1d"):
    """Build accepted bars on consecutive calendar days; only their order matters here."""
    first = date(2024, 1, 1)
    rows = [("yahoo", "INLINE", interval, first + timedelta(days=i), *(float(c),) * 4, 1000.0)
            for i, c in enumerate(closes)]
    return spark.createDataFrame(rows, """source string, symbol string, bar_interval string,
        bar_date date, open double, high double, low double, close double, volume double""")


def quality_checks(spark):
    pages = spark.createDataFrame([
        snapshot_rows("AAPL", [
            record(SAT, 10.5),                         # breaks two rules
            record(MON, 10.5),                         # fractional only
            record(TUE, 0.0),                          # accepted, with a warning
            record(WED, 1200.0), record(WED, 1200.0),  # exact duplicate
            record(THU, 0.0), record(THU, 7.0),        # conflicting values
            record("2025-02-07", -1.5),                # baseline comes first
        ]),
        snapshot_rows("MSFT", [record(MON, 10.5), record(MON, 20.0)]),
        snapshot_rows("BTC-USD", [record(SAT, 50.0)]),
    ], """batch_id string, source string, symbol string, bar_interval string,
          requested_from string, requested_to_exclusive string, payload string""")
    classified = classify_bars(parse_batch(pages))
    accepted = accepted_bars(classified)

    def reasons(symbol, day):
        return sorted(str(r.reject_reason) for r in classified.where(
            f"symbol = '{symbol}' AND raw_date = '{day}'").collect())

    month = {r.symbol: r for r in monthly_rollup(accepted).collect()}
    zero_only = monthly_rollup(accepted.where(f"bar_date = DATE '{TUE}'")).first()
    return [
        ("Weekend bar with fractional volume", ["weekend_session"], reasons("AAPL", SAT)),
        ("Weekday bar with fractional volume", ["fractional_volume"], reasons("AAPL", MON)),
        ("Zero-volume bar is accepted", ["None"], reasons("AAPL", TUE)),
        ("Zero-volume bar in rollup (sessions, volume)", (1, 0.0),
         (zero_only.observed_sessions, zero_only.total_volume)),
        ("Whole-valued 1200.0 accepted once; duplicate collapsed", ["None"], reasons("AAPL", WED)),
        ("Two valid versions of one bar key", ["conflicting_bar_key"] * 2, reasons("AAPL", THU)),
        ("zero_volume warning excludes the conflicted zero-volume bar", 1,
         zero_volume_count(accepted)),
        ("Negative fractional volume fails baseline first", ["invalid_ohlcv"],
         reasons("AAPL", "2025-02-07")),
        ("Fractional version does not conflict with the valid one", ["None", "fractional_volume"],
         reasons("MSFT", MON)),
        ("BTC-USD weekend bar is accepted", ["None"], reasons("BTC-USD", SAT)),
        ("AAPL rollup (sessions, volume)", (2, 1200.0),
         (month["AAPL"].observed_sessions, month["AAPL"].total_volume)),
    ]


def crossover_checks(spark):
    def events(closes):
        rows = crossover_details(close_series(spark, closes)).orderBy("bar_date").collect()
        return [(r.session_number, r.signal_type, r.prev_sma_50, r.prev_sma_200, r.sma_50, r.sma_200)
                for r in rows]

    def signals(closes):
        """Return (bar, signal, whether the published averages themselves show the cross)."""
        return [(n, s, a50 > a200 if s == "golden_cross" else a50 < a200)
                for n, s, _, _, a50, a200 in events(closes)]

    def mixed_intervals():
        """Same ticker and dates in two intervals: daily falls, hourly rises."""
        bars = close_series(spark, flat + [90.0] * 21).unionByName(
            close_series(spark, flat + [110.0] * 21, interval="1h"))
        found = [(r.bar_interval, r.session_number, r.signal_type)
                 for r in crossover_details(bars).orderBy("bar_interval", "bar_date").collect()]
        return found, sorted({r.bar_interval for r in monthly_rollup(bars).collect()})

    flat = [100.0] * 200
    step = math.ulp(100.0)  # the gap between 100.0 and the next double, about 1.4e-14
    return [
        ("Golden cross at bar 201, then same side for 20 bars",
         [(201, "golden_cross", 100.0, 100.0, 100.2, 100.05)], events(flat + [110.0] * 21)),
        ("Death cross at bar 201, then same side for 20 bars",
         [(201, "death_cross", 100.0, 100.0, 99.8, 99.95)], events(flat + [90.0] * 21)),
        ("Mixed 1d and 1h bars: only the daily series signals, and the rollup keeps both intervals",
         ([("1d", 201, "death_cross")], ["1d", "1h"]), mixed_intervals()),
        ("Warm-up: price jump at bar 150, only 200 bars", [],
         events([100.0] * 149 + [110.0] * 51)),
        ("Already above when the first sma_200 appears", [],
         events([100.0] * 150 + [110.0] * 55)),
        ("Equal averages throughout (flat 100.1)", [], events([100.1] * 230)),
        ("Near-equal: sma_50 one double step above sma_200", [(201, "golden_cross", True)],
         signals(flat + [100.0 + 50 * step])),
        ("Near-equal: sma_50 one double step below sma_200", [(201, "death_cross", True)],
         signals(flat + [100.0 - 50 * step])),
        ("Near-equal: gap too small for a double, so the published averages are equal", [],
         signals(flat + [100.0 + step])),
        ("Above, then exactly equal at bar 251 (both 100.06, no signal), then above",
         [(201, "golden_cross", True), (252, "golden_cross", True)],
         signals(flat + [109.0] + [100.0] * 49 + [103.0, 200.0])),
        ("Very small closes (1e-12)", [(201, "golden_cross", True)],
         signals([1e-12] * 200 + [1.1e-12])),
        ("Very large closes (1e300)", [(201, "death_cross", True)],
         signals([1e300] * 200 + [0.9e300])),
    ]


def run_inline_checks(spark):
    """Return (name, expected, actual) rows and fail on any mismatch."""
    results = quality_checks(spark) + crossover_checks(spark)
    failed = [r for r in results if r[1] != r[2]]
    assert not failed, f"Inline checks failed (name, expected, actual): {failed}"
    return results
