# Evidence

Produced by running `job_driver.py` on Databricks Free Edition (serverless compute, Unity Catalog) on 2027-01-01.

Free Edition blocked Yahoo Finance: a live run failed in Bronze with `Could not resolve host: query2.finance.yahoo.com`, wrote nothing, and stopped the pipeline. This run therefore loaded a Yahoo download made earlier the same day with `fetch_snapshot.py`. To repeat it, set `snapshot_file` to `yahoo_snapshot.json`.

## Run settings

| Parameter | Value |
| --- | --- |
| catalog | `workspace` |
| schema | `default` |
| prefix | `hw1_20270101_123308` |
| symbols | `AAPL,MSFT,NVDA` |
| start | `2023-01-01` |
| end | `2026-12-31` |
| snapshot_file | `yahoo_snapshot.json` |
| batch_id | `31fc1e905009ae8be9e3b479cb842a8ae9a9aecf15f754f321c8ae10643455aa` |
| inject_bad_bar | `no` |
| run_storage_lab | `no` |
| Spark version | `4.2.0` |

`end` is exclusive.

## Bronze snapshots for this batch

| Ticker | From | To (exclusive) | Fetched at (UTC) | Raw bars |
| --- | --- | --- | --- | --- |
| AAPL | 2023-01-01 | 2026-12-31 | 2027-01-01T12:20:13.482648+00:00 | 1002 |
| MSFT | 2023-01-01 | 2026-12-31 | 2027-01-01T12:20:13.482648+00:00 | 1002 |
| NVDA | 2023-01-01 | 2026-12-31 | 2027-01-01T12:20:13.482648+00:00 | 1002 |

These are real Yahoo Finance downloads, made outside this workspace by `fetch_snapshot.py` and loaded by Bronze from `yahoo_snapshot.json`.

## Accepted bars in published Silver

Silver holds exactly the accepted bars of batch `31fc1e905009ae8be9e3b479cb842a8ae9a9aecf15f754f321c8ae10643455aa`.

| Ticker | Accepted bars | First | Last |
| --- | --- | --- | --- |
| AAPL | 1002 | 2023-01-03 | 2026-12-30 |
| MSFT | 1002 | 2023-01-03 | 2026-12-30 |
| NVDA | 1002 | 2023-01-03 | 2026-12-30 |

Sample rows:

| Ticker | Date | Close | Volume |
| --- | --- | --- | --- |
| AAPL | 2026-12-30 | 339.98 | 27,779,700 |
| AAPL | 2026-12-29 | 343.40 | 20,693,500 |
| MSFT | 2026-12-30 | 462.17 | 15,204,900 |
| MSFT | 2026-12-29 | 461.84 | 11,752,500 |
| NVDA | 2026-12-30 | 136.67 | 158,010,000 |
| NVDA | 2026-12-29 | 140.11 | 136,084,400 |

## Quarantine and warnings for this batch

The batch has no rejected rows.

`zero_volume` warning count: **0**

## Notebook output

```text
01_bronze returned: 31fc1e905009ae8be9e3b479cb842a8ae9a9aecf15f754f321c8ae10643455aa
02_silver returned: {"accepted": 3006, "batch_id": "31fc1e905009ae8be9e3b479cb842a8ae9a9aecf15f754f321c8ae10643455aa", "rejected": {}, "warnings": {"zero_volume": 0}}
03_gold published: gold_monthly (144 rows)
03_gold published: gold_crossovers (15 rows)
```

## Monthly Gold reconciled to Silver

AAPL, 2026-12:

| Source | Sessions | Total volume |
| --- | --- | --- |
| Gold | 21 | 849,935,500 |
| Silver | 21 | 849,935,500 |

All 144 ticker-months match.

## Published crossover events

| Ticker | Date | Bar no. | Signal | Previous SMA 50 | Previous SMA 200 | SMA 50 | SMA 200 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| AAPL | 2024-03-13 | 300 | death_cross | 184.1992 | 183.8796 | 183.7712 | 183.8703 |
| AAPL | 2024-06-13 | 364 | golden_cross | 181.5936 | 182.1121 | 182.4854 | 182.2824 |
| AAPL | 2025-04-07 | 567 | death_cross | 229.0204 | 229.0060 | 228.1940 | 228.8419 |
| AAPL | 2025-09-15 | 677 | golden_cross | 221.1258 | 221.5177 | 221.5888 | 221.5518 |
| MSFT | 2024-11-01 | 462 | death_cross | 420.7910 | 420.7458 | 420.6874 | 420.8283 |
| MSFT | 2024-11-13 | 470 | golden_cross | 421.3812 | 421.3980 | 421.7072 | 421.4811 |
| MSFT | 2024-11-25 | 478 | death_cross | 421.9104 | 421.8257 | 421.6594 | 421.8169 |
| MSFT | 2024-12-13 | 491 | golden_cross | 423.3788 | 423.6006 | 423.9934 | 423.7687 |
| MSFT | 2025-02-25 | 538 | death_cross | 426.6078 | 426.2721 | 425.6992 | 426.2149 |
| MSFT | 2025-06-10 | 611 | golden_cross | 418.1512 | 418.4289 | 419.9936 | 418.6628 |
| MSFT | 2026-01-21 | 765 | death_cross | 483.7818 | 482.6206 | 482.7220 | 482.9756 |
| MSFT | 2026-08-31 | 918 | golden_cross | 430.6526 | 431.1756 | 433.2104 | 431.1687 |
| NVDA | 2025-03-20 | 555 | death_cross | 128.0046 | 127.7051 | 127.3866 | 127.7496 |
| NVDA | 2025-06-27 | 623 | golden_cross | 128.6502 | 128.9471 | 129.5612 | 129.2035 |
| NVDA | 2026-11-27 | 980 | death_cross | 203.6544 | 202.8741 | 202.2774 | 202.6763 |

An independent plain-Python calculation from Silver gives the same events.

## Replay

Silver and Gold were rerun from the saved Bronze batch without calling Yahoo.

| Table | Rows before | Rows after | Contents identical |
| --- | --- | --- | --- |
| silver | 3006 | 3006 | yes |
| quarantine | 0 | 0 | yes |
| gold_monthly | 144 | 144 | yes |
| gold_crossovers | 15 | 15 | yes |

Duplicate bar keys in Silver after replay: **0**

## Inline checks

These use constructed rows, not live data, and call the same functions as the pipeline. Source: `inline_checks.py`.

Crossover results are listed as (bar number, signal, previous SMA 50, previous SMA 200, SMA 50, SMA 200).

| Case | Expected | Actual |
| --- | --- | --- |
| Weekend bar with fractional volume | `['weekend_session']` | `['weekend_session']` |
| Weekday bar with fractional volume | `['fractional_volume']` | `['fractional_volume']` |
| Zero-volume bar is accepted | `['None']` | `['None']` |
| Zero-volume bar in rollup (sessions, volume) | `(1, 0.0)` | `(1, 0.0)` |
| Whole-valued 1200.0 accepted once; duplicate collapsed | `['None']` | `['None']` |
| Two valid versions of one bar key | `['conflicting_bar_key', 'conflicting_bar_key']` | `['conflicting_bar_key', 'conflicting_bar_key']` |
| zero_volume warning excludes the conflicted zero-volume bar | `1` | `1` |
| Negative fractional volume fails baseline first | `['invalid_ohlcv']` | `['invalid_ohlcv']` |
| Fractional version does not conflict with the valid one | `['None', 'fractional_volume']` | `['None', 'fractional_volume']` |
| BTC-USD weekend bar is accepted | `['None']` | `['None']` |
| AAPL rollup (sessions, volume) | `(2, 1200.0)` | `(2, 1200.0)` |
| Golden cross at bar 201, then same side for 20 bars | `[(201, 'golden_cross', 100.0, 100.0, 100.2, 100.05)]` | `[(201, 'golden_cross', 100.0, 100.0, 100.2, 100.05)]` |
| Death cross at bar 201, then same side for 20 bars | `[(201, 'death_cross', 100.0, 100.0, 99.8, 99.95)]` | `[(201, 'death_cross', 100.0, 100.0, 99.8, 99.95)]` |
| Warm-up: price jump at bar 150, only 200 bars | `[]` | `[]` |
| Already above when the first sma_200 appears | `[]` | `[]` |
| Equal averages throughout (flat 100.1) | `[]` | `[]` |
