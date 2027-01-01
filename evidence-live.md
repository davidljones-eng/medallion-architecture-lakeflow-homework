# Evidence: live Yahoo fetch, local Spark

Produced by `run_local.py` with a live Yahoo fetch on local Spark and Delta Lake, not on Databricks. `spark_catalog` is the local catalog, not Unity Catalog. The notebook output from this run, including the Bronze write and the Silver result, is in `evidence-live-output.txt`. The Databricks run that used a saved download is in `evidence.md`.

## Run settings

| Parameter | Value |
| --- | --- |
| catalog | `spark_catalog` |
| schema | `default` |
| prefix | `hw1_20270101_151318` |
| symbols | `AAPL,MSFT,NVDA` |
| start | `2023-01-01` |
| end | `2026-12-31` |
| snapshot_file | (blank) |
| batch_id | `31fc1e905009ae8be9e3b479cb842a8ae9a9aecf15f754f321c8ae10643455aa` |
| inject_bad_bar | `no` |
| run_storage_lab | `no` |
| Spark version | `4.2.1` |

`end` is exclusive.

## Bronze snapshots for this batch

| Ticker | From | To (exclusive) | Fetched at (UTC) | Raw bars |
| --- | --- | --- | --- | --- |
| AAPL | 2023-01-01 | 2026-12-31 | 2027-01-01T15:13:22.965387+00:00 | 1002 |
| MSFT | 2023-01-01 | 2026-12-31 | 2027-01-01T15:13:22.965387+00:00 | 1002 |
| NVDA | 2023-01-01 | 2026-12-31 | 2027-01-01T15:13:22.965387+00:00 | 1002 |

Bronze downloaded these directly from Yahoo Finance during this run.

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

AAPL, 2026-12, batch `31fc1e905009ae8be9e3b479cb842a8ae9a9aecf15f754f321c8ae10643455aa`.

```sql
-- Silver
SELECT bar_date, volume
FROM `spark_catalog`.`default`.`hw1_20270101_151318_silver`
WHERE symbol = 'AAPL' AND bar_interval = '1d' AND trunc(bar_date, 'MONTH') = DATE '2026-12-01'
ORDER BY bar_date;

-- Gold
SELECT observed_sessions, total_volume
FROM `spark_catalog`.`default`.`hw1_20270101_151318_gold_monthly`
WHERE symbol = 'AAPL' AND bar_interval = '1d' AND bar_month = DATE '2026-12-01';
```

Silver rows returned, next to the same dates in this batch's Bronze snapshot:

| Date | Silver volume | Bronze volume |
| --- | --- | --- |
| 2026-12-01 | 38,480,700 | 38,480,700 |
| 2026-12-02 | 30,797,300 | 30,797,300 |
| 2026-12-03 | 33,543,900 | 33,543,900 |
| 2026-12-04 | 34,402,400 | 34,402,400 |
| 2026-12-07 | 30,014,900 | 30,014,900 |
| 2026-12-08 | 38,081,400 | 38,081,400 |
| 2026-12-09 | 31,704,400 | 31,704,400 |
| 2026-12-10 | 40,286,200 | 40,286,200 |
| 2026-12-11 | 41,327,100 | 41,327,100 |
| 2026-12-14 | 46,795,800 | 46,795,800 |
| 2026-12-15 | 39,987,700 | 39,987,700 |
| 2026-12-16 | 55,215,800 | 55,215,800 |
| 2026-12-17 | 62,630,900 | 62,630,900 |
| 2026-12-18 | 146,206,200 | 146,206,200 |
| 2026-12-21 | 39,083,800 | 39,083,800 |
| 2026-12-22 | 32,541,400 | 32,541,400 |
| 2026-12-23 | 24,436,300 | 24,436,300 |
| 2026-12-24 | 12,929,900 | 12,929,900 |
| 2026-12-28 | 22,996,200 | 22,996,200 |
| 2026-12-29 | 20,693,500 | 20,693,500 |
| 2026-12-30 | 27,779,700 | 27,779,700 |

| Source | Sessions | Total volume |
| --- | --- | --- |
| Silver rows above, added up | 21 | 849,935,500 |
| Gold row | 21 | 849,935,500 |

All 144 ticker-months match.

## Crossover events explained

Each event in the stored table, with the previous session's averages. The last two columns should agree: SMA 50 moves by (close added - close dropped) / 50.

| Ticker | Date | Bar no. | Signal | Previous SMA 50 | Previous SMA 200 | SMA 50 | SMA 200 | Close added | Close dropped from the 50-bar window | (added - dropped) / 50 | SMA 50 change |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| AAPL | 2024-03-13 | 300 | death_cross | 184.1992 | 183.8796 | 183.7712 | 183.8703 | 171.13 | 192.53 (2023-12-29) | -0.4280 | -0.4280 |
| AAPL | 2024-06-13 | 364 | golden_cross | 181.5936 | 182.1121 | 182.4854 | 182.2824 | 214.24 | 169.65 (2024-04-03) | +0.8918 | +0.8918 |
| AAPL | 2025-04-07 | 567 | death_cross | 229.0204 | 229.0060 | 228.1940 | 228.8419 | 181.46 | 222.78 (2025-01-24) | -0.8264 | -0.8264 |
| AAPL | 2025-09-15 | 677 | golden_cross | 221.1258 | 221.5177 | 221.5888 | 221.5518 | 236.70 | 213.55 (2025-07-03) | +0.4630 | +0.4630 |
| MSFT | 2024-11-01 | 462 | death_cross | 420.7910 | 420.7458 | 420.6874 | 420.8283 | 410.37 | 415.55 (2024-08-22) | -0.1036 | -0.1036 |
| MSFT | 2024-11-13 | 470 | golden_cross | 421.3812 | 421.3980 | 421.7072 | 421.4811 | 425.20 | 408.90 (2024-09-04) | +0.3260 | +0.3260 |
| MSFT | 2024-11-25 | 478 | death_cross | 421.9104 | 421.8257 | 421.6594 | 421.8169 | 418.79 | 431.34 (2024-09-16) | -0.2510 | -0.2510 |
| MSFT | 2024-12-13 | 491 | golden_cross | 423.3788 | 423.6006 | 423.9934 | 423.7687 | 447.27 | 416.54 (2024-10-03) | +0.6146 | +0.6146 |
| MSFT | 2025-02-25 | 538 | death_cross | 426.6078 | 426.2721 | 425.6992 | 426.2149 | 397.90 | 443.33 (2024-12-10) | -0.9086 | -0.9086 |
| MSFT | 2025-06-10 | 611 | golden_cross | 418.1512 | 418.4289 | 419.9936 | 418.6628 | 470.92 | 378.80 (2025-03-28) | +1.8424 | +1.8424 |
| MSFT | 2026-01-21 | 765 | death_cross | 483.7818 | 482.6206 | 482.7220 | 482.9756 | 444.11 | 497.10 (2025-11-06) | -1.0598 | -1.0598 |
| MSFT | 2026-08-31 | 918 | golden_cross | 430.6526 | 431.1756 | 433.2104 | 431.1687 | 507.29 | 379.40 (2026-06-18) | +2.5578 | +2.5578 |
| NVDA | 2025-03-20 | 555 | death_cross | 128.0046 | 127.7051 | 127.3866 | 127.7496 | 118.53 | 149.43 (2025-01-06) | -0.6180 | -0.6180 |
| NVDA | 2025-06-27 | 623 | golden_cross | 128.6502 | 128.9471 | 129.5612 | 129.2035 | 157.75 | 112.20 (2025-04-15) | +0.9110 | +0.9110 |
| NVDA | 2026-11-27 | 980 | death_cross | 203.6544 | 202.8741 | 202.2774 | 202.6763 | 150.49 | 219.34 (2026-09-17) | -1.3770 | -1.3770 |

A plain-Python calculation from Silver closes matches every stored date, signal, and SMA exactly.

## Replay

Silver and Gold were rerun from the saved Bronze batch without calling Yahoo.

| Table | Rows before | Rows after | Contents identical |
| --- | --- | --- | --- |
| silver | 3006 | 3006 | yes |
| quarantine | 0 | 0 | yes |
| gold_monthly | 144 | 144 | yes |
| gold_crossovers | 15 | 15 | yes |

Duplicate bar keys in Silver after replay: **0**

## Stored crossover rows before replay

Every column of `hw1_20270101_151318_gold_crossovers`, read from the table at full precision.

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 1d | 2024-03-13 | 183.77119934082032 | 183.87025024414064 | death_cross |
| yahoo | AAPL | 1d | 2024-06-13 | 182.48539978027344 | 182.2823999786377 | golden_cross |
| yahoo | AAPL | 1d | 2025-04-07 | 228.19400024414062 | 228.84185005187987 | death_cross |
| yahoo | AAPL | 1d | 2025-09-15 | 221.58879974365234 | 221.55184997558592 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-01 | 420.68740112304687 | 420.82829971313475 | death_cross |
| yahoo | MSFT | 1d | 2024-11-13 | 421.7072009277344 | 421.48109970092776 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-25 | 421.65940063476563 | 421.81690017700197 | death_cross |
| yahoo | MSFT | 1d | 2024-12-13 | 423.9934002685547 | 423.7687498474121 | golden_cross |
| yahoo | MSFT | 1d | 2025-02-25 | 425.69919921875 | 426.2148997497559 | death_cross |
| yahoo | MSFT | 1d | 2025-06-10 | 419.99360107421876 | 418.6627500915527 | golden_cross |
| yahoo | MSFT | 1d | 2026-01-21 | 482.7220001220703 | 482.97559982299805 | death_cross |
| yahoo | MSFT | 1d | 2026-08-31 | 433.2103985595703 | 431.1686993408203 | golden_cross |
| yahoo | NVDA | 1d | 2025-03-20 | 127.38660003662109 | 127.74961471557617 | death_cross |
| yahoo | NVDA | 1d | 2025-06-27 | 129.56120040893555 | 129.20354984283446 | golden_cross |
| yahoo | NVDA | 1d | 2026-11-27 | 202.27740173339845 | 202.67630027770997 | death_cross |

## Stored crossover rows after replay

Every column of `hw1_20270101_151318_gold_crossovers`, read from the table at full precision.

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 1d | 2024-03-13 | 183.77119934082032 | 183.87025024414064 | death_cross |
| yahoo | AAPL | 1d | 2024-06-13 | 182.48539978027344 | 182.2823999786377 | golden_cross |
| yahoo | AAPL | 1d | 2025-04-07 | 228.19400024414062 | 228.84185005187987 | death_cross |
| yahoo | AAPL | 1d | 2025-09-15 | 221.58879974365234 | 221.55184997558592 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-01 | 420.68740112304687 | 420.82829971313475 | death_cross |
| yahoo | MSFT | 1d | 2024-11-13 | 421.7072009277344 | 421.48109970092776 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-25 | 421.65940063476563 | 421.81690017700197 | death_cross |
| yahoo | MSFT | 1d | 2024-12-13 | 423.9934002685547 | 423.7687498474121 | golden_cross |
| yahoo | MSFT | 1d | 2025-02-25 | 425.69919921875 | 426.2148997497559 | death_cross |
| yahoo | MSFT | 1d | 2025-06-10 | 419.99360107421876 | 418.6627500915527 | golden_cross |
| yahoo | MSFT | 1d | 2026-01-21 | 482.7220001220703 | 482.97559982299805 | death_cross |
| yahoo | MSFT | 1d | 2026-08-31 | 433.2103985595703 | 431.1686993408203 | golden_cross |
| yahoo | NVDA | 1d | 2025-03-20 | 127.38660003662109 | 127.74961471557617 | death_cross |
| yahoo | NVDA | 1d | 2025-06-27 | 129.56120040893555 | 129.20354984283446 | golden_cross |
| yahoo | NVDA | 1d | 2026-11-27 | 202.27740173339845 | 202.67630027770997 | death_cross |

## Delta table history

Writes recorded by Delta for this run's tables, including the replay.

| Table | Version | Timestamp | Operation | Inserted | Updated | Output rows |
| --- | --- | --- | --- | --- | --- | --- |
| bronze | 0 | 2027-01-01 09:14:07.365000 | CREATE TABLE |  |  |  |
| bronze | 1 | 2027-01-01 09:14:37.921000 | MERGE | 3 | 0 | 3 |
| silver | 0 | 2027-01-01 09:15:13.555000 | CREATE TABLE |  |  |  |
| silver | 1 | 2027-01-01 09:15:17.156000 | ADD CONSTRAINT |  |  |  |
| silver | 2 | 2027-01-01 09:15:26.166000 | MERGE | 3006 | 0 | 3006 |
| silver | 3 | 2027-01-01 09:16:30.438000 | MERGE | 0 | 3006 | 3006 |
| quarantine | 0 | 2027-01-01 09:15:05.361000 | CREATE TABLE |  |  |  |
| gold_monthly | 0 | 2027-01-01 09:15:36.266000 | CREATE OR REPLACE TABLE AS SELECT |  |  | 144 |
| gold_monthly | 1 | 2027-01-01 09:16:40.038000 | CREATE OR REPLACE TABLE AS SELECT |  |  | 144 |
| gold_crossovers | 0 | 2027-01-01 09:15:48.582000 | CREATE OR REPLACE TABLE AS SELECT |  |  | 15 |
| gold_crossovers | 1 | 2027-01-01 09:16:50.474000 | CREATE OR REPLACE TABLE AS SELECT |  |  | 15 |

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
| Mixed 1d and 1h bars: only the daily series signals, and the rollup keeps both intervals | `([('1d', 201, 'death_cross')], ['1d', '1h'])` | `([('1d', 201, 'death_cross')], ['1d', '1h'])` |
| Warm-up: price jump at bar 150, only 200 bars | `[]` | `[]` |
| Already above when the first sma_200 appears | `[]` | `[]` |
| Equal averages throughout (flat 100.1) | `[]` | `[]` |
| Near-equal: sma_50 one double step above sma_200 | `[(201, 'golden_cross', True)]` | `[(201, 'golden_cross', True)]` |
| Near-equal: sma_50 one double step below sma_200 | `[(201, 'death_cross', True)]` | `[(201, 'death_cross', True)]` |
| Near-equal: gap too small for a double, so the published averages are equal | `[]` | `[]` |
| Above, then exactly equal at bar 251 (both 100.06, no signal), then above | `[(201, 'golden_cross', True), (252, 'golden_cross', True)]` | `[(201, 'golden_cross', True), (252, 'golden_cross', True)]` |
| Very small closes (1e-12) | `[(201, 'golden_cross', True)]` | `[(201, 'golden_cross', True)]` |
| Very large closes (1e300) | `[(201, 'death_cross', True)]` | `[(201, 'death_cross', True)]` |
