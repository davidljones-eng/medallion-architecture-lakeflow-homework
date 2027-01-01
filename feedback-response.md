# Response to feedback

# Second review

## 1. Daily bars only for crossovers

The crossover input is now filtered to `bar_interval = '1d'` before the SMA windows (`sma_by_session` in `bar_rules.py`). The monthly rollup is unchanged.

A new inline check mixes `1d` and `1h` bars for one ticker. The daily series falls and the hourly series rises. Only the daily `death_cross` is published, and the rollup keeps both intervals. With the filter removed, the check fails because an hourly `golden_cross` appears.

## 2. AAPL December 2026 reconciliation

Both evidence files now show the Silver and Gold queries with full table names, the batch ID, and each contributing date and volume next to the same batch's Bronze value.

The reported total is correct, and `yahoo_snapshot.json` is from the reported run:

- The snapshot has 21 AAPL bars dated December 2026. Their volumes add up to 849,935,500, the published figure.
- The `batch_id` is a hash of the snapshot contents. Recomputing it from the attached file gives the reported ID, `31fc1e90...0643455aa`. Bronze repeats this check whenever it loads the file, and stops if it does not match.

## Databricks output as plain text

`databricks-run.txt` is a plain-text copy of the exported notebook, with each cell's code, run times, and output. `databricks-yahoo-failure.md` has the text of the DNS errors, and the screenshots are in `screenshots/`.

# First review

## 1. Stored crossover rows before and after replay

Both evidence files now list every column of `gold_crossovers`, read from the table at full precision, before and after replay. A separate table adds the previous session's averages and the closes entering and leaving the 50-bar window.

The AAPL value for 2024-06-13 is correct. In the submitted snapshot, the close dropped from the window is April 3, 2024 at **169.65**. The 169.02 quoted in the feedback is the close for April **24**, 2024.

| Dropped close | (214.24 - dropped) / 50 |
| --- | --- |
| 169.65 (April 3, the bar that leaves the window) | 0.8918, as published |
| 169.02 (April 24, still inside the window) | 0.9044 |

The snapshot and report came from the same run. To check, search for `2024-04-03` and `2024-04-24` in the AAPL payload of `yahoo_snapshot.json`.

## 2. Live-fetch run

`evidence-live.md` is a run with `snapshot_file` blank. Bronze downloaded from Yahoo during that run. `evidence-live-output.txt` has the Bronze write and the Silver result with the same batch ID. It ran on local Spark and Delta Lake, because Databricks Free Edition blocks Yahoo. The saved-download run on Databricks stays separate, in `evidence.md`. The notebook exported from that run, with its output, is `databricks-run.html`.

## 3. Averages no longer alter closes

This was a valid problem. The earlier version converted closes to 10 decimal places before averaging, which changed them by up to 0.00000000005. No signals were affected.

Closes are now averaged exactly as stored in Silver, and the mean is rounded once to the nearest double. New inline checks cover averages one double step apart in each direction, a gap too small for a double, a return to exact equality, and closes of 1e-12 and 1e300.
