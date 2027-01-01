# Response to feedback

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
