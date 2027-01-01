# Spec: medallion-architecture-lakeflow-homework (Yahoo Finance daily bars)
From: intent.md (EcZachly medallion-architecture-lakeflow-homework). Status: concerns 1–6 resolved 2026-12-31; ready for engineering handoff.
Skills applied: databricks-lakeflow, data-quality-review, delta-governance, quant-signal-validation.
Sources: [homework README](https://github.com/EcZachly/medallion-architecture-lakeflow-homework) (the rubric) and [medallion-architecture-lab](https://github.com/EcZachly/medallion-architecture-lab) ("the lab", the starting code).

## Definitions
- **Bar key:** `(source, symbol, bar_interval, bar_date)`. Used for conflict detection, the Silver merge, and duplicate checks.
- **Series:** `(source, symbol, bar_interval)`, ordered by `bar_date`. Used for SMAs and crossovers.
- **Accepted bar:** a bar that passes every Silver check and is merged into `<prefix>_silver`. Zero-volume bars are accepted bars.

## Requirements
- R1. A single runnable entry point (Databricks job definition or driver notebook) executes Bronze -> Silver -> Gold in order with the same `catalog`, `schema`, and `prefix`, automatically passing `batch_id` from Bronze to Silver. Downstream stages do not run if an upstream stage fails.
- R2. Bronze fetches Yahoo Finance daily bars for configured `symbols` (default `AAPL,MSFT,NVDA`) over `[start, end)` and writes raw snapshots to `<prefix>_bronze`.
  - `batch_id` is the lab's SHA-256 content hash, so identical downloads get the same ID and the insert-only merge keeps the first copy.
  - Live download is the default. If the workspace cannot reach Yahoo, as on Databricks Free Edition, Bronze can load a saved Yahoo download (`snapshot_file`). The file must match the run's symbols and dates and its recorded content hash, and `evidence.md` must say it was used.
  - If any configured symbol still cannot be downloaded after limited retries, Bronze fails before writing anything or exposing a `batch_id`.
- R3. Silver consumes the `batch_id` from Bronze and validates rows in strict order: lab baseline checks -> `weekend_session` -> `fractional_volume` -> conflict detection among the remaining bars.
  - **Weekend:** an otherwise valid Yahoo `1d` bar for `AAPL`, `MSFT`, or `NVDA` dated Saturday or Sunday is rejected. The rule does not apply to other symbols, because some (such as `BTC-USD`) trade on weekends.
  - **Fractional volume:** a Yahoo `1d` bar whose finite, nonnegative `volume` has a fractional part is rejected, never rounded. Zero and whole-valued doubles such as `1200.0` pass.
  - Rejects go to `<prefix>_quarantine` with exactly one `reject_reason` per row and the `batch_id`. Each run replaces only that batch's quarantine rows.
  - Accepted rows merge into `<prefix>_silver` on the bar key, with no duplicate bar keys after replay.
  - The lab's exact-duplicate collapse, baseline rejection reasons, conflict handling, and Delta constraints are preserved.
- R4. Zero-volume bars are accepted into `<prefix>_silver` (not quarantined). Silver reports a `zero_volume` warning count for the selected batch, calculated after conflict handling and reported even when it is zero.
- R5. Gold reads only the published `<prefix>_silver` table and writes:
  - `<prefix>_gold_monthly`: the lab's monthly rollup, including `observed_sessions` and `total_volume`, per series and month. A zero-volume bar counts as one session with zero volume.
  - `<prefix>_gold_crossovers`, from `1d` bars only: one row per crossover event, with `source`, `symbol`, `bar_interval`, `bar_date`, `sma_50`, `sma_200`, and `signal_type`. The table is published even if it is empty.
    - `sma_50` and `sma_200` are the arithmetic means of `close` over the last 50 and 200 accepted bars in the series, including the current bar and any zero-volume bars. No calendar fills and no partial windows. Closes are averaged exactly as stored, and the mean is rounded once to the nearest double. Signals compare these published values.
    - Each session is compared with the previous observed session in the same series:

      | `signal_type` | Previous session | Current session |
      | :--- | :--- | :--- |
      | `golden_cross` | `sma_50 <= sma_200` | `sma_50 > sma_200` |
      | `death_cross` | `sma_50 >= sma_200` | `sma_50 < sma_200` |

    - Both averages must be available on both sessions, so the 201st accepted bar is the first that can signal. Equality on the current session does not signal, and staying strictly on the same side does not emit another event.
- R6. Replay is idempotent. Rerunning Silver with the saved `batch_id`, then rerunning Gold, without refetching Yahoo leaves all of these unchanged:
  - Silver and batch quarantine row counts and contents, with no duplicate bar keys in Silver;
  - published monthly Gold metrics;
  - crossover rows.

  The guarantee covers a fresh prefix and the batch Silver processed most recently. It does not cover replaying older batches (see concern 2).
- R7. Inline Spark checks cover any case the live run does not. They call the same validation and crossover logic as the pipeline and stay separate from the live tables:
  - weekend bar with fractional volume yields only `weekend_session`;
  - weekday bar with fractional volume yields `fractional_volume`;
  - accepted zero-volume bar counts as 1 session and 0 volume in the monthly rollup;
  - `golden_cross` and `death_cross` each have a reproducible example showing previous and current SMA values;
  - mixed `1d` and `1h` bars signal only on the daily series, while the monthly rollup keeps both intervals;
  - warm-up rows (before the 201st accepted bar) emit no event;
  - consecutive sessions strictly on the same side emit no event;
  - equal, near-equal, very small, and very large closes signal only when the published averages differ.
- R8. Deliverables are `01_bronze.py`, `02_silver.py`, `03_gold.py`, `fetch_yahoo.py` and any other local dependencies, the runnable job/driver with setup and launch instructions, `evidence.md`, and a lake-flow diagram (`lake-flow.md`, `.png`, `.svg`, or `.pdf`). R10 and R11 set out what the last two must show.
- R9. The graded run uses this configuration and records it in `evidence.md`, along with the `batch_id` and any other run parameters:

  | Parameter | Value |
  | :--- | :--- |
  | `symbols` | `AAPL,MSFT,NVDA` |
  | `start` | Set explicitly, at least about 10 months before `end`. The lab's 90-day default is too short. |
  | `end` | Set explicitly; exclusive |
  | `catalog`, `schema` | A writable Unity Catalog schema |
  | `prefix` | Fresh, not used by any earlier run |
  | `inject_bad_bar` | `no` (the lab defaults to `yes`) |
  | `run_storage_lab` | `no` |

  The run must yield at least 201 accepted bars per ticker.
- R10. `evidence.md` shows the results of the graded run, taken from the published tables:
  - the run configuration from R9 and the job/task or notebook output;
  - Bronze wrote snapshots for the batch, and Silver processed that same `batch_id`;
  - accepted bar count per ticker, with sample dates and volumes, from published Silver;
  - quarantine counts by reason for the batch (or a statement that it has no rejects), and the `zero_volume` warning count;
  - for one ticker and month, Gold `observed_sessions` and `total_volume` compared with the count and sum of the matching Silver rows, with the queries, batch ID, and contributing dates and volumes;
  - the stored crossover rows before and after replay, with every column at full precision, or the empty result;
  - a separate, labeled report for a live-fetch run if the main run used a saved download;
  - the before-and-after replay comparison for everything listed in R6;
  - the results of the R7 checks, labeled as inline, with any files needed to rerun them and any screenshots it links to.
- R11. The lake-flow diagram shows:
  - Yahoo Finance, the published Bronze and Silver tables, and the `batch_id` handoff;
  - the three Silver checks in the order they run: weekend, fractional volume, zero volume;
  - rejected bars going to quarantine with their reason and `batch_id`;
  - where the `zero_volume` warning is reported, and how a warned bar still reaches Gold;
  - published Silver feeding the monthly rollup and the daily SMA calculation, each leading to its own Gold table;
  - two traced examples: a rejected weekend bar and an accepted zero-volume bar, labeled as inline if they come from inline checks.

  A Markdown diagram uses Mermaid that renders.

## Design
- Integrate into existing repo under `src/pipelines/finance_bars/` with `01_bronze.py`, `02_silver.py`, `03_gold.py`, `fetch_yahoo.py` (in the same folder as Bronze), and `job_driver.py` (or Databricks Asset Bundle job definition). Bronze's environment declares `yfinance==1.9.0`.
- Tables live in a writable Unity Catalog schema under a fresh prefix, configured via job parameters: `<catalog>.<schema>.<prefix>_bronze`, `_silver`, `_quarantine`, `_gold_monthly`, `_gold_crossovers`.
- Bronze reuses the lab's `fetch_pages`, which skips failed tickers and returns the rest. Bronze compares the returned symbols with the configured ones and retries the whole fetch (default: 3 attempts with backoff) until all are present, otherwise raises before the merge. Retrying the whole fetch keeps the content hash consistent with the saved snapshots.
- Bronze exposes `batch_id` to Silver as a task value (job definition) or as the notebook's exit value (driver notebook).
- Silver collapses exact duplicates, then applies the checks in R3 order. Conflict detection counts only bars that passed the baseline, weekend, and fractional-volume checks. Rejects replace the batch's rows in quarantine; accepted rows merge on the bar key. The zero-volume count is taken from the accepted rows.
- Gold reads the published Silver table and rebuilds both outputs in full. Crossovers use row-based windows over each series, with SMAs left null until their window is full.
- Validation and crossover logic are written as functions that both the notebooks and the inline checks call. If they live in a shared local module, that module is a deliverable.
- A post-run verification task (or notebook cell):
  1. asserts at least 201 accepted bars per configured ticker in published Silver;
  2. captures Silver, batch quarantine, monthly Gold, and crossover contents;
  3. replays Silver with the same `batch_id`, reruns Gold, and asserts that the captured contents are identical;
  4. runs the inline checks in R7;
  5. prints the results R10 requires, ready to copy into `evidence.md`.

## How each constraint in the intent is met
| Constraint | Met by |
| :--- | :--- |
| Single runnable entry point with automatic `batch_id` propagation | R1, Design: Databricks job/driver passes `batch_id` from `01_bronze` to `02_silver` as a task value or notebook exit value; downstream stages do not run after an upstream failure. |
| Strict validation order and one reason per quarantined row | R3, Design: Silver runs baseline -> weekend -> fractional volume -> conflict detection and writes a single `reject_reason` per reject. |
| Zero-volume bars kept in Silver with warning | R4, R5, R7: Zero-volume bars accepted and included in SMAs; warning count reported even when zero; inline check verifies 1 session / 0 volume in rollup. |
| Gold reads only published Silver; no partial SMAs/fills | R5: Gold reads `<prefix>_silver` only; SMAs require full 50/200 windows of accepted bars (min 201 bars for first signal). |
| Idempotent replay | R2, R6, Design: Content-hash `batch_id`; merge on the bar key in Silver; per-batch quarantine replacement; Gold recomputed deterministically from Silver without Yahoo refetch. |
| Fresh UC prefix, full run-config audit | R9: Fresh prefix, explicit date range, lab switches off, and all parameters recorded in `evidence.md`. |

## Open questions from the intent
All are resolved or deferred; none block engineering.
- Additional rules (splits, dividends, holidays, stale prices): none added. See concern 4.
- Scalability to hundreds/thousands of tickers and incremental processing: deferred to a follow-up backlog item. See concern 6.
- Production scheduling/alerting on quarantine or zero-volume spikes: out of scope for homework integration; job can be wired into existing scheduler without changing pipeline logic.
- Late-arriving corrections and which Bronze snapshot replay targets: latest Silver state; replay targets the batch Silver processed most recently. See concern 2.
- Crossover heuristics (volume/split filters): none; mechanical SMA crossover only. See concern 6.
- Minimum test suite/coverage: addressed in R7 for required inline edge cases; property-based testing deferred.

## Areas of concern (resolved)
1. **Zero-volume bars can distort SMA crossovers.** A halted/stale zero-volume quote can skew 50/200 SMAs and emit false signals. *Resolution (Q1):* zero-volume bars stay in the SMAs as standard observed sessions, because the README defines the averages over accepted daily bars. No low-confidence flag is added to the crossover output. The distortion is an accepted limitation. Owner: quant/analytics.
2. **Replay determinism vs. mutable Silver state.** Silver keeps one row per bar key across all batches. Replaying an older batch can restore older values for overlapping keys, and the merge never removes bars that only another batch supplied. *Resolution (Q2):* a single latest Silver state is acceptable. The replay guarantee is limited to a fresh prefix and the batch Silver processed most recently (R6). Snapshot pinning is deferred. Owner: data platform.
3. **Per-batch quarantine replacement vs. audit retention.** Governance often mandates append-only quarantine logs. *Resolution (Q3):* keep the lab's per-batch replacement, which the README requires. Other batches' rejects are untouched, and Bronze keeps the raw snapshots. Owner: data governance.
4. **Holiday sessions vs. zero-volume warnings.** A weekday market holiday with zero volume would be accepted with a warning and would inflate `observed_sessions` and SMA position. *Resolution (Q4):* accepted limitation. The README requires no holiday or missing-session check, so validation stays at the lab baseline plus the three specified live rules. Owner: analytics engineering.
5. **Yahoo throttling and partial fetches.** Databricks Free Edition outbound limits and Yahoo rate limits can interrupt or truncate a fetch. *Resolution (Q5):* Bronze fails before writing if any configured symbol is missing after retries (R2). This deliberately changes the lab, which skips failed tickers and continues. Short history is not a row-level defect, so Silver does not quarantine for it; the verification step asserts the 201-bar minimum after Silver has decided acceptance. Owner: ingestion/platform.
6. **Mechanical crossovers without liquidity filters & non-partitioned batch design.** Crossovers have no minimum-volume or split-adjustment guard, and per-ticker fetch is not partitioned for scale. *Resolution (Q6):* exact mechanical crossover rules, three default tickers, and a parameterized `symbols` list. Liquidity filters, partitioning, and incremental runs are deferred to a follow-up backlog item. Owner: quant/product.
