# Lake flow

```mermaid
flowchart TD
    Y["Yahoo Finance<br/>AAPL, MSFT, NVDA daily bars"] --> B[("Bronze<br/>prefix_bronze<br/>raw snapshots")]
    B -- "batch_id, passed by job_driver" --> P["Parse, collapse exact duplicates,<br/>lab baseline checks"]
    P --> W{"Check 1: Weekend<br/>session?"}
    W -- no --> F{"Check 2: Fractional<br/>volume?"}
    F -- no --> C{"Conflicting<br/>bar key?"}
    C -- no --> Z{"Check 3: Zero<br/>volume?"}
    Z -- no --> S[("Silver<br/>prefix_silver<br/>accepted bars")]
    Z -- "yes: keep the bar" --> S
    Z -. "yes: count it" .-> N["zero_volume warning count<br/>Silver output and evidence.md"]

    P -- "baseline reason" --> Q[("Quarantine<br/>prefix_quarantine<br/>reject_reason + batch_id")]
    W -- "weekend_session" --> Q
    F -- "fractional_volume" --> Q
    C -- "conflicting_bar_key" --> Q

    S --> M["Monthly rollup"] --> GM[("Gold<br/>prefix_gold_monthly")]
    S --> A["Daily SMA 50 and SMA 200<br/>over accepted bars"] --> GC[("Gold<br/>prefix_gold_crossovers")]
```

Quarantine feeds neither Gold table. In the submitted run, the Yahoo download was made outside Databricks and Bronze loaded it from `yahoo_snapshot.json`, because Free Edition blocks Yahoo.

## Two bars traced through the flow

Both are constructed rows from the inline checks in `inline_checks.py`, not live data.

**Rejected weekend bar (inline):** AAPL, Saturday 2025-02-01, volume 10.5

```mermaid
flowchart LR
    a["Baseline: pass"] --> b["Check 1, weekend: reject"] --> c[("Quarantine<br/>weekend_session + batch_id")]
```

It also has fractional volume, but the weekend check runs first, so it gets only `weekend_session`.

**Accepted zero-volume bar (inline):** AAPL, Tuesday 2025-02-04, volume 0

```mermaid
flowchart LR
    a["Baseline: pass"] --> b["Check 1, weekend: pass"] --> c["Check 2, fractional: pass"] --> d["Conflict: none"] --> e["Check 3, zero volume:<br/>warning count +1"] --> f[("Silver")] --> g["Monthly rollup:<br/>1 session, 0 volume"]
    f --> h["SMAs: counts as<br/>one accepted bar"]
```
