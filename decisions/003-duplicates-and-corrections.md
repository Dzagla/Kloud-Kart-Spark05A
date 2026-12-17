# ADR-003: Deterministic export-recency deduplication and tagged Iceberg MERGE for Finance corrections

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Data Engineering Lead

## Context

Raw exports contain `429,495` re-sent clickstream rows (`2026-02-10`–`12` re-sent on `2026-02-16`), `583` out-of-range events (`2024-09`, `2026-10`), `220,811` duplicate order lines from `2025-11` re-exported on `2026-01-05` (where `31,012` lines transitioned from `pending` to `delivered`/`returned`/`cancelled`), `1,369,211` `+1h` clock-shifted app order lines, and `finance_corrections.csv` (`1,891` rows containing `2` exact duplicates and `5` unmatched `customer complaint refund` rows totalling `1,236.00 GHS`, plus `1,884` valid lines = `347,582.51 GHS` missing discount). Every raw row must reconcile (`raw = curated + rejected`), single-month reruns must equal full rebuilds, and Finance needs immutable before/after proof.

## Decision

Deduplicate `order_lines` by `(order_id, line_no)` keeping `exported_at DESC, _file_path DESC` and `events` by `event_id` keeping `_file_path DESC`, routing losers (`duplicate`) and out-of-range/invalid rows to `lake.kk.rejects` so `raw = curated + rejected` always balances; apply Finance corrections by deduplicating on `(order_id, line_no)` (`raised_on DESC, correct_discount_ghs DESC`), staging into a short-lived Iceberg table (`_corr_stage`), executing Iceberg `MERGE INTO` bracketed by `365-day` `pre_corrections` and `post_corrections` tags, and skipping/logging the `5` unmatched rows.

## Alternatives considered

### Alternative A: Deduplicate orders by `order_ts DESC` or `dropDuplicates()` without recency ordering

- **How it would work:** Keep the first/arbitrary row per `(order_id, line_no)` or order by the business timestamp `order_ts`.
- **Why it is attractive:** Simpler and avoids tracking `exported_at`.
- **Why rejected:** Both exported copies of `2025-11` orders share the exact same `order_ts`, so `dropDuplicates` or `order_ts DESC` randomly retains stale `pending` statuses on up to `31,012` order lines instead of the authoritative `2026-01-05` re-export.

### Alternative B: Full-table rewrite for corrections or merging directly from a DataFrame temp view

- **How it would work:** Re-read raw orders plus corrections and overwrite `order_lines`, or run `MERGE INTO order_lines USING corr_temp_view`.
- **Why it is attractive:** Avoids creating/dropping a staging table.
- **Why rejected:** Full rewrite reprocesses all `5.09M` rows and loses direct delta lineage between `pre_corrections` and `post_corrections`; meanwhile merging from a DataFrame view that referenced `targets` triggered Spark 4.1 Catalyst bug `SPARK-54873` (`AssertionError: No plan for TableReference lake.kk.order_lines`), whereas staging `c_dedup` (`1,889` rows) into `_corr_stage` succeeded cleanly in `33.9 s`.

### Alternative C: Insert the `5` unmatched correction rows (`1,236.00 GHS`) as synthetic order lines

- **How it would work:** Use `WHEN NOT MATCHED THEN INSERT` inside `MERGE INTO` to create negative-discount rows for `KK-91950602`..`KK-97820888`.
- **Why it is attractive:** Makes `1,889` CSV lines match `1,889` order rows.
- **Why rejected:** Corrupts reconciliation (`orders raw = curated + rejected` would break by `+5` unbacked rows) and invents missing `product_id`, `customer_id`, and `order_ts` values; instead we count/log them explicitly in `data_findings.md` and `memo.md` for Finance follow-up.

## Consequences

- **What this buys:** Exact reconciliation verified (`events`: `107,923,388 = 107,493,310 + 430,078`; `order_lines`: `5,310,290 = 5,089,479 + 220,811`), `0` cross-table mystery deltas, permanent audit tags surviving `expire_snapshots` (`5,089,479` rows, discounts `113,329,123.69 -> 113,676,706.20`, `+347,582.51 GHS`), and `month YYYY-MM` using the identical `build_source()` + `overwrite(cond)` code path with `prune_era_groups()` bounds (`<= 10d` platform / `<= 1m` legacy / `export_date >= month_start`).
- **What this costs:** Keeping two-pass counts (`raw.count()` + `curated` + `rejects`) adds ~10–15% scan overhead in `build_source()` (`818.3 s` total, still well under `< 20 min`), and `month YYYY-MM` assumes cross-month re-exports remain bounded by the measured `1-month` / `export_date` lag rules (if future re-exports revise `order_ts` from 6+ months earlier, `prune_era_groups()` must widen its window).
- **What it costs the client if I am wrong:** If a correction row ever arrived for an order modified simultaneously by a monthly rebuild, or if Finance updates `finance_corrections.csv` and `build` reruns afterward without re-running `corrections`, those `1,884` corrections revert until `pipeline.py corrections` runs again (mitigated in the runbook by always chaining `build -> evolve -> corrections -> promo`).
- **What would make me revisit this:** Late-arriving exports spanning `> 3` months (requiring expanded `prune_era_groups` lookback) or high-frequency daily corrections warranting `merge-on-read` deletion vectors instead of `copy-on-write`.

## What this survives

- Duplicate re-exports within and across export dates, mid-month corrections audits across `expire_snapshots`, and future single-month reprocessing (`month 2025-11` `78.7 s`, `2026-02` `81.6 s`, `2026-09` `109.0 s`).
