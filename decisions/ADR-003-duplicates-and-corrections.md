# ADR-003: Deterministic export-recency deduplication and tagged Iceberg MERGE for Finance corrections

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Data Engineering Lead

## Context

Raw exports contain `429,495` re-sent clickstream rows (`2026-02-10`–`12` re-sent on `2026-02-16`), `583` out-of-range events (`2024-09`, `2026-10`), `220,811` duplicate order lines from `2025-11` re-exported on `2026-01-05` (where `31,012` lines updated from `pending` to `delivered`/`returned`/`cancelled`), `1,369,211` `+1h` clock-shifted app order lines, and `finance_corrections.csv` (`1,891` rows: `2` exact duplicates, `5` unmatched `customer complaint refund` rows totalling `1,236.00 GHS`, and `1,884` matched lines missing `347,582.51 GHS` in discounts). Every raw row must reconcile (`raw = curated + rejected`), monthly reruns must match full rebuilds, and Finance needs immutable before/after audit proof.

## Decision

Deduplicate `order_lines` by `(order_id, line_no)` keeping `exported_at DESC, _file_path DESC` and `events` by `event_id` keeping `_file_path DESC`, routing rejected/duplicate rows to `lake.kk.rejects` so `raw = curated + rejected` always balances; apply Finance corrections by deduplicating on `(order_id, line_no)` (`raised_on DESC, correct_discount_ghs DESC`), staging valid deduplicated rows into `_corr_stage`, merging via Iceberg `MERGE INTO` bracketed by `365-day` `pre_corrections` and `post_corrections` tags, and skipping/logging the `5` unmatched rows.

## Alternatives considered

### Alternative A: Deduplicate orders by `order_ts DESC` or `dropDuplicates()` without recency ordering

- **How it would work:** Keep an arbitrary duplicate or order by `order_ts`.
- **Why it is attractive:** Simpler and ignores export metadata.
- **Why rejected:** Both exports of `2025-11` orders carry the exact same `order_ts`, so ordering by `order_ts` randomly keeps stale `pending` rows on `31,012` lines instead of the `2026-01-05` export statuses.

### Alternative B: Full-table rewrite for corrections or merging directly from a DataFrame temp view

- **How it would work:** Rebuild `order_lines` from raw files joined with CSV corrections, or run `MERGE INTO order_lines USING corr_temp_view`.
- **Why it is attractive:** Avoids creating/dropping a staging table.
- **Why rejected:** Full rewrite discards direct point-in-time snapshot comparison and reprocesses all `5.09M` rows; meanwhile merging from a DataFrame temp view referencing `order_lines` hit Spark 4.1 Catalyst bug `SPARK-54873` (`AssertionError: No plan for TableReference`), whereas staging `1,889` rows into `_corr_stage` succeeded cleanly.

### Alternative C: Insert the `5` unmatched correction rows (`1,236.00 GHS`) as synthetic order lines

- **How it would work:** Use `WHEN NOT MATCHED THEN INSERT` to materialize missing order IDs `KK-91950602`..`KK-97820888`.
- **Why it is attractive:** Applies every row of `finance_corrections.csv` into `order_lines`.
- **Why rejected:** Breaks raw-to-curated order reconciliation (`5,310,290 = 5,089,479 + 220,811`) and fabricates missing `product_id`, `customer_id`, and `order_ts` fields; logging them separately preserves audit honesty.

## Consequences

- **What this buys:** Verified zero-delta reconciliation (`events`: `107,923,388 = 107,493,310 + 430,078`; `order_lines`: `5,310,290 = 5,089,479 + 220,811`), permanent audit tags surviving `expire_snapshots` (`pre_corrections` `113,329,123.69` vs `post_corrections` `113,676,706.20` discounts), and single-month `month YYYY-MM` reruns sharing `build_source()` with folder pruning.
- **What this costs:** `month YYYY-MM` reads directly from raw exports and overwrites `[YYYY-MM-01, next_month-01)`, which **reverts Finance corrections inside that month**; and running `corrections` twice back-to-back without rebuilding would overwrite `pre_corrections` unless guarded.
- **What it costs the client if I am wrong:** If an operator runs `month YYYY-MM` without following it with `corrections` (and `promo`), that month silently loses its `1,884`-line discount adjustments (`+347,582.51 GHS` total impact); conversely, running `corrections` twice in a row erases the clean `pre_corrections` baseline. Both rules are now documented in `runbooks/recovery.md` §3 and enforced in `pipeline.py` (warning/preserving `pre_corrections` if no rebuild intervened).
- **What would make me revisit this:** Cross-month late exports spanning `> 1` month (requiring wider `prune_era_groups` lookback) or recurring correction batches requiring incremental/idempotent tracking rather than full-CSV merge.

## What this survives

- Duplicate re-exports, mid-lab `corrections` partial failures (where tags landed before trailing reporting), and snapshot expiry (`maintain`).
