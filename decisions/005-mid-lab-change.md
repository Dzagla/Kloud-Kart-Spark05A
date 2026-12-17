# ADR-005: Evolve `order_lines` schema and daily partitioning metadata-only without historical rewrite

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Data Engineering Lead

## Context

After baseline `build` (`5,089,479` rows in `lake.kk.order_lines` partitioned by `months(order_ts)`, named `order_ts_month`), a mid-lab change requires adding `correction_reason string` and switching `order_lines` partitioning to `day(order_ts)` to align with Module 5B daily streaming writes and Adwoa's daily reporting—without violating SLA targets or corrupting existing snapshots/reconciliation.

## Decision

Apply both `ADD COLUMNS (correction_reason string ...)` and `REPLACE PARTITION FIELD order_ts_month WITH day(order_ts)` as **metadata-only Iceberg DDL operations (`0.4 s`, `0` data files rewritten)**, leave the `23` historical `spec_id=0` monthly files (`2024-10`–`2026-08`) untouched, use `day(order_ts)` (`spec_id=1`) for all new/reprocessed months (`2026-09`+), and scope periodic `rewrite_data_files` compaction in `maintain()` strictly to the hot 90 days (`order_ts >= 2026-07-03`).

## Alternatives considered

### Alternative A: Full historical CTAS / `rewrite_data_files` across all 24 months into `day(order_ts)`

- **How it would work:** Rewrite all `5,089,479` historical rows into `day(order_ts)` partitions immediately (or allow unscoped `rewrite_data_files` during maintenance).
- **Why it is attractive:** Uniform single partition spec (`spec_id=1`) across the entire table.
- **Why rejected:** Proven counterproductive by two direct measurements: in `kk_layout`, full `day` partitioning produced `728` files (`75.8 MB`, `22.86 s` write, `860,151 B` scanned on 90d query—`5.5×` worse bytes scanned than monthly `155,415 B`); and when we ran unscoped `maintain()` on evolved `order_lines`, Iceberg fractured `22` compact historical monthly files (`~2.8 MB` each) into **`667` tiny daily files (`83 -> 728` total files, `+6.18 MB` metadata/footer bloat)**.

### Alternative B: Proactively rewrite only the hot 90 days (`2026-07`–`2026-08`) during `evolve`

- **How it would work:** Run `evolve` plus an immediate `rewrite_data_files(where => "order_ts >= '2026-07-03'")` before any new monthly runs.
- **Why it is attractive:** Gives `day` granularity across the full 90-day lookback immediately.
- **Why rejected:** Unnecessary operational work during schema evolution: `2026-07` and `2026-08` already scan only `155,415 B` total in `2.71 s` under `month` layout. Deferring `where => "order_ts >= '2026-07-03'"` to scheduled `maintain()` keeps `evolve` instantaneous (`0.4 s`) while converging recent hot partitions on daily granularity cleanly over time.

## Consequences

- **What this buys:** Zero-downtime evolution (`0.4 s`, `0` files rewritten, `5,089,479` row parity and cross-boundary `2026-08`–`2026-09` query totals verified identical), mixed-spec coexistence (`spec_id=0`: `23` files / `65.9 MB`; `spec_id=1` for `2026-09`: `30` files / `3.84 MB` written in `109.0 s`), and `write_scoped` automatically backfills missing `correction_reason` as `NULL` on older `month YYYY-MM` reruns.
- **What this costs:** `order_lines` holds two active partition specs (`month` for cold history, `day` for `2026-09`+), so `maintain()` **must** carry the `where => "order_ts >= TIMESTAMP '2026-07-03 00:00:00'"` guard—otherwise default compaction re-splits historical monthly files.
- **What it costs the client if I am wrong:** If an engineer runs an unscoped `CALL lake.system.rewrite_data_files('kk.order_lines')` manually without reading the runbook, Iceberg converts historical months into ~667 small daily files, wasting storage and metadata scan time (reversible only by rewriting back or rolling back snapshot).
- **What would make me revisit this:** Historical `2024–2026` volume growing `10×` so individual monthly files exceed `512 MB`, or Adwoa's queries shifting to single-day historical point lookups across `2024–2025` where monthly scans exceed latency SLAs.

## What this survives

- Reprocessing historical months (`2025-11` `78.7 s`, `2026-02` `81.6 s`) alongside evolved daily months (`2026-09` `109.0 s`), cross-spec SQL aggregations, and `MERGE INTO` corrections spanning both specs (`pre_corrections` / `post_corrections` tags intact).
