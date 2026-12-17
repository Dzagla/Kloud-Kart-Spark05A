# ADR-005: Evolve `order_lines` schema and daily partitioning metadata-only without historical rewrite

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Data Engineering Lead

## Context

After baseline `build` (`5,089,479` rows in `lake.kk.order_lines` partitioned by `months(order_ts)`, field name `order_ts_month`), mid-lab requirements add `correction_reason string` and switch `order_lines` partitioning to `day(order_ts)` to align with Adwoa's daily 90-day queries and Module 5B daily streaming ingestion—without rebuilding two years of history.

## Decision

Apply both `ADD COLUMNS (correction_reason string ...)` and `REPLACE PARTITION FIELD order_ts_month WITH day(order_ts)` as **metadata-only Iceberg DDL operations (`0` data files rewritten)**, keep historical `month(order_ts)` partitions untouched (`spec_id=0`), write new/reprocessed months (`2026-09`+) under `day(order_ts)` (`spec_id=1`), and restrict periodic `rewrite_data_files` compaction in `maintain()` to the hot 90 days (`order_ts >= 2026-07-03`).

## Alternatives considered

### Alternative A: Rewrite all two years (`24` months) into `day(order_ts)`

- **How it would work:** Run a full CTAS or unscoped `rewrite_data_files` across all `5.09M` historical rows into daily partitions.
- **Why it is attractive:** Uniform single partition spec across the entire table.
- **Why rejected:** Full-history `day` partitioning explodes `order_lines` from `24` monthly files (`69.7 MB`) into `728` tiny daily files (`~104 KB`/file), increasing metadata/footer scan overhead and doubling write time; furthermore, unscoped `maintain()` on evolved `order_lines` actually fractured `22` historical monthly files into `667` small daily files (`83 -> 728`, `+6.18 MB`), confirming why full-history rewrite hurts more than it helps.

### Alternative B: Rewrite the hot 90 days immediately inside `evolve`

- **How it would work:** Combine `ALTER TABLE` DDL with an immediate `rewrite_data_files(where => "order_ts >= '2026-07-03'")`.
- **Why it is attractive:** Uniform daily partitions across the full 90-day window immediately after evolution.
- **Why rejected:** Adds unnecessary write latency to `evolve` when `2026-07` and `2026-08` monthly files already scan quickly; placing the `order_ts >= TIMESTAMP '2026-07-03 00:00:00'` compaction scope inside `maintain()` handles ongoing convergence cleanly.

## Consequences

- **What this buys:** Instant metadata-only `evolve` (`14.1 s` total wrapper / `0.4 s` inner DDL, `0` files rewritten), mixed-spec coexistence (`54` total files kept intact across clean-rebuild `maintain()`), automatic `NULL` backfill for `correction_reason` on older partitions, and seamless daily partitioning for `2026-09`+ and Module 5B.
- **What this costs:** `order_lines` holds two partition specs (`spec_id=0` month and `spec_id=1` day), and `evolve` alters metadata without creating a new Iceberg data snapshot—meaning the pre-`evolve` snapshot schema lacks `correction_reason` when querying `VERSION AS OF 'pre_corrections'` unless `correction_reason` is excluded from pre-merge snapshot selects.
- **What it costs the client if I am wrong:** An operator running unscoped `CALL lake.system.rewrite_data_files('kk.order_lines')` forces Iceberg to rewrite all cold `2024–2026` months into ~667 small daily files, wasting storage and metadata scan time until rolled back.
- **What would make me revisit this:** Two-year volume growing `10×` so individual monthly files exceed `~500 MB`, making daily partitions beneficial across cold history too.

## What this survives

- Mixed-spec SQL queries spanning `2026-08` (`month`) and `2026-09` (`day`), historical `month YYYY-MM` reprocessing, Finance `MERGE INTO` corrections + `pre_corrections` / `post_corrections` time travel, and scoped `maintain()`.
