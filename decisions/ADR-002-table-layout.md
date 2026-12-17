# ADR-002: Monthly Iceberg ZSTD layout for history with evolved daily order partitions and 256 KiB raw split packing

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Data Engineering Lead

## Context

Kloud Kart's raw exports (`9,257` files, `2.1 GB`) mix `30` large legacy clickstream files (`31.9 MB` median) with `9,199` tiny platform files (`33.7 KB` median), producing `77.8×` task skew (`325 ms` median vs. `25,286 ms` max) when read directly. Curated tables must fit `4 CPUs / 6 GB` (`0` swap), support Adwoa's last-90-days-by-day-and-category queries, and match Module 5B daily streaming ingestion.

*(Evidence note: After clean rebuild, scratch layout re-measurements and Parquet vs. total partition scan metrics are re-verified into `work/results/` so every table size and scan figure traces directly to an archived file rather than earlier console output alone.)*

## Decision

Partition curated `events` (`107.49M` rows) by `months(event_ts)` with `zstd` compression and a `128 MB` target file size; start `order_lines` (`5.09M` rows) at `months(order_ts)` with `zstd` and evolve `order_lines` to `day(order_ts)` going forward (ADR-005) while packing raw ingestion reads with `spark.sql.files.openCostInBytes = 262144` (`256 KiB`).

## Alternatives considered

### Alternative A: Unpartitioned tables (`none` / `zstd` / `128 MB`)

- **How it would work:** Store all `5.09M` order lines (`14` files, `71.72 MB`) and `107.49M` events without date partitioning.
- **Why it is attractive:** Minimal file count and simple sequential writes (`10.77 s`).
- **Why rejected:** Cannot prune historical months on Adwoa's 90-day query (forces scanning all **`71,718,519 B` across `14` files** in `3.83 s` vs **`10,426,773 B` across `3` files** in `1.86 s` with monthly partitioning—an **`85.5%`** scan reduction), and prevents partition-scoped daily streaming writes in Module 5B.

### Alternative B: Full-history `day` partitioning (`day` / `zstd` / `64 MB`, with or without local sort)

- **How it would work:** Partition all two years (`730` days) of `events` and `order_lines` by day from initial build.
- **Why it is attractive:** Matches daily reporting granularity across all 24 months (`1.50 s` sorted query).
- **Why rejected:** Fractures two years of data into `728–730` tiny files (`~104 KB`/file on `order_lines`, creating **`90` pruned files (`11.34 MB`)** for 90 days vs `3` files (`10.43 MB`) under monthly partitioning—**`30×` more files** and `+8.8%` compressed size from repeated Parquet footers/dictionaries), while slowing writes (`18.48 s` vs `11.35 s`).

### Alternative C: `snappy` or `uncompressed` Parquet codecs

- **How it would work:** Use default `snappy` or disable compression to minimize write CPU.
- **Why it is attractive:** Slightly faster write serialization on `order_lines` (`9.78 s` `snappy` / `9.80 s` `uncompressed` vs `11.35 s` `zstd`) and faster decode (`1.69 s`).
- **Why rejected:** `snappy` consumes `+40%` more storage on `order_lines` (`100.79 MB` vs `72.03 MB`; 90-day pruned files `15.16 MB` vs `10.43 MB`), and `uncompressed` expands `order_lines` `2.26×` (`162.73 MB`; 90-day pruned files `26.29 MB`) with slower reads (`3.28 s`).

## Consequences

- **What this buys:** Clean-rebuilt `lake.kk` stays compact (`events`: `26` files, `1.97 GB`, pruning 90-day scans to `3` files / **`301.59 MB`** in `4.79 s`; `order_lines`: `54` files, `72.0 MB`), cutting raw scan tasks (`297.0 s / 304 tasks -> 248.4 s` / `259.1 s` with `35` tasks) and enabling 90-day partition pruning plus Module 5B daily streaming upserts on `day(order_ts)`.
- **What this costs:** `events` monthly files do not prune to a single day inside the current month, and `order_lines` holds mixed partition specs requiring scoped hot-90-day compaction in `maintain()`.
- **What it costs the client if I am wrong:** Running unscoped `rewrite_data_files` on evolved `order_lines` fractures historical months (`83 -> 728` files observed in initial Stage I), inflating disk and metadata overhead; likewise, uncompacted daily/hourly streaming in `events` will degrade scan speed until scheduled `maintain()` compacts small files.
- **What would make me revisit this:** Clickstream volume growing `5×–10×` (where one month exceeds `~500 MB–1 GB`, warranting `day(event_ts)`) or queries shifting predominantly to single-day clickstream lookups.

## What this survives

- Current `1.0x` storage footprint (`~2.06 GB` total curated Iceberg files across `events`, `order_lines`, `rejects`), Adwoa's 90-day reporting queries, and Module 5B daily streaming writes.
