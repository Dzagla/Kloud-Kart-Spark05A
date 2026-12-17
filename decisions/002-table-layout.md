# ADR-002: Monthly Iceberg ZSTD layout for history with evolved daily order partitions and 256 KiB raw split packing

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Data Engineering Lead

## Context

Kloud Kart's raw exports (`9,257` files, `2.1 GB`) suffer severe file-size imbalance in clickstream (`30` legacy files at `31.9 MB` median vs. `9,199` platform files at `33.7 KB` median), causing `77.8×` task skew (`325 ms` median vs. `25,286 ms` max) when scanned directly. Curated tables must run on `4 CPUs / 6 GB` (`0` swap), meet `< 20 min` full / `< 3 min` monthly rebuilds, optimize Adwoa's last-90-days by day and category query, and prepare `events` and `order_lines` for Module 5B daily streaming appends.

## Decision

Store curated `events` (`107.49M` rows) partitioned by `months(event_ts)` with `zstd` compression and a `128 MB` target file size; start `order_lines` (`5.09M` rows) at `months(order_ts)` with `zstd` and evolve `order_lines` to `day(order_ts)` going forward (ADR-005) while packing raw ingestion reads with `spark.sql.files.openCostInBytes = 262144` (`256 KiB`).

## Alternatives considered

### Alternative A: Unpartitioned tables (`none` / `zstd` / `128 MB`)

- **How it would work:** Write all `5.09M` order lines (`14` files, `69.95 MB`) and `107.49M` events into unpartitioned files.
- **Why it is attractive:** Zero partition directory overhead and large sequential files.
- **Why rejected:** Cannot prune old dates on Adwoa's 90-day query (`5,976,566 B` scanned / all `5,089,479` rows read in `7.68 s` vs. `155,415 B` / `774,684` rows in `2.71 s` with monthly partitioning—`38×` more bytes scanned) and prevents partition-scoped daily streaming appends in Module 5B.

### Alternative B: Full-history `day` partitioning (`day` / `zstd` / `64 MB`, with or without local sort)

- **How it would work:** Partition all two years (`730` days) of `events` and `order_lines` by day from initial build.
- **Why it is attractive:** Matches daily query granularity everywhere.
- **Why rejected:** Fractures two years of low-volume/moderate data into `728`–`730` tiny files (`~104 KB`/file on `order_lines`, `~2.3 MB`/file on `events`), slowing `order_lines` writes (`22.86 s` vs. `13.22 s`) and increasing 90-day scanned bytes (`860,151 B` vs. `155,415 B` on `order_lines`; `666,960 B` vs. `21,952 B` on `events`—`30×` more metadata/footer bytes). Adding a local sort doubled `order_lines` write time (`45.29 s`) and slowed queries (`7.67 s`).

### Alternative C: `snappy` or `uncompressed` Parquet codecs

- **How it would work:** Keep Iceberg default `snappy` or disable compression to save CPU during writes.
- **Why it is attractive:** Slightly lower write CPU (`11.30 s` vs. `13.22 s` on `order_lines`; `458.90 s` vs. `467.49 s` on `events`).
- **Why rejected:** `snappy` uses `+43%` more disk on `order_lines` (`100.05 MB` vs. `69.72 MB`) and `+42%` more disk on `events` (`2.79 GB` vs. `1.96 GB`), scanning more I/O on 90-day queries (`37,694 B` vs. `21,952 B` on `events`); `uncompressed` balloons `order_lines` `2.4×` to `169.30 MB`.

## Consequences

- **What this buys:** `26` compacted ~`75 MB` files on `events` (`21.4 KiB` scanned on Adwoa's 90-day query, `5.58 s`), `24` compact historical files on `order_lines` (`151.8 KiB` scanned, `2.71 s`), `-30%` storage vs. `snappy`, and `-12.8%` raw read time (`297.0 s / 304 tasks -> 259.1 s / 35 tasks`) via `openCostInBytes = 262144`.
- **What this costs:** `events` monthly files do not partition-prune down to individual days within the current month (though Parquet min/max statistics still prune row groups, and daily streaming on `order_lines` needs scoped hot-90-day compaction in `maintain()` so historical `month` files are not split into `667` small daily files).
- **What it costs the client if I am wrong:** If 5B streaming appends thousands of tiny hourly files into `events` or unscoped `rewrite_data_files` re-splits historical `order_lines` partitions (observed jumping `83 -> 728` files), query latency degrades from manifest/footer bloat until compacted.
- **What would make me revisit this:** Events growing `5×–10×` where a single month exceeds `500 MB–1 GB` (justifying `day(event_ts)` on `events`), or Adwoa shifting from 90-day aggregations to sub-hour point lookups.

## What this survives

- Current `1.0x` and extrapolated `2.0x–3.0x` storage (`< 6 GB` total Lake footprint under `zstd`), Adwoa's 90-day category/day dashboard queries, and Module 5B daily streaming upserts onto `day(order_ts)`.
