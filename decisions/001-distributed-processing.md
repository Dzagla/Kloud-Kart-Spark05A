# ADR-001: Use single-node local Spark for curated ETL today, with cluster cutover at 1.5x–2.0x volume

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Data Engineering Lead

## Context

Kloud Kart's raw two-year history (`2024-10`–`2026-09`) totals `2.1 GB` on disk (`107,923,388` clickstream rows across `9,229` Parquet files plus `5,310,290` order lines across `25` files, plus `promotions.csv`, `products.parquet`, and `finance_corrections.csv`). Adwoa's existing Pandas script (`analyst_promo_report.py`) crashes with OOM (`exit 137`) inside the pinned `2 CPUs / 2 GB RAM / 0 swap` container. Our targets on the pinned Spark machine (`4 CPUs / 6 GB RAM / 0 swap`) are `< 20 min` for a full rebuild and `< 3 min` for a single-month rerun, alongside evaluating whether the system holds at `3.0x` volume.

*Pre-benchmark note (Step A4):* No separate pre-lab 3-sentence note was archived before profiling. At first inspection of `analyst_promo_report.py` crashing at `3%` of history (`--scale 0.03`), a distributed cluster looked mandatory for full `1.0x` processing; benchmarking an optimised single-machine job disproved that for `1.0x`–`2.0x` reporting, while exposing the cluster flip point for full SLA-bound curated ETL at `3.0x`.

## Decision

Run the curated ETL, Iceberg table management, and promotion reporting on **single-node local Spark (`4 CPUs / 6 GB`, no swap) with Apache Iceberg** for current (`1.0x`) and near-term (`<= 1.5x–2.0x`) volume without paying for a multi-machine cluster today, and migrate to a **multi-node Spark cluster** when history approaches the **`1.5x–2.0x` flip point**.

## Alternatives considered

### Alternative A: Keep Pandas `analyst_promo_report.py` as shipped on `2 CPUs / 2 GB`

- **How it would work:** Load every column of all `9,257` raw files via `pd.concat(frames)` and merge in memory.
- **Why it is attractive:** Zero code changes and already produces the promo CSV on small samples.
- **Why rejected:** Fails above `0.02` (`49.0 s`, `1.43 GiB` peak). It is OOM-killed (`exit 137`, `2.00 GiB` cgroup limit) at **`0.03`**, `0.04`, `0.05`, `0.06`, `0.10`, and `1.00`, and misses all data-quality, deduplication, and Iceberg governance requirements.

### Alternative B: Optimised single-machine Python (`work/single_machine_promo.py`) on `2 CPUs / 2 GB`

- **How it would work:** Project only needed Parquet columns, stream per-file clickstream aggregation, and compact dtypes in Python/PyArrow.
- **Why it is attractive:** Survives `0.02` (`48.2 s`, `120.1 MiB`), `0.20` (`63.6 s`, `631.2 MiB`), `1.00` (`105.9 s`, `1.82 GiB`), and `2.00` (`137.4 s`, `1.65 GiB`) inside `2 GB`, proving raw Pandas OOM was an implementation flaw rather than a hardware impossibility for reporting alone.
- **Why rejected:** Only computes one report CSV—not curated multi-consumer Iceberg tables (`events`, `order_lines`, `rejects`, time-travel tags, schema evolution, or `raw = curated + rejected` audit lineage), and holding two-year dedupe sets in `2 GB` already reached `1.82 GiB` peak at `1.0x`.

### Alternative C: Provision a multi-machine Spark cluster immediately at `1.0x`

- **How it would work:** Deploy standalone/YARN/managed multi-worker Spark nodes at `1.0x` history.
- **Why it is attractive:** Headroom beyond `3.0x` from day one.
- **Why rejected:** Unnecessary operational and cloud spend today: single-node `4 CPUs / 6 GB` Spark meets both targets (`818.3 s` = `13m 38s` full rebuild vs `< 20 min` SLA; `109.0 s` median single month vs `< 3 min` SLA).

## Consequences

- **What this buys:** Zero cluster infrastructure cost today while delivering ACID Iceberg tables, time travel, reconciliation, and `< 20 min` / `< 3 min` SLAs on a single `4 CPUs / 6 GB` node.
- **What this costs:** Tight `4 GB` JVM heap margin on `4 CPUs / 6 GB` (requires careful tuning—e.g. `.persist()` OOM'd at `503 s`) and linear scaling up toward `~24–41 min` (extrapolated) for full `build` at `3.0x`.
- **What it costs the client if I am wrong:** If volume grows faster than projected (`> 1.5x–2.0x` before provisioning workers), nightly full rebuilds miss the 20-minute SLA or hit `4 GB` heap OOM during global `event_id` dedupe shuffles (single-month reruns and Adwoa's pruned 90-day queries still survive via partition pruning).
- **What would make me revisit this:** Raw history approaching `~3.2–4.2 GB` (`1.5x–2.0x`), full `build` exceeding `16–18 min`, single-month rebuild exceeding `2.5 min`, or concurrent heavy analytics + Module 5B streaming jobs saturating the single node.

## What this survives

- **Today (`1.0x`):** Full `build` (`13.6 min`), pruned `month` (`1.8 min`), `report` (`259.1 s`–`297.0 s`), `corrections` (`33.9 s`), `promo` (`51.9 s`).
- **Up to `2.0x` (measured for `report` `569.2 s` Spark / `137.4 s` streaming Python):** Single-month rebuilds and reporting stay feasible; **`3.0x` full `build`** misses `< 20 min` (`~24–41 min` extrapolated from `1.0x`/`2.0x` scaling) and requires a distributed cluster.
