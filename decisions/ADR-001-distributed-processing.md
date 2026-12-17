# ADR-001: Use single-node local Spark for curated ETL today, without claiming unmeasured 3x thresholds

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Data Engineering Lead

## Context

Kloud Kart's raw two-year history (`2024-10`–`2026-09`) totals `2.1 GB` on disk (`107,923,388` clickstream rows across `9,229` Parquet files plus `5,310,290` order lines across `25` files, plus reference and corrections CSVs). Adwoa's existing Pandas script (`analyst_promo_report.py`) crashes with OOM (`exit 137`) inside the pinned `2 CPUs / 2 GB RAM / 0 swap` container. Our targets on the pinned Spark machine (`4 CPUs / 6 GB RAM / 0 swap`) are `< 20 min` for a full rebuild and `< 3 min` for a single-month rerun, alongside evaluating whether Kloud Kart needs distributed processing today and at triple volume (`3.0x`).

*Pre-benchmark assumption note (Step A4):* No separate pre-lab three-sentence note was archived before profiling. At first sight of `analyst_promo_report.py` crashing at `3%` of history (`--scale 0.03`), a cluster appeared necessary for full `1.0x` processing; benchmarking an optimised single-machine implementation and local Spark showed why Pandas failed and changed that assessment.

## Decision

Use **single-node local Spark (`4 CPUs / 6 GB`, no swap) with Apache Iceberg** for curated ETL, governance, and promotion reporting at current `1.0x` volume without provisioning a multi-machine cluster today. For **`3.0x` volume** (which cannot be generated or measured directly because `generate_history.py` caps `--scale` at `2.0`, and full `build` was not run at `2.0x`), make **no invented cutover claim**: evaluate the **incremental `month` path** and a **larger single machine** before moving to a multi-node cluster.

## Alternatives considered

### Alternative A: Keep Pandas `analyst_promo_report.py` as shipped on `2 CPUs / 2 GB`

- **How it would work:** Load every column of all `9,257` raw files via `pd.concat(frames)` and merge in memory.
- **Why it is attractive:** Zero code changes and already outputs the promo CSV on small slices.
- **Why rejected:** Survives `0.02` (`49.0 s`, `1.43 GiB` peak) and is OOM-killed (`exit 137`, `2.00 GiB` cgroup limit) at **`0.03`**, `0.04`, `0.05`, `0.06`, `0.10`, and `1.00`. It also lacks Iceberg governance, deduplication, and `raw = curated + rejected` reconciliation.

### Alternative B: Optimised single-machine Python (`work/single_machine_promo.py`) on `2 CPUs / 2 GB`

- **How it would work:** Project only needed Parquet columns, stream per-file clickstream aggregation, and compact dtypes in Python/PyArrow.
- **Why it is attractive:** Completes inside `2 GB` across `0.02` (`48.2 s`, `120.1 MiB`), `0.20` (`63.6 s`, `631.2 MiB`), `1.00` (`52.5 s` archived / `105.9 s` initial, `1.82 GiB`), and `2.00` (`98.1 s` archived / `137.4 s` initial, `1.65 GiB`), proving Adwoa's crash was an unprojected-memory bug rather than proof that one node cannot process `1.0x`–`2.0x` reports.
- **Why rejected:** Builds only one CSV report—not shared curated Iceberg tables (`events`, `order_lines`, `rejects`, snapshots/tags, schema evolution, or SQL auditability for Module 5B and Finance).

### Alternative C: Incremental `month` path or a bigger single machine at `3.0x`

- **How it would work:** Once historical data sits in Iceberg, steady-state monthly reprocessing (`pipeline.py month YYYY-MM`) reads and replaces only the target month (~`1/24` of two-year history), or runs full rebuilds on a larger single VM (e.g., `8+ CPUs / 16 GB+`) without multi-node cluster orchestration.
- **Why it is attractive:** Monthly reprocessing scales with *one month's* traffic rather than accumulated multi-year history, and scaling up one node avoids cluster networking, scheduler setup, and operational complexity.
- **Why considered alongside (not rejected before) a cluster:** Because `3.0x` cannot be benchmarked directly (`--scale` max `2.0`), either option could defer a cluster longer than linear scaling implies—especially if full two-year rebuilds are rare once incremental monthly pipelines and Module 5B streaming run.

### Alternative D: Provision a multi-machine Spark cluster immediately at `1.0x` (or lock a fixed `3×` cluster commitment today)

- **How it would work:** Deploy multi-worker Spark nodes for `1.0x` ETL or commit upfront to renting a cluster at a fixed multiplier.
- **Why it is attractive:** Horizontal memory/CPU headroom when multi-year full rebuilds grow past single-node capacity.
- **Why rejected:** Unjustified spend at `1.0x` (local `4 CPUs / 6 GB` Spark meets both targets: `814.6 s`–`818.3 s` full `build` vs `< 20 min`, `179.5 s` archived untuned `month 2026-09` vs `< 3 min`), and premature as a hard `3.0x` claim without `2.0x`/`3.0x` `build` measurements.

## Consequences

- **What this buys:** Zero cluster spend today while delivering ACID Iceberg tables, time travel, reconciliation, and `< 20 min` / `< 3 min` targets on `4 CPUs / 6 GB`.
- **What this costs:** Tight `4 GB` JVM heap headroom on `4 CPUs / 6 GB` (e.g. `.persist()` OOM'd at `503 s` and `shuffle.partitions = 32` spilled `7.9 GiB` to disk), plus no measured `2.0x` `build` baseline unless explicitly run.
- **What it costs the client if I am wrong:** If full two-year `build` traffic approaches `3.0x` and ops still runs full rebuilds instead of incremental `month` reprocessing, nightly rebuilds may exceed `20 min` or spill/OOM `4 GB` heap, forcing an unplanned upgrade to a bigger single machine or multi-node cluster.
- **What would make me revisit this:** Measuring a `2.0x` full `build` near or over `20 min`, production full-rebuild or global `event_id` dedupe runs spilling heavily on `4 GB` heap, or concurrent Module 5B streaming + analytics exhausting `4 CPUs / 6 GB`.

## What this survives

- **Measured at `1.0x` (`4 CPUs / 6 GB`):** `build` `814.6 s` clean / `818.3 s` initial (`< 20 min`), `month 2026-09` `75.5 s` tuned (`179.5 s` untuned, `< 3 min`), `report` `248.4 s`–`297.0 s` as-shipped (`179.9 s` cleaned), `corrections` `33.9 s`–`35.6 s`, `promo` `51.9 s`–`147.5 s`, `maintain` `81.3 s`.
- **Measured at `2.0x` (report workloads only):** `report --mode as-shipped` `474.2 s` tuned / `569.2 s` untuned (`4 CPUs / 6 GB`) and `single_machine_promo.py` `98.1 s` archived / `137.4 s` initial (`2 CPUs / 2 GB`). **`3.0x` is unmeasured** due to the generator cap (`--scale <= 2.0`).
