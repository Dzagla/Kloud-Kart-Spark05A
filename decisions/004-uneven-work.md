# ADR-004: Address raw file-size skew via split packing and handle customer key skew via Spark AQE

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Data Engineering Lead

## Context

Spark History Server profiling exposed two distinct skew patterns on `4 CPUs / 6 GB`:
1. **Raw input file-size skew:** Clickstream mixes `30` legacy files (`31.9 MB` median) with `9,199` platform files (`33.7 KB` median), causing **`77.8×`** task skew in `report --mode as-shipped` (`325 ms` median vs. `25,286 ms` max across `304` tasks in `297.0 s`) and **`84.3×`** task skew in `build` (`505 ms` median vs. `42.6 s` max).
2. **Entity/key skew:** Legitimate wholesale customer `100001` (`C0100001`) accounts for `35,637` order lines (`2.25B GHS`, quantities `170–200`) and `163,862` clickstream events, and Black Friday (`2025-11-28`) generates `17,989` lines/day vs. ~`4,000` normal.

## Decision

Eliminate raw scan skew by setting `spark.sql.files.openCostInBytes = 262144` (`256 KiB`) and compacting curated tables into Iceberg monthly files (`lake.kk`); handle `customer_id`-keyed join skew with Spark's built-in **Adaptive Query Execution (`spark.sql.adaptive.enabled = true`, `skewJoin.enabled = true`)** at `200` shuffle partitions rather than salting or filtering keys, while reporting both total and retail-excluding-`100001` metrics in `promo_performance`.

## Alternatives considered

### Alternative A: Filter out `customer_id = 100001` in ETL

- **How it would work:** Route reseller `100001` / `C0100001` to `rejects` or exclude from `order_lines`.
- **Why it is attractive:** Removes the single largest customer key before joins.
- **Why rejected:** Reseller orders are valid `delivered` revenue (`2.25B GHS`); dropping them silently corrupts Finance revenue reconciliation. Separating `retail_*` columns alongside totals in `promo_performance` gives Nana analytical clarity without altering accounting truth.

### Alternative B: Lower `spark.sql.shuffle.partitions` (`200 -> 32`) or add manual key salting

- **How it would work:** Coalesce shuffle tasks manually to `32` (`8×` core count) or append random salt prefixes `(0..k)` to `customer_id` / `event_id` keys.
- **Why it is attractive:** Aims to reduce task scheduling overhead and force parallel execution on hot keys.
- **Why rejected:** Measured `shuffle.partitions = 32` regressed full `build` from `818.3 s` (`0 B` spill) to **`1,136.6 s`** (`30.0 GiB` memory spill / `7.9 GiB` disk spill) because larger partition buffers overflowed `4 GB` heap. Meanwhile, on a controlled `customer_id` join test (`107.49M × 5.09M`), AQE coalesced `200` partitions down to `4` tasks and finished in **`21.31 s`** (vs. `23.82 s` with AQE off across `200` tasks), making intrusive manual salting unnecessary.

### Alternative C: Leave raw `openCostInBytes` at Spark's `4 MiB` default

- **How it would work:** Rely on Spark default `4 MiB` open-file padding during raw `clickstream` ingestion.
- **Why it is attractive:** Zero configuration tuning.
- **Why rejected:** `4 MiB` padding forces `9,199` tiny `33.7 KB` files into `~304` imbalanced tasks (`325 ms` median vs. `25,286 ms` max); lowering `openCostInBytes` to `256 KiB` reduced raw `report` from `297.0 s` (`304` tasks) to **`259.1 s`** (`35` tasks, `-12.8%`), and curated Iceberg monthly compaction reduced `report` task skew from `77.8×` to **`1.6×`** (`18,770 ms` median vs. `29,844 ms` max).

## Consequences

- **What this buys:** Predictable `4 GB` heap headroom (`0 B` spill on `build`), `8.7×` fewer raw scan tasks, `1.6×` task spread on curated tables, and transparent wholesale vs. retail promo attribution.
- **What this costs:** Retains `200` default shuffle partitions (`~200` small scheduling tasks on medium shuffles when AQE coalescing doesn't collapse them).
- **What it costs the client if I am wrong:** If a single future wholesale account or bot floods `> 10M+` rows on one key during a wide `customer_id` shuffle, AQE partition splitting (`advisoryPartitionSizeInBytes`) alone might still OOM `4 GB` heap if one sub-key partition exceeds executor memory, requiring targeted two-way salting (`hot_key` split).
- **What would make me revisit this:** Spark UI showing single-task duration `> 5×` median with disk spill inside curated `event_id` or `customer_id` shuffles, or `3.0x` growth pushing single-partition window sorts into spill.

## What this survives

- Current `77.8×–84.3×` raw file-size skew, `35.6k`-line / `163.9k`-event reseller skew, Black Friday `4.5×` daily volume spikes, and `2.0x` raw scan volume without spilling.
