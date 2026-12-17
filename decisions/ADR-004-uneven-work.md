# ADR-004: Address raw file-size skew via split packing and handle key/product skew via Spark AQE

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Data Engineering Lead

## Context

Spark profiling on `4 CPUs / 6 GB` exposed two primary sources of uneven task work plus high-volume legitimate entities:
1. **Raw input file-size skew:** `clickstream` combines `30` legacy files (`31.9 MB` median) with `9,199` platform files (`33.7 KB` median), causing **`77.8×`** task skew in `report --mode as-shipped` (`325 ms` median vs `25,286 ms` max across `304` tasks in `297.0 s`) and **`84.3×`** task skew in `build` (`505 ms` median vs `42.6 s` max).
2. **Entity & seasonal skew (valid traffic):** Wholesale customer `100001` (`C0100001`) accounts for `35,637` order lines (`2.25B GHS`, `170–200` units/line) and `163,862` clickstream events; top-selling SKUs `10846` (`Ankara House Accessorie N231`: **`14,489,575` events = `13.48%`**; `734,770` order lines = `210.32M GHS`) and `10043` (`Samsung Smartphone Q52`: `11,649,764` events = `10.84%`) dominate product traffic alongside Black Friday (`2025-11-28`: `17,989` order lines/day vs ~`4,000` normal).

## Decision

Mitigate raw file-size skew by setting `spark.sql.files.openCostInBytes = 262144` (`256 KiB`) and compacting curated Iceberg partitions; handle `customer_id`-keyed and `product_id`-keyed join skew with Spark **Adaptive Query Execution (`spark.sql.adaptive.enabled = true`, `skewJoin.enabled = true`)** at `200` shuffle partitions rather than key salting or filtering keys (while reporting both total and retail-excluding-`100001` metrics in `promo_performance` and broadcasting the tiny `products` table).

## Alternatives considered

### Alternative A: Filter out skewed entities (`customer_id = 100001` or top SKU `10846`) in ETL

- **How it would work:** Drop or quarantine dominant wholesale customer or best-selling product traffic before joins.
- **Why it is attractive:** Eliminates the largest customer/product keys from downstream analytics.
- **Why rejected:** Both represent valid Kloud Kart revenue/funnel traffic (not data errors); filtering them silently breaks Finance reconciliation. Keeping all valid rows in `events`/`order_lines` while breaking out `retail_*` columns in `promo_performance` gives Nana both views without corrupting accounting totals. Because `products` is tiny (`~56 KB`), `F.broadcast(products)` avoids any `product_id` shuffle skew during enrichment joins regardless of SKU `10846`'s `13.48%` event share.

### Alternative B: Lower `spark.sql.shuffle.partitions` (`200 -> 32`) or add manual key salting

- **How it would work:** Force `32` shuffle partitions (`8×` cores) or salt skewed `event_id`/`customer_id` keys across sub-partitions.
- **Why it is attractive:** Targets scheduling overhead and hot-key task tails.
- **Why rejected:** Testing `shuffle.partitions = 32` regressed full `build` from `818.3 s` (`0 B` spill) to **`1,136.6 s`** (`30.0 GiB` memory / `7.9 GiB` disk spill) on `4 GB` heap. Meanwhile on a controlled `customer_id` join test (`work/results/20261217_112036_layout_and_skew_evidence.txt`), AQE coalesced Stage 33 from **`200` partitions down to `4` tasks** (`14.95 s`, `0 B` spill vs `13.08 s` across `200` tasks with AQE off, `0 B` spill), making manual salting unnecessary today.

### Alternative C: Leave raw `openCostInBytes` at Spark's `4 MiB` default

- **How it would work:** Accept default file-split sizing on raw Parquet reads.
- **Why it is attractive:** Zero config change.
- **Why rejected:** `4 MiB` padding fractured `9,199` small files into `304` unbalanced tasks (`297.0 s`, `77.8×` task spread); `262144` (`256 KiB`) cut raw `report` to **`248.4 s`** (`259.1 s` initial, `35` tasks), and curated Iceberg monthly compaction lowered `report` task skew to **`1.6×`** (`18,770 ms` median vs `29,844 ms` max, `179.9 s` cleaned runtime).

## Consequences

- **What this buys:** Zero spill during full `build` (`814.6 s`–`818.3 s`), `8.7×` fewer raw tasks, `1.6×` task balance on curated reads, broadcast-safe product enrichment even with a ~`9%`-share top SKU, and dual wholesale/retail promo reporting.
- **What this costs:** Keeps `200` default shuffle partitions and relies on Spark AQE defaults rather than custom salt logic.
- **What it costs the client if I am wrong:** If a future workload performs a non-broadcast shuffle join on `product_id` (exceeding broadcast threshold) or a single wholesale key grows large enough that one AQE sub-partition overflows `4 GB` heap, targeted key salting would become necessary.
- **What would make me revisit this:** Spark History Server showing single-task runtime `> 5×` median with disk spill inside curated joins or `window` deduplication shuffles.

## What this survives

- `77.8×–84.3×` raw file-size imbalance, wholesale reseller `100001`, ~`9%`-share top product traffic, Black Friday peaks, and `2.0x` report scans.
