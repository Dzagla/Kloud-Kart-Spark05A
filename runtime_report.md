# Runtime and Layout Report

## Target

- **Full rebuild:** under 20 minutes on the pinned Spark container.
- **Single-month rebuild:** under 3 minutes on the pinned Spark container.
- **Triple volume (`3.0x`):** evaluate whether targets and memory limits still hold (measured up to `2.0x` cap, extrapolated to `3.0x`).

## Method

- **Host machine:** Intel Core i7-1165G7 @ 2.80GHz (4 cores / 8 logical processors), 31.7 GiB (34,024,464,384 bytes) RAM.
- **Spark container (`05a-spark-1`):** pinned to **4 CPUs, 6 GB RAM, 0 swap** (`memswap_limit: 6g`, `shm_size: 1g`), Spark 4.1.2 local mode + Iceberg 1.11.0. Limits **never raised**.
- **Laptop container (`pandas` profile):** pinned to **2 CPUs, 2 GB RAM, 0 swap** (`memswap_limit: 2g`). Limits **never raised**.
- **Raw input baseline (read-only, untouched):**
  - `dev` (`--scale 0.02`, `113M` `du -sh`): `clickstream` 9,198 files (`111M`, 81,314,303 B), `orders` 25 files (`2.3M`, 2,201,772 B), `corrections` 1 file (`8.0K`, 2,553 B), `reference` 2 files (`56K`, 38,558 B) — **9,226 files total**.
  - `history` (`--scale 1.0`, `2.1G` `du -sh`): `clickstream` 9,229 files (`2.0G`, 2,058,856,263 B), `orders` 25 files (`94M`, 97,958,096 B), `corrections` 1 file (`280K`, 139,041 B), `reference` 2 files (`56K`, 38,558 B) — **9,257 files total**.
- **What is timed:** end-to-end command duration recorded in `lake.kk.run_log` (`started` → `ok`) and Spark UI / history server stage metrics, with all notebook kernels shut down before any timed run.
- **Runs:** `month 2026-09` measured across 1 untuned baseline (`179.5 s`) + 3 tuned runs (`109.0 s`, `117.9 s`, `98.0 s` — median `109.0 s`); `build` measured on 1 initial cold baseline (`818.3 s`) + 1 clean rebuild (`814.6 s`, median `816.5 s`). All timings verified in `lake.kk.run_log` / `work/results/*.txt` and Spark History Server.
- **How to reproduce:** `docker compose exec spark spark-submit /home/jovyan/work/pipeline.py <command>`

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Full rebuild (`build`, 1.0x, `4 CPUs / 6 GB`) | 2 | 816.5 s (13m 37s) | — | 818.3 s | **Yes** (`< 20 min`) |
| Single month (`month 2026-09`, tuned, `4 CPUs / 6 GB`) | 3 | 109.0 s (1m 49s) | — | 117.9 s | **Yes** (`< 3 min`) |
| Single month (`month 2025-11` / `2026-02`, tuned) | 2 | 78.7 s / 81.6 s | — | 81.6 s | **Yes** (`< 3 min`) |
| Triple volume (extrapolated from `2.0x` report) | — | ~24–41 min (`build`) / ~14–15 min (`report`) | — | — | **Misses 20 min for full `build`** (extrapolated) |

### 1. Where and why the Pandas baseline fails

Machine: laptop container (`2 CPUs, 2 GB RAM, 0 swap`).

| Engine / script | Scale (`--scale`) | Rows (events + order lines) | Peak memory (cgroup `memory.peak`) | Outcome / exit code | Time |
|---|---|---:|---:|---|---:|
| `analyst_promo_report.py` (as shipped) | `0.02` (`dev`) | 2,165,073 + 106,023 | 1.43 GiB (1,533,394,944 B) | `exit 0` (survived) | 49.0 s |
| `analyst_promo_report.py` (as shipped) | `0.03` | 3,223,678 + ~159k | 2.00 GiB (2,147,483,648 B) | `exit 137` (OOM killed) | < 46 s |
| `analyst_promo_report.py` (as shipped) | `0.04` | 4,301,410 + ~212k | 2.00 GiB (2,147,483,648 B) | `exit 137` (OOM killed) | < 50 s |
| `analyst_promo_report.py` (as shipped) | `0.05` | 5,375,020 + ~265k | 2.00 GiB (2,147,483,648 B) | `exit 137` (OOM killed) | < 50 s |
| `analyst_promo_report.py` (as shipped) | `0.06` | 6,456,437 + ~318k | 2.00 GiB (2,147,483,648 B) | `exit 137` (OOM killed) | < 50 s |
| `analyst_promo_report.py` (as shipped) | `0.10` | 10,768,351 + ~530k | 2.00 GiB (2,147,483,648 B) | `exit 137` (OOM killed) | 49.0 s |
| `analyst_promo_report.py` (as shipped) | `1.00` (`history`) | 107,923,388 + 5,310,290 | 2.00 GiB (2,147,483,648 B) | `exit 137` (OOM killed) | < 50 s |
| `single_machine_promo.py` (optimised) | `0.02` (`dev`) | 2,165,073 + 106,023 | 120.1 MiB (125,943,808 B) | `exit 0` (survived) | 48.2 s |
| `single_machine_promo.py` (optimised) | `0.20` | 21,503,565 + ~1.06M | 631.2 MiB (661,856,256 B) | `exit 0` (survived) | 63.6 s |
| `single_machine_promo.py` (optimised) | `1.00` (`history`) | 107,923,388 + 5,310,290 | 1.82 GiB (1,957,834,752 B) | `exit 0` (survived) | 105.9 s |
| `single_machine_promo.py` (optimised) | `2.00` (`scale_200`) | 215,138,822 + ~10.6M | 1.65 GiB (1,774,739,456 B) | `exit 0` (survived) | 137.4 s |

Largest scale `analyst_promo_report.py` survives: **`0.02`** (`dev`, 1.43 GiB peak); it is OOM-killed (`exit 137`) at **`0.03`** (~3% of full history) while still loading and concatenating `clickstream` (`pd.concat(frames)` + string-heavy `object` columns + full `merge(products)` copy).

What the failure proves, and what it does not: The crash proves **Adwoa's naive in-memory Pandas pattern** (`load_folder` + `pd.concat` on all columns of 9,200+ files) cannot survive even 3% of history in 2 GB. It does **not** prove the promotion calculation itself needs a distributed cluster—the streaming, column-projected `work/single_machine_promo.py` completes `1.0x` in `105.9 s` (`1.82 GiB` peak) and `2.0x` in `137.4 s` (`1.65 GiB` peak) in the same 2 GB container (extrapolated `3.0x` ~`169–195 s`, though approaching the 2 GB memory ceiling for global order deduplication).

### 2. The same job in Spark

Machine: Spark container (`4 CPUs, 6 GB RAM, 0 swap`). Evidence from Spark History Server (`http://localhost:18080`).

| Mode / Scale | Time | Slowest stage | Shuffle read / write | Spill | Task skew (median vs max) |
|---|---:|---|---:|---:|---|
| `report --mode as-shipped` (`0.02`, `dev`) | 57.0 s | Stage 4 (292 tasks, 90.1 s exec) | 352 KB / 311 KB | 0 B | 247 ms vs 2,185 ms (`8.8×`) |
| `report --mode as-shipped` (`1.00`, `history`) | 297.0 s | Stage 5 (304 tasks, 597.8 s exec) | 3.18 MB / 3.17 MB | 0 B | 325 ms vs 25,286 ms (`77.8×`) |
| `report --mode as-shipped` (`2.00`, `scale_200`) | 569.2 s | Stage 6 (318 tasks, 1,103.8 s exec) | 5.84 MB / 5.81 MB | 0 B | 703 ms vs 33,781 ms (`48.1×`) |
| `report --mode cleaned` (`1.00`, `lake.kk`) | 259.3 s | Stage 4 (27 tasks, 475.9 s exec) | 3.40 MB / 3.38 MB | 0 B | 18,770 ms vs 29,844 ms (`1.6×`) |

Why task skew is `77.8×` on raw `history` (`325 ms` median vs `25,286 ms` max) and drops to `1.6×` on `lake.kk`: raw `clickstream` mixes `30` large legacy files (`31.9 MB` median) with `9,199` tiny platform files (`33.7 KB` median), whereas curated Iceberg monthly partitions eliminate the tiny-file imbalance. Note also that `report` on `2.0x` (`569.2 s`) scales linearly from `1.0x` (`297.0 s`), projecting ~`840–890 s` (~14–15 min) at `3.0x` on 4 CPUs / 6 GB.

## Before / after

### 3. Tuning, one change at a time (keep the failures)

| # | Hypothesis (written before the change) | Change | Before | After | Held? |
|---|---|---|---|---|---|
| 1 | Persisting the routed DataFrame (`MEMORY_AND_DISK`) in `build_source` eliminates the 2nd & 3rd raw scans and the 2nd 8.17 GB `event_id` Window shuffle (`Stages 8, 10, 14`), cutting `build` time by ~30–40%. | Cache `routed` (`MEMORY_AND_DISK`) before `good` write, `rejects` write, and `n_raw` count. | `818.3 s` | Failed (`OOM` at `503 s` / 8m23s) | **No** (`DefaultCachedBatchSerializer` dictionary encoding exhausted 4 GB heap on 107.9M string rows; reverted). |
| 2 | Lowering `spark.sql.shuffle.partitions` from `200` to `32` (8× our 4 CPUs) reduces shuffle task scheduling and shuffle-file overhead during the `event_id` Window shuffles without overflowing 4 GB heap. | Revert `.persist()` and set `TUNING["spark.sql.shuffle.partitions"] = "32"`. | `818.3 s` (`0 B` spill) | `1,136.6 s` (`30.0 GiB` mem / `7.9 GiB` disk spill) | **No** (`6.25×` larger sort partitions triggered heavy disk spill; reverted to `200`). |
| 3 | Staging `routed` once to local scratch Parquet (`/tmp/kk_stage_*`) eliminates the 2nd raw scan and 2nd 8.17 GB Window shuffle without `DefaultCachedBatchSerializer` heap OOM, cutting `build` runtime by ~20–30%. | Revert `TUNING` to `{}` (`200` partitions); write `routed` once to `/tmp` Parquet, read `good`/`bad`/`n_raw` from it, then delete `/tmp` stage. | `818.3 s` | `987.8 s` | **No** (writing 107.9M wide rows to compressed Parquet cost more CPU than re-scanning raw files for the small `rejects` slice; reverted). |
| 4 | Pruning raw `ingest_date`, `year/month`, and `export_date` folders in `month(ym)` using the measured Stage B5 lag bounds (`<= 10d` platform clickstream, `<= 1 month` legacy clickstream, `export_date >= start` orders) avoids opening ~9,000 irrelevant Parquet files and drops `month 2026-09` from `179.5 s` to `< 30–110 s`. | Revert Parquet staging; add `prune_era_groups()` in `build_source` when `not full` (after `check_drift`). | `179.5 s` (`month 2026-09`) | `109.0 s` (`month 2026-09`), `78.7 s` (`2025-11`), `81.6 s` (`2026-02`) | **Yes** (`-39.3%`, exact row parity verified against `lake.kk`). |
| 5 | Lowering `spark.sql.files.openCostInBytes` from `4 MiB` to `256 KiB` packs the `9,199` tiny (`33.7 KB`) platform clickstream files into fewer, balanced tasks (instead of ~270 tiny tasks vs 30 large legacy tasks), cutting raw scan overhead. | Set `TUNING["spark.sql.files.openCostInBytes"] = "262144"` and re-run `report --mode as-shipped` on `history`. | `297.0 s` (304 tasks, `325 ms` med / `25.3 s` max) | `259.1 s` (35 tasks, `3.82 s` med / `51.4 s` max) | **Yes** (`-12.8%`, `8.7×` fewer tasks; kept for raw reads). |

### 4. File-layout experiments

Measured in scratch namespace `lake.kk_layout` (`4 CPUs, 6 GB, no swap`) on full curated `order_lines` (`5,089,479` rows) and `events` (`107,493,310` rows). Query: Adwoa's last-90-days (`2026-07-03`–`2026-10-01`) by day and category.

| Table & Layout (partition / codec / target size) | File count | Bytes on disk | Write runtime | Bytes scanned (90d query) | Query runtime |
|---|---:|---:|---:|---:|---:|
| `order_lines` (`none` / `zstd` / `128 MB`) | 14 | 69,950,752 B (66.7 MiB) | 16.51 s | 5,976,566 B (5,089,479 rows) | 7.68 s |
| `order_lines` (`month` / `zstd` / `128 MB`) | 24 | 69,717,237 B (66.5 MiB) | 13.22 s | 155,415 B (774,684 rows) | 2.71 s |
| `order_lines` (`month` / `snappy` / `128 MB`) | 24 | 100,047,772 B (95.4 MiB) | 11.30 s | 201,354 B (774,684 rows) | 2.96 s |
| `order_lines` (`month` / `uncompressed` / `128 MB`) | 24 | 169,302,479 B (161.5 MiB) | 14.74 s | 218,110 B (774,684 rows) | 3.32 s |
| `order_lines` (`day` / `zstd` / `64 MB`) | 728 | 75,793,084 B (72.3 MiB) | 22.86 s | 860,151 B (759,730 rows) | 2.51 s |
| `order_lines` (`day` / `zstd` / `64 MB` + local sort) | 728 | 72,692,596 B (69.3 MiB) | 45.29 s | 844,632 B (759,730 rows) | 7.67 s |
| `events` (`month` / `zstd` / `128 MB`) | 26 | 1,960,712,036 B (1.83 GiB) | 467.49 s | 21,952 B (16,351,581 rows) | 5.58 s |
| `events` (`month` / `snappy` / `128 MB`) | 30 | 2,788,085,063 B (2.60 GiB) | 458.90 s | 37,694 B (16,351,581 rows) | 3.51 s |
| `events` (`day` / `zstd` / `64 MB`) | 730 | 1,665,881,175 B (1.55 GiB) | 456.10 s | 666,960 B (16,034,761 rows) | 5.91 s |

Chosen layout and why:
- **`events`: `months(event_ts)` + `zstd` + `128 MB` target.** `months` keeps only `26` files (~75 MB each) and scans `21.4 KiB` of column-pruned data for the 90-day query (`5.58 s`), whereas `day` explodes to `730` small files (`~2.3 MB` each) and scans `30×` more Parquet/manifest bytes (`651.3 KiB`, `5.91 s`). `zstd` saves `789 MiB` (`-29.7%`) over `snappy` (`1.83 GiB` vs `2.60 GiB`) with almost identical write time (`467.5 s` vs `458.9 s`).
- **`order_lines`: `months(order_ts)` for historical data (`2024-10`–`2026-08`) + evolved `day(order_ts)` going forward (post-Stage F) + `zstd`.** Partitioning by `month` cut 90-day bytes scanned by `97.4%` (`5.70 MiB -> 151.8 KiB`) and query time from `7.68 s` to `2.71 s` vs. unpartitioned; `zstd` keeps the table at `66.5 MiB` (`-30%` vs `snappy`, `-59%` vs `uncompressed`).
- **Trade-offs:** `day` partitioning on 2 years of history creates `728–730` small files (~`104 KB` / file on `order_lines`), increasing Iceberg metadata/footer bytes scanned (`860 KB` vs `155 KB`) and write time (`22.9 s` vs `13.2 s`); therefore we keep historical months un-rewritten (ADR 005) and rely on `day(order_ts)` only for new/reprocessed data matching Adwoa's daily 90-day queries and Module 5B daily streaming writes.
- **Stage G4 Skew note:** Raw scan showed `84.3×` task skew (`505 ms` med vs `42.6 s` max) due to `33.7 KB` vs `31.9 MB` raw files (mitigated by `openCostInBytes=256 KiB` and monthly Iceberg compaction). On `customer_id`-keyed joins (reseller `100001` has `35,637` order lines and `163,862` events), Spark AQE (`skewJoin.enabled=true`) coalesced `200` shuffle tasks to `4` (`21.31 s` vs `23.82 s` with AQE off).

### 5. Maintenance effect

`pipeline.py maintain` runs `rewrite_data_files`, `expire_snapshots` (`retain_last => 5`), `remove_orphan_files` (`dry_run => true` first, then execute with `24 h` cutoff). Retention trade-off: keeping `5` snapshots + `365 DAYS` on audit tags (`pre_corrections`, `post_corrections`) costs minimal metadata (`rejects` + `order_lines` <10 MB old snapshots) while protecting against silent bad writes; dropping retention to `1` snapshot saves disk only after deletes/merges, at the cost of losing non-tagged rollback points.

Measured initial run (`lake.kk`, unscoped compaction, `71.8 s`, `4 CPUs / 6 GB`) and clean-rebuild run after scoping `order_lines` to the hot 90 days (`81.3 s`):

| Table | Files before / after | Bytes before / after | Snapshots before / after | Notes |
|---|---|---|---|---|
| `lake.kk.events` (initial) | `26` -> `26` | `1,960,668,874` -> `1,960,668,874` | `2` -> `2` | Monthly partitions already near target size; `orphan_dry_run = 0`. |
| `lake.kk.order_lines` (unscoped compaction) | `83` -> `728` | `69,829,230` -> `76,008,191` | `3` -> `4` | Rewrote `22` historical `month` files (~2.8 MB each) under new `day(order_ts)` spec into `667` small daily files (`+6.18 MB` footer/metadata bloat); `orphan_dry_run = 0`. |
| `lake.kk.rejects` (initial) | `4` -> `4` | `22,313,720` -> `22,313,720` | `4` -> `4` | `orphan_dry_run = 0`; tags & recent snapshots retained (`retain_last => 5`). |
| `lake.kk.events` (clean rebuild, scoped) | `26` -> `26` | `1,972,089,130` -> `1,972,089,130` | `1` -> `1` | `orphan_dry_run = 0`, `rewrite = 0 -> 0`. |
| `lake.kk.order_lines` (clean rebuild, hot-90d scoped) | `54` -> `54` | `72,000,642` -> `72,000,642` | `2` -> `2` | Historical `month` files preserved untouched (`0 -> 0` rewritten vs. `728`-file explosion); `pre_corrections` / `post_corrections` tags intact. |
| `lake.kk.rejects` (clean rebuild, scoped) | `4` -> `4` | `22,310,088` -> `22,310,088` | `2` -> `2` | `orphan_dry_run = 0`, `expire_deleted = 0`. |

- **Fix verified on clean rebuild:** Scoping `order_lines` compaction in `work/pipeline.py` to `where => "order_ts >= TIMESTAMP '2026-07-03 00:00:00'"` kept `order_lines` at `54` compact files (`72.0 MB`) instead of splitting historical `month(order_ts)` files into `667` daily files.

## Caveats

- **Cold vs. warm runs:** Single `month` measurements include `1` cold baseline (`179.5 s`) and `3` tuned runs (`109.0 s`, `117.9 s`, `98.0 s`, median `109.0 s`); `build` measurements (`818.3 s` initial cold, `814.6 s` clean rebuild, median `816.5 s`) confirm reproducible sub-14-minute full builds.
- **Triple-volume extrapolation (`3.0x`):** `tools/generate_history.py` caps `--scale` at `2.0`. All `3.0x` figures (~24–41 min `build`, ~14–15 min `report`, ~169–195 s `single_machine_promo.py`) are linear extrapolations from `1.0x` (`history`) and `2.0x` (`scale_200`) measurements assuming similar row/key distributions and no JVM/cgroup heap threshold cliff—full `build` on `4 CPUs / 6 GB` is at risk of missing the 20-minute SLA at `3.0x`.
- **Container pinning:** All Spark runs were bounded to `4 CPUs, 6 GB RAM, 0 swap` (`spark.driver.memory=4g`); all Pandas runs (`analyst_promo_report.py` and `single_machine_promo.py`) were bounded to `2 CPUs, 2 GB RAM, 0 swap`. Container limits in `docker-compose.yml` were never raised.
- **Unobserved Spark cache warming & host contention:** Measurements ran on one WSL2/Windows laptop (`i7-1165G7`); OS page cache state across consecutive runs accounts for part of the `98.0 s` vs `117.9 s` warm variance.
