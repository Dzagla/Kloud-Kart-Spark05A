# Runtime and Layout Report

## Target

- **Full rebuild:** under 20 minutes on the pinned Spark container.
- **Single-month rebuild:** under 3 minutes on the pinned Spark container.
- **Triple volume (`3.0x`):** evaluate whether targets and limits hold using measured data up to the `2.0x` generator cap (not extrapolated as a fixed cluster cutover claim).

## Method

- **Host machine:** Intel Core i7-1165G7 @ 2.80GHz (4 cores / 8 logical processors), 31.7 GiB (34,024,464,384 bytes) RAM.
- **Spark container (`05a-spark-1`):** pinned to **4 CPUs, 6 GB RAM, 0 swap** (`memswap_limit: 6g`, `shm_size: 1g`), Spark 4.1.2 local mode + Iceberg 1.11.0. Limits **never raised**.
- **Laptop container (`pandas` profile):** pinned to **2 CPUs, 2 GB RAM, 0 swap** (`memswap_limit: 2g`). Limits **never raised**.
- **Raw input baseline (read-only, untouched):**
  - `dev` (`--scale 0.02`, `113M` `du -sh`): `clickstream` 9,198 files (`111M`, 81,314,303 B), `orders` 25 files (`2.3M`, 2,201,772 B), `corrections` 1 file (`8.0K`, 2,553 B), `reference` 2 files (`56K`, 38,558 B) — **9,226 files total**.
  - `history` (`--scale 1.0`, `2.1G` `du -sh`): `clickstream` 9,229 files (`2.0G`, 2,058,856,263 B), `orders` 25 files (`94M`, 97,958,096 B), `corrections` 1 file (`280K`, 139,041 B), `reference` 2 files (`56K`, 38,558 B) — **9,257 files total**.
- **What is timed:** End-to-end command duration recorded in `lake.kk.run_log`, `work/results/*.txt`, and Spark History Server (`http://localhost:18080`, archived in `work/results/*_spark_history_apps.json`), with all Jupyter kernels shut down before timed runs.
- **Runs:** Full `build` measured on 1 initial cold baseline (`818.3 s`) + 1 clean rebuild (`814.6 s`, median `816.5 s`, archived in `work/results/20261216_124910_build.txt`). `month 2026-09` measured on untuned baseline (`179.5 s`) and tuned post-rebuild rerun (`75.5 s`, archived in `work/results/20261217_112433_month_2026-09.txt`; earlier unarchived warm tuning runs noted below).
- **How to reproduce:** `docker compose exec -T spark spark-submit /home/jovyan/work/pipeline.py <command>`

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Full rebuild (`build`, `1.0x`, `4 CPUs / 6 GB`) | 2 | `816.5 s` (`13m 37s`) | — | `818.3 s` | **Yes** (`< 20 min`) |
| Single month (`month 2026-09`, tuned, `4 CPUs / 6 GB`, `20261217_112433_month_2026-09.txt`) | 1 (archived) | `75.5 s` (`1m 16s`) | — | `75.5 s` | **Yes** (`< 3 min`) |
| Single month (`month 2026-09`, untuned baseline) | 1 | `179.5 s` (`3m 00s`) | — | `179.5 s` | **Borderline** (`< 3 min`) |
| Triple volume (`3.0x`) | — | Not measured (`generate_history.py` caps at `2.0x`; `2.0x` `build` not run) | — | — | **Not measured directly** (see Caveats & ADR-001) |

### 1. Where and why the Pandas baseline fails

Machine: laptop container (`2 CPUs, 2 GB RAM, 0 swap`). Run outputs archived in `work/results/20261217_114*_baseline_*.txt` and `20261217_114*_single_machine_*.txt`.

| Engine / script | Scale (`--scale`) | Rows (events + order lines) | Outcome / exit code | Runtime | Evidence file |
|---|---|---:|---|---:|---|
| `analyst_promo_report.py` (as shipped) | `0.02` (`dev`) | 2,165,073 + 106,023 | `exit 0` (survived, `1.43 GiB` earlier peak) | `43 s` (`49.0 s` earlier) | `work/results/20261217_114152_baseline_dev.txt` |
| `analyst_promo_report.py` (as shipped) | `0.03` | 3,223,678 + ~159k | `exit 137` (OOM killed at `2.00 GiB` limit) | — (killed during read) | `work/results/20261217_114238_baseline_scale003.txt` |
| `analyst_promo_report.py` (as shipped) | `1.00` (`history`) | 107,923,388 + 5,310,290 | `exit 137` (OOM killed at `2.00 GiB` limit) | — (killed during read) | `work/results/20261217_114327_baseline_history.txt` |
| `single_machine_promo.py` (optimised) | `1.00` (`history`) | 107,923,388 + 5,310,290 | `exit 0` (survived inside `2 GB`) | `52.5 s` (`105.9 s` earlier) | `work/results/20261217_114358_single_machine_history.txt` |
| `single_machine_promo.py` (optimised) | `2.00` (`scale_200`) | ~215.1M + ~10.6M | `exit 0` (survived inside `2 GB`) | `98.1 s` (`137.4 s` earlier) | `work/results/20261217_114454_single_machine_scale200.txt` |

*(Earlier exploratory cgroup `memory.peak` observations: `analyst_promo_report.py` `dev=0.02` `1.43 GiB`, OOM `exit 137` at `0.03`/`0.04`/`0.05`/`0.06`/`0.10`/`1.00` hitting `2.00 GiB`; `single_machine_promo.py` `0.02` `120.1 MiB`, `0.20` `631.2 MiB`, `1.00` `1.82 GiB`, `2.00` `1.65 GiB`.)*

Largest scale `analyst_promo_report.py` survives: **`0.02`** (`dev`); it is OOM-killed (`exit 137`) from **`0.03`** (~3% of full history) while reading and concatenating `clickstream` (`pd.concat(frames)` + wide `object` string columns). The streaming, column-projected `work/single_machine_promo.py` runs both `1.0x` (`52.5 s`) and `2.0x` (`98.1 s`) inside `2 GB`, proving the Pandas OOM is an implementation memory bug for reporting—though it does not deliver Iceberg curated tables or reconciliation.

### 2. The same job in Spark

Machine: Spark container (`4 CPUs, 6 GB RAM, 0 swap`). Evidence archived in `work/results/20261217_112636_report.txt`, `20261217_113050_report.txt`, `20261217_113849_report.txt`, and `work/results/*_spark_history_apps.json`.

| Mode / Scale | Untuned baseline time | Tuned (`openCostInBytes=256 KiB`) time | Slowest stage & skew notes |
|---|---:|---:|---|
| `report --mode as-shipped` (`0.02`, `dev`) | `57.0 s` | — | Stage 4 (`292` tasks, `352 KB / 311 KB` shuffle, `0 B` spill, `247 ms` med vs `2,185 ms` max = `8.8×`) |
| `report --mode as-shipped` (`1.00`, `history`) | `297.0 s` (`304` tasks) | **`248.4 s`** (`20261217_112636_report.txt`) | Stage 5 (`597.8 s` exec, `3.18 MB` shuffle, `0 B` spill, `325 ms` med vs `25,286 ms` max = `77.8×` on `30` `31.9 MB` legacy vs `9,199` `33.7 KB` platform files) |
| `report --mode as-shipped` (`2.00`, `scale_200`) | `569.2 s` (`318` tasks) | **`474.2 s`** (`20261217_113050_report.txt`) | `5.84 MB` shuffle, `0 B` spill, `703 ms` med vs `33,781 ms` max (`48.1×`) untuned |
| `report --mode cleaned` (`1.00`, `lake.kk`) | `259.3 s` | **`179.9 s`** (`20261217_113849_report.txt`) | Stage 4 (`27` tasks on monthly Iceberg partitions, `0 B` spill, `18,770 ms` med vs `29,844 ms` max = **`1.6×`**) |

## Before / after

### 3. Tuning, one change at a time (keep the failures)

| # | Hypothesis (written before the change) | Change | Before | After | Held? |
|---|---|---|---|---|---|
| 1 | Persisting the routed DataFrame (`MEMORY_AND_DISK`) in `build_source` eliminates the 2nd & 3rd raw scans and the 2nd 8.17 GB `event_id` Window shuffle, cutting `build` time by ~30–40%. | Cache `routed` (`MEMORY_AND_DISK`) before writes and `n_raw` count. | `818.3 s` | **Failed** (`OOM` at `503 s` / 8m23s) | **No** (`DefaultCachedBatchSerializer` exhausted 4 GB heap on 107.9M string rows; reverted). |
| 2 | Lowering `spark.sql.shuffle.partitions` from `200` to `32` (8× our 4 CPUs) reduces shuffle task scheduling overhead without overflowing 4 GB heap. | Revert `.persist()` and set `spark.sql.shuffle.partitions = 32`. | `818.3 s` (`0 B` spill) | `1,136.6 s` (`30.0 GiB` mem / `7.9 GiB` disk spill) | **No** (`6.25×` larger sort partitions caused heavy disk spill; reverted to `200`). |
| 3 | Staging `routed` once to local scratch Parquet (`/tmp/kk_stage_*`) avoids re-scanning raw files without JVM cache OOM. | Write `routed` to `/tmp` Parquet, read `good`/`bad`/`n_raw`, then delete. | `818.3 s` | `987.8 s` | **No** (writing 107.9M wide rows to compressed Parquet cost more CPU than re-scanning raw files for the small `rejects` slice; reverted). |
| 4 | Pruning raw `ingest_date`, `year/month`, and `export_date` folders in `month(ym)` via `prune_era_groups()` avoids opening ~9,000 irrelevant files, cutting `month 2026-09` well below `180 s`. | Add `prune_era_groups()` in `build_source` when `not full` (after `check_drift`). | `179.5 s` (`month 2026-09`) | **`75.5 s`** (`20261217_112433_month_2026-09.txt`; earlier warm runs `98.0–117.9 s`, `2025-11` `78.7 s`, `2026-02` `81.6 s`) | **Yes** (`-57.9%` vs untuned `179.5 s`, reconciliation `delta = 0` verified). |
| 5 | Lowering `spark.sql.files.openCostInBytes` from `4 MiB` to `256 KiB` packs `9,199` tiny (`33.7 KB`) platform files into balanced tasks, cutting raw scan time. | Set `TUNING["spark.sql.files.openCostInBytes"] = "262144"`. | `297.0 s` (`report` `1.0x`) / `569.2 s` (`2.0x`) | `259.1 s` (`35` tasks) / **`248.4 s`** (`1.0x`), **`474.2 s`** (`2.0x`) | **Yes** (`-12.8%` to `-16.7%`; kept). |
| 6 | Replacing `BroadcastNestedLoopJoin` + double evaluation (`out.count()` then `createOrReplace()`) in `promo()` with a date-bucket equi-join (`ev_date == win_date`) and single scan cuts runtime from ~42 min to `< 3 min`. | Rewrite `promo()` to union promo/comp windows exploded by calendar date and collect `74` rows once. | `2,539.6 s` | **`51.9 s`** (`20261216_090856_promo.txt`) / **`147.5 s`** clean rebuild (`20261216_142329_promo.txt`) | **Yes** (`-94.2%` to `-98.0%`, `74` promos identical). |
| 7 | Testing `spark.sql.adaptive.enabled` (`true` vs `false`) on a `customer_id`-keyed join (including reseller `100001`: `163,862` events, `35,637` lines) avoids wasted empty shuffle tasks without spilling. | Compare `customer_id` join with AQE `true` vs `false` (`20261217_112036_layout_and_skew_evidence.txt`). | `AQE=false`: `13.08 s` (`200` shuffle tasks, `61.9 MB` read, `0 B` spill) | `AQE=true`: `14.95 s` (Stage 33 coalesced **`200 -> 4` tasks**, `60.7 MB` read, `0 B` spill) | **Yes** (coalesces `200 -> 4` tasks matching 4 cores with `0 B` spill; default AQE kept, + `F.broadcast(products)` handles `#1` SKU `10846` = `13.48%` of events). |

### 4. File-layout experiments

Re-measured and archived in `work/results/20261217_112036_layout_and_skew_evidence.txt` (`4 CPUs, 6 GB, no swap`) on full curated `order_lines` (`5,089,479` rows) and live `lake.kk.events` (`107,493,310` rows). Query: Adwoa's last-90-days (`2026-07-03`–`2026-10-01`) by day and category (plus `event_type` / `price_ghs` on `events`).

*Note on pruned bytes:* The table below reports **Iceberg pruned partition file bytes** (`sum(file_size_in_bytes)` of data files overlapping the 90-day filter) from `.files`, replacing earlier small column-only metadata metrics (`21.9 KB` / `155 KB`).

| Table & Layout (partition / codec / target size) | Total files | Bytes on disk | Write runtime | Pruned files & bytes scanned (90d window) | Query runtime | Source |
|---|---:|---:|---:|---|---:|---|
| `order_lines` (`none` / `zstd` / `128 MB`) | 14 | 71,718,519 B (68.4 MiB) | 10.77 s | 14 / **71,718,519 B (68.4 MiB)** (full scan) | 3.83 s | `20261217_112036_layout_and_skew_evidence.txt` |
| `order_lines` (`month` / `zstd` / `128 MB`) | 24 | 72,026,365 B (68.7 MiB) | 11.35 s | **3 / 10,426,773 B (9.94 MiB)** (`-85.5%`) | 1.86 s | `20261217_112036_layout_and_skew_evidence.txt` |
| `order_lines` (`month` / `snappy` / `128 MB`) | 24 | 100,789,899 B (96.1 MiB) | 9.78 s | 3 / 15,157,217 B (14.46 MiB) (`+45.4%` vs zstd) | 1.69 s | `20261217_112036_layout_and_skew_evidence.txt` |
| `order_lines` (`month` / `uncompressed` / `128 MB`) | 24 | 162,727,618 B (155.2 MiB) | 9.80 s | 3 / 26,291,342 B (25.07 MiB) (`2.52×` vs zstd) | 3.28 s | `20261217_112036_layout_and_skew_evidence.txt` |
| `order_lines` (`day` / `zstd` / `64 MB`) | 728 | 75,781,684 B (72.3 MiB) | 18.48 s | 90 / 11,344,945 B (10.82 MiB) (`30×` files) | 2.26 s | `20261217_112036_layout_and_skew_evidence.txt` |
| `order_lines` (`day` / `zstd` / `64 MB` + local sort) | 728 | 72,694,719 B (69.3 MiB) | 17.33 s | 90 / 10,880,039 B (10.38 MiB) (`90` files) | 1.50 s | `20261217_112036_layout_and_skew_evidence.txt` |
| `lake.kk.events` (`month` / `zstd` / `128 MB`, live) | 26 | 1,972,089,130 B (1.84 GiB) | (part of `build`) | **3 / 301,588,336 B (287.6 MiB)** (`-84.7%` vs 1.84 GiB) | 4.79 s | `20261217_112036_layout_and_skew_evidence.txt` |

*(Earlier unarchived `kk_layout` `events` comparison runs tested `month/snappy/128MB` (`30` files, `2.60 GiB`, `458.9 s` write) and `day/zstd/64MB` (`730` files, `1.55 GiB`, `456.1 s` write).)*

Chosen layout and why:
- **`events`: `months(event_ts)` + `zstd` + `128 MB` target.** Keeps only `26` files (`~75 MB` average), pruning Adwoa's 90-day query from `1.84 GiB` down to **`3` files (`287.6 MiB`, `4.79 s`)** without generating `730` tiny files.
- **`order_lines`: `months(order_ts)` for historical partitions (`2024-10`–`2026-08`) + evolved `day(order_ts)` forward (ADR-005) + `zstd`.** Monthly `zstd` prunes 90-day reads by **`85.5%`** (`71.72 MB -> 10.43 MB`, `3` files, `1.86 s`) and saves `28.8 MB` vs `snappy`, while evolving forward partitions to `day(order_ts)` supports Module 5B daily streaming upserts without shattering historical months into `728` small files (`90` files in 90 days = `11.34 MB`).

### 5. Maintenance effect

`pipeline.py maintain` runs `rewrite_data_files`, `expire_snapshots` (`retain_last => 5`), and `remove_orphan_files` (`dry_run => true` first, then execute with `24 h` cutoff). Retention trade-off: retaining `5` snapshots + `365 DAYS` audit tags (`pre_corrections`, `post_corrections`) safeguards rollback and Finance audits at low metadata cost; lowering `retain_last` to `1` only reclaims deleted data slightly sooner at the expense of losing non-tagged rollback points.

| Table | Files before / after | Bytes before / after | Snapshots before / after | Notes |
|---|---|---|---|---|
| `lake.kk.events` (initial unscoped, `2026-12-16 09:51`) | `26` -> `26` | `1,960,668,874` -> `1,960,668,874` | `2` -> `2` | `orphan_dry_run = 0` (`20261216_095104_maintain.txt`). |
| `lake.kk.order_lines` (initial unscoped compaction) | `83` -> `728` | `69,829,230` -> `76,008,191` | `3` -> `4` | Rewrote `22` historical `month` files under `day` spec into `667` small daily files (`+6.18 MB` bloat); triggered hot-90d scope fix. |
| `lake.kk.rejects` (initial unscoped) | `4` -> `4` | `22,313,720` -> `22,313,720` | `4` -> `4` | `orphan_dry_run = 0`. |
| `lake.kk.events` (clean rebuild, scoped `20261216_142609_maintain.txt`) | `26` -> `26` | `1,972,089,130` -> `1,972,089,130` | `1` -> `1` | `orphan_dry_run = 0`, `rewrite = 0 -> 0`. |
| `lake.kk.order_lines` (clean rebuild, hot-90d scoped) | `54` -> `54` | `72,000,642` -> `72,000,642` | `2` -> `2` | Historical `month` files preserved untouched (`0 -> 0` rewritten vs. `728`-file explosion); audit tags intact (`20261216_142751_verify.txt`). |
| `lake.kk.rejects` (clean rebuild, scoped) | `4` -> `4` | `22,310,088` -> `22,310,088` | `2` -> `2` | `orphan_dry_run = 0`. |

## Caveats

- **What failed/intermediate `work/results/` runs show:** `20261216_102246_verify.txt` failed (`11.1 s`) on a column name typo (`_reject_reason` vs `reason`), fixed in `20261216_102636_verify.txt` and `20261216_142751_verify.txt`; `20261216_130314_corrections.txt` exited `status: failed` (`33.0 s`) in the post-merge print query *after* the merge and tags committed cleanly (confirmed in `20261216_142751_verify.txt` and [postmortems/2026-12-16-corrections-failure.md](postmortems/2026-12-16-corrections-failure.md)).
- **`3.0x` is not directly testable:** `generate_history.py` caps `--scale` at `2.0`, and `build` was not run at `2.0x`. Single-month `month` reruns scale with monthly volume (`75.5 s` for `2026-09`) rather than multi-year totals, and a bigger single machine was not tested under pinned container rules (`4 CPUs / 6 GB` Spark, `2 CPUs / 2 GB` Pandas).
- **Container pinning & OS page cache:** Limits in `docker-compose.yml` were never raised; warm OS page cache accounts for runtime variance between initial runs and subsequent repeats (`105.9 s -> 52.5 s` on `single_machine_promo.py`, `109.0 s -> 75.5 s` on `month 2026-09`).
