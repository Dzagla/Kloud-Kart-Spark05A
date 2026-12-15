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
- **Runs:** median of N warm runs plus 1 cold run (after container restart) — TODO: fill N once Stage G runs complete.
- **How to reproduce:** `docker compose exec spark spark-submit /home/jovyan/work/pipeline.py <command>`

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild (`build`, 1.0x) | TODO | TODO | TODO | TODO | TODO (< 20 min) |
| Single month (`month YYYY-MM`, 1.0x) | TODO | TODO | TODO | TODO | TODO (< 3 min) |
| Triple volume (extrapolated from `2.0x`) | TODO | TODO | TODO | TODO | TODO |

### 1. Where and why the Pandas baseline fails

Machine: laptop container (`2 CPUs, 2 GB RAM, 0 swap`).

| Scale (`--scale`) | Rows | Peak memory (`docker stats`) | Outcome / exit code | Time |
|---|---|---|---|---|
| TODO | TODO | TODO | TODO | TODO |

Largest scale that survives: TODO. What the failure proves, and what it does not: TODO.

### 2. The same job in Spark

Machine: Spark container (`4 CPUs, 6 GB RAM, 0 swap`).

| Scale | Time | Slowest stage | Shuffle read/write | Spill | Task skew (median vs max) |
|---|---|---|---|---|---|
| TODO | TODO | TODO | TODO | TODO | TODO |

Evidence: TODO (history-server stage details).

## Before / after

### 3. Tuning, one change at a time (keep the failures)

| # | Hypothesis (written before the change) | Change | Before | After | Held? |
|---|---|---|---|---|---|
| 1 | TODO | TODO | TODO | TODO | TODO |

### 4. File-layout experiments

| Layout (file size / compression / partitioning) | File count | Bytes on disk | Bytes scanned (query: last 90 days by category) | Runtime |
|---|---|---|---|---|
| TODO | TODO | TODO | TODO | TODO |

Chosen layout and why: TODO. Trade-offs: TODO.

### 5. Maintenance effect

| Table | Files before / after | Bytes before / after | Snapshots before / after |
|---|---|---|---|
| TODO | TODO | TODO | TODO |

## Caveats

- TODO (cold vs warm cache effects, triple-volume extrapolation assumptions, container memory/CPU pinning).
