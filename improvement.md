# Improvement beyond the brief: Automated Post-Run Reconciliation and Contract Gate (`verify`)

## The problem it solves

Two failure modes from this project are silent unless explicitly checked across tables after every run:
1. **Cross-table partial commits & unclosed runs:** Spark/Iceberg commits are atomic *per table*, not across `events`, `order_lines`, and `rejects`. A job killed mid-run leaves an unclosed `'started'` row in `lake.kk.run_log` while `events` shows the new run and `order_lines` still holds old snapshots.
2. **Reconciliation drift & Module 5B contract violations:** Adwoa needs confidence that Finance's corrections, `promo_performance` row counts, and `raw = curated + rejected` balances stayed exact across maintenance/evolutions, while Module 5B's upcoming streaming job requires a strictly unique primary key contract (`event_id` on `events` and `(order_id, line_no)` on `order_lines`) to perform safe duplicate-free upserts.

## What I built

Added a dedicated **`verify` subcommand** to [work/pipeline.py](file:///c:/Users/DonatusZagla/Desktop/NSS/DE05/Labs/05A/work/pipeline.py) (`spark-submit /home/jovyan/work/pipeline.py verify`) that acts as a non-destructive read-only release gate after any `build`, `month`, `corrections`, `promo`, or `maintain` run, and automatically saves an audit log to `work/results/`. In one pass it validates:
1. **`run_log` completeness:** Fails loudly if any `'started'` row lacks a matching `'ok'` or `'failed'` row.
2. **Independent footer reconciliation:** Reads `num_rows` directly from all `9,254` raw Parquet file footers via `pyarrow.parquet` (bypassing Spark raw re-scans) and asserts `raw_rows == curated_rows + rejected_rows` (`delta == 0`) with zero `NULL` reject reasons.
3. **Module 5B primary-key contract:** Verifies `count(*) == count(DISTINCT key)` across all `107,493,310` `events` (`event_id`) and `5,089,479` `order_lines` (`(order_id, line_no)`).
4. **Governance & promo checks:** Confirms `pre_corrections` / `post_corrections` audit tags exist in `order_lines.refs` and `promo_performance` has `74` unique `promo_code` rows.

Observed execution on clean-rebuilt `lake.kk` (`4 CPUs / 6 GB`, `0` swap):
- Completed in **`288.7 s`** (`289.3 s` logged, vs. `144.8 s` prior to adding the time-travel tag query) with **`[verify] ALL CHECKS PASSED`** (`0` unclosed runs, `0` NULL reasons, `events` `107,923,388 = 107,493,310 + 430,078`, `order_lines` `5,310,290 = 5,089,479 + 220,811`, `0` duplicate keys, `pre_corrections` `113,329,123.69` vs `post_corrections` `113,676,706.20` discounts, `74` unique promos).

## What it is worth to Kloud Kart

- **To Nana & Finance:** Replaces verbal trust with a single repeatable audit sign-off confirming zero dropped sales, zero double-counted promos, and preserved audit tags before numbers are presented.
- **To Ops & Module 5B:** Catches mid-write table divergence automatically and proves `event_id` and `(order_id, line_no)` are collision-free merge keys ready for downstream streaming ingestion without scanning raw exports through Spark executors.

## What it cost

- Adds `288.7 s` (~4.8 minutes) of read-only compute on `4 CPUs / 6 GB` when invoked after a full batch cycle (scanning `count(DISTINCT event_id)` over `107.49M` rows plus pre/post time-travel snapshots on `order_lines`). Because it runs as an explicit subcommand rather than inside `month YYYY-MM`, single-month rebuilds stay under the `< 3 min` SLA (`109.0 s`), and `verify` can be run selectively at release time or chained after nightly builds.
