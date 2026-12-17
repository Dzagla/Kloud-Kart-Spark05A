# Recovery runbook (05A)

For a teammate on call who has never seen this code. Run all commands inside the Spark container (`docker compose exec spark ...`) from `/home/jovyan/work`.

- **Catalog / namespace:** `lake.kk` (use `--ns kk_dev` and `--data /home/jovyan/data/dev` when rehearsing on dev).
- **Tables:** `lake.kk.events`, `lake.kk.order_lines`, `lake.kk.rejects`, `lake.kk.run_log`, `lake.kk.promo_performance`.
- **SQL runner:** `/usr/local/spark/bin/spark-sql -e "..."` (or PySpark via `/usr/local/spark/bin/spark-submit`).

---

## 1. Did the last run finish?

Check the run log first:

```sql
SELECT run_id, command, status, at, round(seconds, 1) AS secs
FROM lake.kk.run_log
ORDER BY at DESC
LIMIT 10;
```

- **`started` followed by `ok` (same `run_id`):** Finished cleanly.
- **`started` with no later `ok` or `failed` (and no active `pipeline.py` process in `ps aux`):** The job was killed mid-run. Go to **Section 2**.
- **`failed`:** The job hit an exception (for example `SCHEMA DRIFT` or `RECONCILIATION FAILED`). Read the error output first:
  - If `SCHEMA DRIFT`: go to **Section 6** before re-running.
  - Otherwise fix the underlying cause, then go to **Section 2**.

**What a healthy run looks like:**
- Untuned full `build` (`history`, 107.9M events + 5.31M order lines): **~13–14 minutes** (`818.3 s` baseline) with reconciliation output `events: 107,923,388 = 107,493,310 + 430,078` and `order_lines: 5,310,290 = 5,089,479 + 220,811`.
- Single-month rerun (`month YYYY-MM`): **< 3 minutes** (target); on `dev`, ~38–52 s.
- **When to treat as stuck:** Check `ps aux | grep pipeline.py`, the live Spark UI (`http://localhost:4040/api/v1/applications`, or `4041` for a second session), and completed jobs in the Spark History Server (`http://localhost:18080`). If no Spark stage/task has advanced for **> 10 minutes** or memory is thrashing in `docker stats`, treat the job as hung.

---

## 2. Recover from a failed or killed run

1. **Confirm no writer is still running** before touching anything:
   ```bash
   ps aux | grep pipeline.py
   ```
   Do **not** start another write while a job is still alive.
2. **Identify which command/month was running** from the latest unclosed `started` row in `lake.kk.run_log` (`command` column shows `build`, `month 2025-03`, `corrections`, etc.) and confirm with container logs if available.
3. **Inspect snapshot state on all three tables** (`events`, `order_lines`, `rejects`):
   ```sql
   SELECT committed_at, snapshot_id, operation, summary['changed-partition-count'] AS parts, summary['added-records'] AS added
   FROM lake.kk.events.snapshots ORDER BY committed_at DESC LIMIT 5;

   SELECT committed_at, snapshot_id, operation, summary['changed-partition-count'] AS parts, summary['added-records'] AS added
   FROM lake.kk.order_lines.snapshots ORDER BY committed_at DESC LIMIT 5;

   SELECT committed_at, snapshot_id, operation, summary['added-records'] AS added
   FROM lake.kk.rejects.snapshots ORDER BY committed_at DESC LIMIT 5;

   SELECT * FROM lake.kk.order_lines.history ORDER BY made_current_at DESC LIMIT 5;
   ```
   - Iceberg commits are **atomic per table**: a reader never sees a half-written file or partial commit inside one table.
   - **Cross-table window:** `events`, `order_lines`, and `rejects` commit separately (`events` -> `rejects(events)` -> `order_lines` -> `rejects(order_lines)`). If the job died between commits, `events` (or `rejects`) may have a newer `committed_at` than `order_lines`, so a reader between commits could see one table at the new run and the other at the previous run.
4. **Re-run the exact failed scope** (`month YYYY-MM` or `build`). Both `build` and `month` use `overwrite(cond)` and are safe and idempotent to repeat:
   ```bash
   spark-submit /home/jovyan/work/pipeline.py month YYYY-MM
   ```
   *(Or `spark-submit /home/jovyan/work/pipeline.py build` if a full rebuild died.)*
5. **Verify reconciliation** in stdout (`raw = curated + rejected` for both `events` and `order_lines`) and confirm a new `ok` row in `lake.kk.run_log`.
6. **Clean up uncommitted orphan files** left by the killed attempt (**Section 5**).

---

## 3. Re-run one month safely

`month YYYY-MM` replaces only rows whose normalized timestamp falls inside `[YYYY-MM-01, next_month-01)` in `events`, `order_lines`, and `rejects` (`src = ...`). All other months are untouched.

```bash
spark-submit /home/jovyan/work/pipeline.py month 2025-03
```

Confirm after completion:
1. Check `run_log` shows `ok` and `raw = curated + rejected` balanced.
2. **CRITICAL — Re-apply Finance corrections (and `promo`):** `month YYYY-MM` replaces `[YYYY-MM-01, next_month-01)` directly from the raw exports, which **silently reverts** any Finance corrections applied to lines in that month (`correction_reason` and `discount_ghs` fixes). After any `month YYYY-MM` rerun (and after any `build`), you **must** re-run:
   ```bash
   spark-submit /home/jovyan/work/pipeline.py corrections
   spark-submit /home/jovyan/work/pipeline.py promo
   ```
   **Warning on tag preservation (`pre_corrections` validity rule):** **`pre_corrections` is valid only after a full `build` (`build -> evolve -> corrections -> promo`).** Do **not** run `corrections` twice back-to-back without rebuilding first: `pipeline.py` aborts if the table is still sitting at `post_corrections`, and if a partial `month YYYY-MM` rerun ran in between, the table holds a half-corrected mix (uncorrected in the reprocessed month, corrected in untouched months) so `pipeline.py` intentionally keeps any existing `pre_corrections` tag rather than tagging a mixed snapshot. Whenever you need a clean pre-vs-post baseline across all months, run the full sequence: `build` -> `evolve` -> `corrections` -> `promo`.
3. Confirm monthly counts look sane and only 1 partition changed in `.snapshots`:
   ```sql
   SELECT date_format(order_ts, 'yyyy-MM') AS m, count(*) AS rows
   FROM lake.kk.order_lines
   GROUP BY 1 ORDER BY 1;

   SELECT committed_at, snapshot_id, operation, summary['changed-partition-count'] AS changed_parts
   FROM lake.kk.order_lines.snapshots ORDER BY committed_at DESC LIMIT 3;
   ```

---

## 4. Roll a table back to a known-good version

Use **rollback** when a *committed* write introduced wrong logic/data (e.g., bad `corrections` merge or bad `build`), **not** when a job simply crashed mid-write (for a crash mid-write, Iceberg is already at the last good snapshot, so re-running the month in Section 2/3 is faster and keeps tables aligned).

```sql
-- 1. Check current snapshot and candidate history
SELECT snapshot_id FROM lake.kk.order_lines.refs WHERE name = 'main';
SELECT committed_at, snapshot_id, operation FROM lake.kk.order_lines.snapshots ORDER BY committed_at DESC LIMIT 10;

-- 2. Inspect candidate count before rolling back
SELECT count(*) FROM lake.kk.order_lines VERSION AS OF <snapshot_id>;

-- 3. Roll back (only works to an ancestor of the current snapshot)
CALL lake.system.rollback_to_snapshot('kk.order_lines', <snapshot_id>);

-- If you need to switch to a non-ancestor snapshot (e.g. undo a rollback), use:
CALL lake.system.set_current_snapshot('kk.order_lines', <snapshot_id>);
```

Named tags that survive snapshot expiry (`maintain`): `pre_corrections` and `post_corrections` (`VERSION AS OF 'pre_corrections'`).

**Cross-table warning:** Rolling back `order_lines` does **not** roll back `events`, `rejects`, or `promo_performance`. If the bad commit also wrote `events` or `rejects`, roll those back to their matching pre-incident snapshots too, and re-run `promo` if `promo_performance` was derived from the rolled-back state.

---

## 5. Clean up leftovers

Uncommitted Parquet files from a killed write are orphans. **Never** run `remove_orphan_files` while any job is writing to the table. Always run `dry_run => true` first.

**Important Iceberg 24-hour safety guard (confirmed in rehearsal):** Iceberg's `remove_orphan_files` SQL procedure rejects any `older_than` interval less than **24 hours** ago (`IllegalArgumentException: Cannot remove orphan files with an interval less than 24 hours`), while its default without `older_than` is 3 days. Because Iceberg snapshots ignore uncommitted orphan files, leaving a fresh crash's orphans untouched for 24 hours is completely safe for readers—clean them after 24 hours with a cutoff `<= now - 24h` (as `pipeline.py maintain` does automatically via `ORPHAN_OLDER_THAN_HOURS = 24`).

```sql
-- Step 1: Dry run first with a timestamp at least 24 hours in the past
CALL lake.system.remove_orphan_files(
  table => 'kk.events',
  older_than => TIMESTAMP '<YYYY-MM-DD HH:MM:SS (>= 24h ago)>',
  dry_run => true
);

CALL lake.system.remove_orphan_files(
  table => 'kk.order_lines',
  older_than => TIMESTAMP '<YYYY-MM-DD HH:MM:SS (>= 24h ago)>',
  dry_run => true
);

-- Step 2: Only if dry_run lists uncommitted leftovers (never live data files), delete them
CALL lake.system.remove_orphan_files(
  table => 'kk.events',
  older_than => TIMESTAMP '<same timestamp >= 24h ago>'
);
```

*(If a full-rebuild scratch or temporary staging cleanup is ever urgent before 24 hours, only use the Iceberg Java Action API after verifying zero active jobs with `ps aux`; never delete active warehouse directories manually.)*

---

## 6. A new export looks different (columns or types changed)

`pipeline.py` runs `check_drift()` before reading Spark DataFrames and stops with `SCHEMA DRIFT ... Nothing was written.`

1. **Who decides:** The **Data Engineer on call** investigates the new file's PyArrow footer (`pq.read_schema(...)`) and escalates to the **Platform / Data Owner** (for `clickstream`/`orders`) or **Finance/Marketing** (for CSVs) before modifying schemas. Never bypass `check_drift` or let mismatched columns silently read as `NULL`.
2. **What to check first:**
   - Which file(s) triggered the mismatch (`missing`, `unexpected`, or `type mismatch`).
   - Compare sample rows and null rates against the previous export era.
   - Determine whether it is a **legitimate new era** (adapt `pipeline.py` with a new era `StructType` + explicit normalization + ADR update) or a **broken export** (record the offending file path as quarantined/refused without moving raw files, notify the upstream producer, and re-run only after a clean export arrives).
3. **Prove no wrong numbers went through:**
   - Check `lake.kk.run_log` shows `failed` (not `ok`) for the drifted run.
   - Confirm `SELECT max(committed_at) FROM lake.kk.events.snapshots` and `lake.kk.order_lines.snapshots` did **not** advance after the failed run.

---

## 7. Who looks at `rejects`, and when?

- **Owner:** **Data Engineer on call** after every scheduled run, and **Analytics (Adwoa)** before publishing quarterly/promo reports.
- **Check query:**
  ```sql
  SELECT src, reason, date_format(ts, 'yyyy-MM') AS ym, count(*) AS rejected_rows
  FROM lake.kk.rejects
  GROUP BY 1, 2, 3
  ORDER BY 3 DESC, 4 DESC;
  ```
- **Alert thresholds:**
  - Any `missing_key`, `negative_price`, `non_positive_qty`, or `invalid_discount` row (`> 0` rows): **investigate immediately** (expected `0` under healthy exports).
  - `out_of_range_ts`: expected only at boundary cutoffs (`2024-09`, `2026-10`); **> 0.1%** of a month's rows triggers an upstream clock/export check.
  - `duplicate`: expected only on known re-exports (`2025-11` orders ~220.8k, `2026-02` events ~429.5k); **> 1%** unexpected duplicates in any other month triggers an ingestion check.
