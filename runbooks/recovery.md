# Recovery runbook (05A)

For a teammate on call who has never seen this code. Write it calm, test it cold, fix it after every drill.

Run commands inside the Spark container, in the folder holding `pipeline.py`.
Tables: `lake.kk.events`, `lake.kk.order_lines`, `lake.kk.rejects`, `lake.kk.run_log`.

## 1. Did the last run finish?

```sql
SELECT run_id, command, status, at, seconds FROM lake.kk.run_log ORDER BY at DESC LIMIT 10;
```
- `started` then `ok` with the same `run_id`: finished.
- `started` with no later row for that `run_id`: it was killed. Go to section 2.
- `failed`: it stopped on an error. Read the message, fix the cause, then section 2.

TODO (yours): what does a healthy run look like in the logs and counts? What is the normal runtime, and when is it "stuck"?

## 2. Recover from a failed or killed run

1. Do **not** start anything else writing to these tables.
2. See what state the tables were left in:
   ```sql
   SELECT committed_at, snapshot_id, operation, summary FROM lake.kk.order_lines.snapshots ORDER BY committed_at DESC LIMIT 5;
   SELECT * FROM lake.kk.order_lines.history ORDER BY made_current_at DESC LIMIT 5;
   ```
   A write either committed (a new snapshot) or it didn't. There is no half-written table.
3. `events` and `order_lines` are committed separately. Compare the latest snapshot time on each, and on `rejects`. If the run died between them, one table is ahead of the other.
4. Re-run the affected scope. It is safe to repeat: `python pipeline.py month YYYY-MM` (or `build`).
5. Check the log line `raw = curated + rejected` for every source.
6. Clean up what the failed run left behind (section 5).

TODO (yours): how do you know which month the killed run was on? Where do you look?

## 3. Re-run one month safely

`python pipeline.py month 2025-03` replaces only that month's rows in each table (and its rows in `rejects`). Other months are untouched. Confirm afterwards:
```sql
SELECT date_format(order_ts,'yyyy-MM') m, count(*) FROM lake.kk.order_lines GROUP BY 1 ORDER BY 1;
```
(adjust the column name to your schema)

## 4. Roll a table back to a known-good version

```sql
-- what is current, and what are the candidates?
SELECT snapshot_id FROM lake.kk.order_lines.refs WHERE name = 'main';
SELECT committed_at, snapshot_id, operation FROM lake.kk.order_lines.snapshots ORDER BY committed_at;

-- look before you leap: run your check query against the candidate
SELECT count(*) FROM lake.kk.order_lines VERSION AS OF <snapshot_id>;

-- roll back
CALL lake.system.rollback_to_snapshot('kk.order_lines', <snapshot_id>);
```
Named versions that survive maintenance: tags `pre_corrections` and `post_corrections` (`VERSION AS OF 'pre_corrections'`).

TODO (yours): when is rollback the right move, and when is re-running the month better? What does rolling back one table do to the other table?

## 5. Clean up leftovers

Uncommitted data files from a killed write are "orphans". Look first, delete second:
```sql
CALL lake.system.remove_orphan_files(table => 'kk.order_lines', older_than => TIMESTAMP '<a time safely before the failed run>', dry_run => true);
-- if the list contains only the failed run's files:
CALL lake.system.remove_orphan_files(table => 'kk.order_lines', older_than => TIMESTAMP '<same time>');
```
Never run it while a job is writing: it could delete files that are not yet committed.

## 6. A new export looks different (columns changed)

`pipeline.py` stops with `SCHEMA DRIFT ... Nothing was written.` TODO (yours): who decides whether to adapt the schema or quarantine the file, what do you check first, and how do you prove no wrong numbers went through?

## 7. Who looks at `rejects`, and when?

TODO (yours): a rejects table nobody reads is a slower way to lose rows. Name the person, the check and the threshold.
