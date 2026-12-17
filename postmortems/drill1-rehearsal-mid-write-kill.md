# Post-Mortem: Drill 1 Rehearsal — Mid-Write Job Kill & Runbook Recovery (`kk_dev`)

- **Date:** 2026-12-17
- **Severity:** Low (planned rehearsal in scratch namespace `lake.kk_dev`; production `lake.kk` untouched)
- **Status:** Rehearsed on dev (runbook §5 updated)
- **Evidence log:** `work/results/*_drill1_rehearsal.txt` (`2026-12-17 14:28 UTC` run)

---

## Summary

To test `runbooks/recovery.md` under a real mid-write process kill before instructor drills, a `pipeline.py build` job targeting scratch namespace `lake.kk_dev` (`/home/jovyan/data/dev`) was killed mid-execution with `pkill -9 -f pipeline.py` (~`37 s` after start). Iceberg's per-table commit atomicity preserved the prior clean snapshots with zero half-written data visible to readers; recovery succeeded in `77.5 s` with exact row reconciliation, while orphan cleanup dry-run exposed a runbook assumption mismatch around Iceberg's 24-hour minimum safety interval. Because the kill landed ~`37 s` into the run (before either table committed), this rehearsal confirmed per-table rollback atomicity, while the multi-table window between `events` commit and `order_lines` commit remains verified by design analysis rather than tripped in this specific kill.

---

## Timeline (UTC, from `lake.kk_dev.run_log` & `work/results/*_drill1_rehearsal.txt`)

- **14:28:38** — Baseline `build [ns=kk_dev]` started (`run_id = f352cf72`).
- **14:29:25** — `kk_dev.events` committed cleanly (`snapshot_id = 8180970139176228399`, `append`).
- **14:29:52** — `kk_dev.order_lines` committed cleanly (`snapshot_id = 6226699505433535456`, `append`).
- **14:29:54** — Baseline `f352cf72` logged `ok` (`84.3 s`).
- **14:30:22** — Second `build [ns=kk_dev]` started (`run_id = 821387e9`) overwriting existing tables.
- **14:30:59** — Killed `pipeline.py` mid-write (`pkill -9 -f "pipeline.py"`). `821387e9` left unclosed (`status = started`, `secs = NULL`) in `kk_dev.run_log`.
- **14:31:00–14:31:20** — Runbook inspection confirmed both `kk_dev.events` (`8180970139176228399`) and `kk_dev.order_lines` (`6226699505433535456`) still pointed to their intact baseline snapshots; `CALL lake.system.remove_orphan_files(..., older_than => TIMESTAMP '2026-12-17 14:30:59', dry_run => true)` threw `IllegalArgumentException: Cannot remove orphan files with an interval less than 24 hours`.
- **14:31:29** — Ran recovery `build [ns=kk_dev]` (`run_id = 094cff80`) per runbook §2.
- **14:32:39** — Recovery completed (`status = ok`, `77.5 s`): `events` `2,165,073 = 2,156,785 + 8,288`; `order_lines` `106,023 = 101,727 + 4,296`. Scratch `kk_dev` dropped cleanly afterward (`14:33:08`).

---

## Detection, Reader Visibility & Impact on Client Numbers

- **Detection:** Immediate via `SELECT * FROM lake.kk_dev.run_log ORDER BY at` showing `run_id = 821387e9` stuck in `started` with no `ok`/`failed` row and zero active `pipeline.py` processes in `ps aux`.
- **Could Adwoa see a half-written result?** **No.** Iceberg commits atomically per table: queries during and after the kill read clean baseline snapshots `8180970139176228399` and `6226699505433535456`. Because this ~`37 s` kill landed before `events` committed, it did not hit the window *between* `events` commit (~`47 s`) and `order_lines` commit (~`74 s`); as stated in `runbooks/recovery.md` §2, a kill inside that inter-table window would leave `events` on the new run while `order_lines` stayed on the old run until `build` is re-run.
- **Impact on Nana's numbers:** Zero (`dev` scratch namespace; production `lake.kk` untouched).

---

## What the Runbook Got Right and Wrong

- **Right:**
  - `run_log` (`started` with `NULL` seconds) pinpointed the killed run immediately.
  - `.snapshots` confirmed no partial commit landed, and re-running the identical idempotent `build` command recovered exact reconciled totals (`2,156,785` events, `101,727` order lines) on `dev`.
- **Wrong (fixed after rehearsal):**
  - Runbook §5 instructed operators to pass a timestamp *just after the crash* (`<time after crash>`) to `CALL lake.system.remove_orphan_files(...)` for immediate cleanup. Iceberg 1.11.0 rejects any SQL `older_than` interval shorter than **24 hours** (`IllegalArgumentException`). Uncommitted orphan files are ignored by readers anyway, so cleanup runs safely via `maintain()` after the 24-hour boundary (`ORPHAN_OLDER_THAN_HOURS = 24`).

---

## Contributing Factors & Follow-up Actions Taken

1. **Iceberg minimum orphan-retention interval (`24 h`):** Prevents accidental deletion of in-flight concurrent writers' files in SQL procedures.
2. **Action taken:** Updated [runbooks/recovery.md](../runbooks/recovery.md) §5 to specify `older_than >= 24h` in `remove_orphan_files` calls and explain that uncommitted files from a fresh crash remain harmless to readers until scheduled `maintain()` removes them after 24 hours.
3. **Production readiness:** Any live instructor Drill 1 or Drill 2 will receive its own dedicated post-mortem under `postmortems/` within 24 hours using these validated runbook steps.
