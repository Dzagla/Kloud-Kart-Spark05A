# Post-Mortem: Corrections Step Failures During Migration & Clean Rebuild

- **Date:** 2026-12-16
- **Severity:** Low (resolved before release; zero impact on final client numbers)
- **Status:** Resolved
- **Systems affected:** `pipeline.py corrections`, `lake.kk.order_lines`, `lake.kk.run_log`

---

## Summary

Two separate failures occurred on `pipeline.py corrections` before the clean rebuild completed:
1. On **2026-12-15 14:40 UTC**, the first production `corrections` run failed inside Spark Catalyst planning (`SPARK-54873`: `AssertionError: No plan for TableReference lake.kk.order_lines`) before `MERGE INTO` executed; no rows or tags were written.
2. On **2026-12-16 13:03 UTC** (during clean rebuild), `corrections` **successfully merged all `1,884` Finance rows and created both `pre_corrections` and `post_corrections` tags**, then exited `status: failed` (`AnalysisException`) inside the trailing verification `SELECT` statement because `pre_corrections` pointed to the pre-`evolve` snapshot whose schema did not yet include `correction_reason`.

---

## Timeline (from `lake.kk.run_log` and `work/results/`)

- **2026-12-15 14:40:08** — Initial `pipeline.py corrections` started (`lake.kk.run_log`).
- **2026-12-15 14:40:40** — Failed in `24.7 s` (`Py4JJavaError`: Spark 4.1 Catalyst `No plan for TableReference` when `MERGE INTO` referenced temp view `corr` derived from `lake.kk.order_lines`). Target table untouched.
- **2026-12-16 09:07:34** — Replaced `corr` temp view with single-partition Iceberg staging table (`lake.kk._corr_stage`); re-ran `corrections`, which succeeded in `33.9 s`.
- **2026-12-16 12:49:10** — Clean rebuild (`DROP NAMESPACE` + `build`) completed in `814.6 s` (`status: ok`, `work/results/20261216_124910_build.txt`).
- **2026-12-16 13:02:54** — Metadata-only `evolve` completed in `14.1 s` (`status: ok`, `work/results/20261216_130254_evolve.txt`).
- **2026-12-16 13:03:14** — Clean-rebuild `corrections` started (`work/results/20261216_130314_corrections.txt`). `MERGE INTO` updated `1,884` matched rows and tagged `pre_corrections` (`4591849114658534525`) and `post_corrections` (`546252519181409862`).
- **2026-12-16 13:03:47** — Process exited `status: failed` (`33.0 s`) with `AnalysisException` in `cmp_df` when `UNION ALL` referenced `correction_reason` on `VERSION AS OF 'pre_corrections'`.
- **2026-12-16 14:01–14:27** — Patched `cmp_df` to inspect `correction_reason` only on `post_corrections`; avoided re-running `corrections` so `pre_corrections` remained on the true pre-merge snapshot; ran `promo` (`147.5 s`), `maintain` (`81.3 s`), and `verify` (`288.7 s`, `ALL CHECKS PASSED`, `work/results/20261216_142751_verify.txt`).

---

## Detection & Impact on Nana's Numbers

- **Detection:** Caught immediately from console traceback, `work/results/20261216_130314_corrections.txt` (`status: failed`), and `lake.kk.run_log`.
- **Effect on client numbers:** **None in final release.** Because `MERGE INTO` and both Iceberg `CREATE OR REPLACE TAG` statements committed inside the `try/finally` block before `cmp_df` ran, `lake.kk.order_lines` already contained the exact `+347,582.51 GHS` discount adjustment (`113,329,123.69 -> 113,676,706.20 GHS`) verified in `20261216_142751_verify.txt`.
- **Why not re-running `corrections` mattered:** Re-running `corrections` after a partial failure where `MERGE INTO` already committed would have moved `pre_corrections` onto the *already-corrected* `current_snapshot`, erasing the auditor's clean baseline.

---

## What the Runbook Got Right and Wrong

- **Right:** Section 1 (`Did the last run finish?`) caught the `failed` status via `run_log`, and inspecting `.refs` / log snapshot IDs confirmed the merge commit had already landed cleanly before acting.
- **Wrong / Missing:** `runbooks/recovery.md` did not warn that:
  1. Re-running `month YYYY-MM` overwrites that month from raw exports and silently reverts Finance's corrections for that month unless `corrections` is re-run.
  2. `pre_corrections` is only clean and valid after a full `build` (`build -> evolve -> corrections -> promo`)—re-running `corrections` after a partial `month` rerun without `build` would see a half-corrected snapshot unless the pipeline refuses to move `pre_corrections`.

---

## Contributing Factors

1. **Spark 4.1.2 / Catalyst regression (`SPARK-54873`):** Merging from a temporary view whose logical plan touched the target table triggered an internal `TableReference` planner failure.
2. **Metadata-only schema evolution vs. snapshot time travel:** `evolve` alters table metadata without creating a new snapshot, so `pre_corrections` pinned to the prior `build` snapshot retained the 14-column pre-`evolve` schema rather than `correction_reason`.

---

## Follow-up Actions Taken

1. **Pipeline staging fix:** Materialized deduplicated corrections (`1,889` rows) into short-lived `_corr_stage` with deterministic cleanup in `finally`.
2. **Time-travel audit fix:** Restricted `correction_reason` inspection to `post_corrections` and added tag discount verification inside `pipeline.py verify`.
3. **Runbook update:** Updated `runbooks/recovery.md` §3 with explicit guidance on `month` reverting corrections and guarding against double-running `corrections`.
4. **Incident readiness note:** This file covers the observed `corrections` failures during build/rebuild. Any instructor-triggered **Drill 1** (mid-write kill) or **Drill 2** (export column change) will be recorded in a separate file under `postmortems/` within 24 hours of execution.
