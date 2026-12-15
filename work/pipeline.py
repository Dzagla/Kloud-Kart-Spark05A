"""
Kloud Kart 05A: the whole pipeline, in ONE file.

Run inside the Spark container, from the folder holding this file:
    python pipeline.py build              # full rebuild (events + order lines)
    python pipeline.py month 2025-03      # reprocess ONE month, nothing else touched
    python pipeline.py corrections        # merge Finance's corrections
    python pipeline.py evolve             # mid-lab change: new column + new partition layout
    python pipeline.py promo              # promotion-performance table
    python pipeline.py maintain           # compaction, snapshot expiry, orphan clean-up

Every command writes a started / ok / failed row to lake.kk.run_log, so a killed
run is visible (a 'started' row with no 'ok') and every run is timed for free.

Search this file for TODO (something to fill in) and DECISION (something you choose
and defend in an ADR). Nothing here is secret: no passwords belong in this file.
"""
import glob
import sys
import time
import uuid
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (  # noqa: F401  (you will use these in the schemas)
    DateType, DecimalType, DoubleType, IntegerType, LongType, StringType,
    StructField, StructType, TimestampType,
)

# ----------------------------------------------------------------------------
# CONFIG
# ----------------------------------------------------------------------------
RAW = "/data/raw"                 # TODO: where the generator wrote the exports (read-only: never touch them)
CATALOG, NS = "lake", "kk"
EVENTS = f"{CATALOG}.{NS}.events"
LINES = f"{CATALOG}.{NS}.order_lines"
REJECTS = f"{CATALOG}.{NS}.rejects"
PROMO = f"{CATALOG}.{NS}.promo_performance"
RUN_LOG = f"{CATALOG}.{NS}.run_log"

HISTORY_START, HISTORY_END = "2024-10-01", "2026-10-01"   # END is exclusive

# Spark settings you are allowed to change while tuning. Change ONE at a time, record
# before/after in runtime_report.md. Container CPU/memory limits are NOT yours to raise.
TUNING = {
    # "spark.sql.shuffle.partitions": "200",    # default 200
    # "spark.sql.adaptive.enabled": "true",     # default true
}

# DECISION (layout ADR): file size, compression. Start here, then experiment.
TABLE_PROPS = {
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
}

# ----------------------------------------------------------------------------
# SOURCES: explicit schema for every raw export (no inference, no merging).
# Look at the real files first (diagnosis step), then write the schema by hand.
# Until you do, the pipeline stops with a clear message instead of guessing.
# ----------------------------------------------------------------------------
EVENTS_SCHEMA = None        # TODO: StructType([...])
LINES_SCHEMA = None         # TODO: StructType([...])
CORRECTIONS_SCHEMA = None   # TODO: StructType([...])

SOURCES = {
    "events": dict(
        path=f"{RAW}/events",            # TODO: confirm folder name
        schema=EVENTS_SCHEMA, table=EVENTS,
        ts="event_ts",                   # TODO: confirm the event-time column
        key=["event_id"],                # DECISION: what makes an event unique?
        rules=[],                        # TODO: see "rules" below
    ),
    "order_lines": dict(
        path=f"{RAW}/order_lines",       # TODO: confirm folder name
        schema=LINES_SCHEMA, table=LINES,
        ts="order_ts",                   # TODO: confirm the order-time column
        key=["order_id", "line_no"],     # DECISION: what makes an order line unique?
        rules=[],                        # TODO: see "rules" below
    ),
}
# "rules" = ordered list of (reason, condition_that_means_BAD). First match wins, and the
# row goes to lake.kk.rejects with that reason instead of vanishing. Example shape:
#     ("negative_quantity", F.col("quantity") < 0)
# Write every condition so it can never evaluate to NULL (use isNull / coalesce),
# otherwise a bad row slips through silently. 'duplicate' is added for you, last.

# Corrections (Finance). DECISIONS: how to match a correction to a line, and what it changes.
CORRECTIONS_PATH = f"{RAW}/corrections"                 # TODO: confirm
MERGE_ON = None        # TODO e.g. "t.order_id = c.order_id AND t.line_no = c.line_no"
MERGE_SET = None       # TODO e.g. "t.net_amount = c.corrected_amount"
                       # after `evolve`, also set the reason: ", t.correction_reason = c.<reason col>"

# Mid-lab change request. DECISION: which tables get the new day layout?
PARTITION_CHANGE_TABLES = [LINES]
OLD_PARTITION_FIELD = "order_ts_month"   # TODO verify: DESCRIBE TABLE EXTENDED lake.kk.order_lines

# Maintenance. DECISION: how much history to keep (see the warning in maintain()).
RETAIN_LAST_SNAPSHOTS = 5
ORPHAN_OLDER_THAN_HOURS = 24


# ----------------------------------------------------------------------------
# SMALL HELPERS
# ----------------------------------------------------------------------------
def get_spark():
    spark = (SparkSession.builder.appName("kk-05a")
             .config("spark.sql.session.timeZone", "UTC")   # month boundaries must not depend on the machine
             .getOrCreate())
    for k, v in TUNING.items():
        spark.conf.set(k, v)
    return spark


def need(value, what):
    """Stop loudly if a TODO has not been filled in."""
    if value is None:
        raise SystemExit(f"TODO not filled in yet: {what}. Open pipeline.py and search for TODO.")
    return value


def scope(col, start, end, full):
    """Rows of one time range. For the full rebuild, rows with a NULL time are kept too,
    otherwise they fall outside every month and silently leave the reconciliation."""
    c = F.col(col)
    in_range = (c >= F.lit(start).cast("timestamp")) & (c < F.lit(end).cast("timestamp"))
    return (in_range | c.isNull()) if full else in_range


def route(df, rules):
    """Split df into (good, bad). bad carries _reject_reason. First matching rule wins."""
    reason = F.lit(None).cast("string")
    for name, bad_cond in reversed(rules):
        reason = F.when(bad_cond, F.lit(name)).otherwise(reason)
    df = df.withColumn("_reject_reason", reason)
    return df.filter(F.col("_reject_reason").isNull()), df.filter(F.col("_reject_reason").isNotNull())


def check_drift(name, cfg):
    """Drill 2: refuse to run if any export file's columns differ from the expected schema.
    Reading with an explicit schema would otherwise fill a renamed column with NULLs, silently.
    (If your exports are hive-partitioned, i.e. col=value folders, take those columns out of `want`.)"""
    try:
        import pyarrow.parquet as pq
    except ImportError:
        raise SystemExit("pyarrow is needed for the schema-drift check. Install it in the container.")
    want = set(cfg["schema"].fieldNames())
    bad = []
    for f in glob.glob(f"{cfg['path']}/**/*.parquet", recursive=True):
        got = set(pq.read_schema(f).names)
        if got != want:
            bad.append((f, sorted(want - got), sorted(got - want)))
    if bad:
        lines = [f"  {f}: missing {m}, unexpected {x}" for f, m, x in bad[:10]]
        raise SystemExit(f"SCHEMA DRIFT in '{name}': {len(bad)} file(s) differ from the expected columns.\n"
                         + "\n".join(lines) + "\nNothing was written.")
    # A changed TYPE (not name) makes Spark's own reader raise, which is also loud. Test both in the drill.


def write_scoped(spark, df, table, ts_col, cond):
    """Create the table on first use; afterwards replace ONLY the rows matching cond, in one atomic commit."""
    if not spark.catalog.tableExists(table):
        w = df.writeTo(table).using("iceberg").partitionedBy(F.months(ts_col))
        for k, v in TABLE_PROPS.items():
            w = w.tableProperty(k, v)
        w.create()
    else:
        df.writeTo(table).overwrite(cond)


def current_snapshot(spark, table):
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]


# ----------------------------------------------------------------------------
# BUILD: one function does the full rebuild AND the single month, so they cannot disagree.
# ----------------------------------------------------------------------------
def build_source(spark, name, start, end, full):
    cfg = SOURCES[name]
    schema = need(cfg["schema"], f"{name} schema")
    check_drift(name, cfg)

    ts = cfg["ts"]
    raw = spark.read.schema(schema).parquet(cfg["path"]).filter(scope(ts, start, end, full))

    # DECISION: which copy of a duplicate to keep (here: the latest). Also check in your diagnosis
    # that duplicates never sit in different months, or a one-month rerun will differ from a full rebuild.
    w = Window.partitionBy(*cfg["key"]).orderBy(F.col(ts).desc())
    raw = raw.withColumn("_rn", F.row_number().over(w))
    good, bad = route(raw, cfg["rules"] + [("duplicate", F.col("_rn") > 1)])
    data_cols = [c for c in raw.columns if c != "_rn"]

    cond = scope(ts, start, end, full)
    # NOTE (tuning candidate): good and bad are two separate actions, so the source is read twice.
    write_scoped(spark, good.select(*data_cols), cfg["table"], ts, cond)
    rejects = bad.select(
        F.lit(name).alias("src"),
        F.col("_reject_reason").alias("reason"),
        F.col(ts).alias("ts"),
        F.to_json(F.struct(*data_cols)).alias("raw_row"),
    )
    cond_r = scope("ts", start, end, full) & (F.col("src") == name)
    write_scoped(spark, rejects, REJECTS, "ts", cond_r)

    # Reconcile: every raw row is either curated or rejected-with-a-reason. Nothing else.
    n_raw = raw.count()
    n_good = spark.table(cfg["table"]).filter(cond).count()
    n_bad = spark.table(REJECTS).filter(cond_r).count()
    print(f"[{name}] {start} -> {end}: raw {n_raw:,} = curated {n_good:,} + rejected {n_bad:,}")
    if n_raw != n_good + n_bad:
        raise SystemExit(f"RECONCILIATION FAILED for {name}: {n_raw:,} raw rows, {n_good + n_bad:,} accounted for.")


def build(spark):
    for name in SOURCES:
        build_source(spark, name, HISTORY_START, HISTORY_END, full=True)


def month(spark, ym):
    start = datetime.strptime(ym, "%Y-%m")                        # fails loudly on a bad argument
    end = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
    s, e = start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
    if not (HISTORY_START <= s < HISTORY_END):
        raise SystemExit(f"{ym} is outside the history ({HISTORY_START} to {HISTORY_END}).")
    for name in SOURCES:
        build_source(spark, name, s, e, full=False)


# ----------------------------------------------------------------------------
# CORRECTIONS: merge Finance's list, and keep the before/after provable.
# ----------------------------------------------------------------------------
def corrections(spark):
    schema = need(CORRECTIONS_SCHEMA, "corrections schema")
    on, set_clause = need(MERGE_ON, "MERGE_ON"), need(MERGE_SET, "MERGE_SET")

    c = spark.read.schema(schema).parquet(CORRECTIONS_PATH)
    # TODO / DECISION: the "awkward rows". Look for: the same correction listed twice, two different
    # corrections for one line, corrections for a line that does not exist. Decide each case, COUNT each
    # case (a left anti join finds the unmatched ones), and put the counts in data_findings.md.
    c.createOrReplaceTempView("corr")

    before = current_snapshot(spark, LINES)
    # Tags protect these two snapshots from snapshot expiry, so time travel still works after maintain().
    spark.sql(f"ALTER TABLE {LINES} CREATE OR REPLACE TAG pre_corrections AS OF VERSION {before} RETAIN 365 DAYS")
    spark.sql(f"MERGE INTO {LINES} t USING corr c ON {on} WHEN MATCHED THEN UPDATE SET {set_clause}")
    after = current_snapshot(spark, LINES)
    spark.sql(f"ALTER TABLE {LINES} CREATE OR REPLACE TAG post_corrections AS OF VERSION {after} RETAIN 365 DAYS")
    print(f"corrections merged. before={before} after={after}")
    print(f"Show it:  SELECT ... FROM {LINES} VERSION AS OF 'pre_corrections'   vs   VERSION AS OF 'post_corrections'")


# ----------------------------------------------------------------------------
# EVOLVE: the mid-lab change request. Metadata only: no data file is rewritten.
# ----------------------------------------------------------------------------
def evolve(spark):
    spark.sql(f"ALTER TABLE {LINES} ADD COLUMNS (correction_reason string COMMENT 'why this row was corrected')")
    for t in PARTITION_CHANGE_TABLES:
        ts = SOURCES["events" if t == EVENTS else "order_lines"]["ts"]
        # REPLACE (not ADD) so new files are partitioned by day only, rather than month AND day.
        spark.sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD {OLD_PARTITION_FIELD} WITH day({ts})")
    print("evolved. Now check: row counts unchanged, a query across the boundary is correct, old files untouched.")


# ----------------------------------------------------------------------------
# PROMO: the table Nana asked for.
# ----------------------------------------------------------------------------
def promo(spark):
    """Build lake.kk.promo_performance: one row per promotion.

    Steps (all built-in functions, no UDFs):
      1. Read marketing's promotion calendar (explicit schema) and clean it.
      2. For each promotion, from the curated events inside [start, end): views, cart adds,
         purchases. From curated order lines inside the window: orders, revenue NET of discount.
      3. DECISION: what are "comparable ordinary days"? (same weekday and same clock window? how many
         weeks back? exclude days that had any other promotion?) Compute the same metrics there.
      4. lift = promotion metric vs the comparable-day metric. Beware a window frame that includes
         the promotion itself, and a join that multiplies rows (check counts after every join).
      5. Write with writeTo(PROMO).createOrReplace(); it is derived, so a full replace is fine.
    """
    raise NotImplementedError("Build the promotion table: see the steps in this docstring and GUIDE.md step 6.")


# ----------------------------------------------------------------------------
# MAINTAIN: compaction, snapshot expiry, orphan clean-up, with the effect shown.
# ----------------------------------------------------------------------------
def maintain(spark):
    now = datetime.now()
    for t in (EVENTS, LINES, REJECTS):
        short = t.removeprefix(f"{CATALOG}.")          # procedures take 'kk.table', not 'lake.kk.table'
        stat = lambda: spark.sql(f"SELECT count(*) n, sum(file_size_in_bytes) b FROM {t}.files").first()
        before = stat()
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{short}')")
        # WARNING: expiring snapshots deletes the history behind time travel. Take your before/after
        # evidence first; tagged snapshots (pre_/post_corrections) are protected.
        spark.sql(f"""CALL {CATALOG}.system.expire_snapshots(table => '{short}',
                      older_than => TIMESTAMP '{now:%Y-%m-%d %H:%M:%S}', retain_last => {RETAIN_LAST_SNAPSHOTS})""")
        orphan_cutoff = now - timedelta(hours=ORPHAN_OLDER_THAN_HOURS)
        spark.sql(f"""CALL {CATALOG}.system.remove_orphan_files(table => '{short}',
                      older_than => TIMESTAMP '{orphan_cutoff:%Y-%m-%d %H:%M:%S}')""")
        after = stat()
        print(f"{t}: files {before.n} -> {after.n}, bytes {before.b:,} -> {after.b:,}")


# ----------------------------------------------------------------------------
# ENTRY POINT: runs a command, times it, and logs started / ok / failed.
# ----------------------------------------------------------------------------
COMMANDS = {"build": build, "month": month, "corrections": corrections,
            "evolve": evolve, "promo": promo, "maintain": maintain}


def log_run(spark, run_id, label, status, seconds=None):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {RUN_LOG} (run_id string, command string, status string, "
              f"at timestamp, seconds double) USING iceberg")
    row = [(run_id, label, status, datetime.now(), seconds)]
    spark.createDataFrame(row, "run_id string, command string, status string, at timestamp, seconds double") \
         .writeTo(RUN_LOG).append()


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
        raise SystemExit(__doc__)
    cmd, args = sys.argv[1], sys.argv[2:]
    spark = get_spark()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NS}")
    run_id, label = uuid.uuid4().hex[:8], " ".join(sys.argv[1:])
    log_run(spark, run_id, label, "started")
    t0 = time.perf_counter()
    try:
        COMMANDS[cmd](spark, *args)
    except BaseException:
        log_run(spark, run_id, label, "failed", time.perf_counter() - t0)
        raise
    secs = time.perf_counter() - t0
    log_run(spark, run_id, label, "ok", secs)
    print(f"{label}: {secs:.1f} s")


if __name__ == "__main__":
    main()
