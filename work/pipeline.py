"""
Kloud Kart 05A: the whole pipeline, in ONE file.

Run inside the Spark container, from the folder holding this file:
    spark-submit /home/jovyan/work/pipeline.py build              # full rebuild (events + order lines)
    spark-submit /home/jovyan/work/pipeline.py month 2025-03      # reprocess ONE month, nothing else touched
    spark-submit /home/jovyan/work/pipeline.py report             # Spark baseline equivalent of analyst_promo_report.py
    spark-submit /home/jovyan/work/pipeline.py corrections        # merge Finance's corrections
    spark-submit /home/jovyan/work/pipeline.py evolve             # mid-lab change: new column + new partition layout
    spark-submit /home/jovyan/work/pipeline.py promo              # promotion-performance table
    spark-submit /home/jovyan/work/pipeline.py maintain           # compaction, snapshot expiry, orphan clean-up
    spark-submit /home/jovyan/work/pipeline.py verify             # post-run reconciliation, uniqueness, and run_log gate

Optional flags (may appear before or after the subcommand):
    --data /home/jovyan/data/dev        override raw input folder (default: /home/jovyan/data/history)
    --ns kk_dev                         override Iceberg namespace (default: kk)

Every command writes a started / ok / failed row to lake.<ns>.run_log, so a killed
run is visible (a 'started' row with no 'ok') and every run is timed for free.
"""
import argparse
import glob
import os
import re
import sys
import time
import uuid
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, DecimalType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

# ----------------------------------------------------------------------------
# CONFIG
# ----------------------------------------------------------------------------
RAW = os.environ.get("RAW_DATA_DIR", "/home/jovyan/data/history")
CATALOG, NS = "lake", "kk"

HISTORY_START, HISTORY_END = "2024-10-01", "2026-10-01"   # END is exclusive

# Spark settings tuned one change at a time in Stage G (documented in runtime_report.md).
# Container CPU/memory limits (4 CPUs / 6 GB) are NEVER raised.
TUNING = {
    # Kept at default 200 shuffle partitions (32 caused 30.0 GiB mem / 7.9 GiB disk spill).
    "spark.sql.files.openCostInBytes": "262144",
}

# Starting table properties (revisited in Stage G layout experiments / ADR 002).
TABLE_PROPS = {
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
}

# ----------------------------------------------------------------------------
# EXPLICIT SCHEMAS (one per era/source; no inference, no merging)
# ----------------------------------------------------------------------------
LEGACY_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("price_ghs", DoubleType(), True),
    StructField("device", StringType(), True),
    StructField("city", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("order_id", StringType(), True),
])

PLATFORM_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("price_pesewas", LongType(), True),
    StructField("device", StringType(), True),
    StructField("city", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("app_version", StringType(), True),
])

LEGACY_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("line_no", IntegerType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price_ghs", DecimalType(12, 2), True),
    StructField("discount_ghs", DecimalType(12, 2), True),
    StructField("promo_code", StringType(), True),
    StructField("order_ts", TimestampType(), True),
    StructField("channel", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("exported_at", TimestampType(), True),
])

PLATFORM_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("line_no", IntegerType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price_ghs", DecimalType(12, 2), True),
    StructField("discount_ghs", DecimalType(12, 2), True),
    StructField("promo_code", StringType(), True),
    StructField("order_ts", TimestampType(), True),
    StructField("channel", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("exported_at", TimestampType(), True),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("subcategory", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("list_price_ghs", DecimalType(12, 2), True),
    StructField("launched_on", DateType(), True),
])

PROMOS_SCHEMA = StructType([
    StructField("promo_code", StringType(), True),
    StructField("promo_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("hero_product_id", IntegerType(), True),
    StructField("discount_pct", IntegerType(), True),
    StructField("starts_at_local", StringType(), True),
    StructField("ends_at_local", StringType(), True),
])

CORRECTIONS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("line_no", IntegerType(), True),
    StructField("correct_discount_ghs", DecimalType(12, 2), True),
    StructField("reason", StringType(), True),
    StructField("raised_on", StringType(), True),
])

# Expected PyArrow type prefixes per Spark StructField type for strict footer drift detection.
_EXPECTED_PA_TYPES = {
    StringType(): ("string", "large_string"),
    IntegerType(): ("int32",),
    LongType(): ("int64",),
    DoubleType(): ("double",),
    TimestampType(): ("timestamp[us]", "timestamp[us, tz=UTC]"),
    DecimalType(12, 2): ("decimal128(12, 2)",),
}

# Ordered reject rules (first match wins; never evaluate to NULL). Built lazily after SparkSession starts
# because PySpark 4 requires an active SparkContext for F.col(...) / F.lit(...).
def get_sources():
    event_rules = [
        ("missing_key", F.col("event_id").isNull() | (F.trim(F.col("event_id")) == "")),
        (
            "out_of_range_ts",
            F.col("event_ts").isNull()
            | (F.col("event_ts") < F.lit(HISTORY_START).cast("timestamp"))
            | (F.col("event_ts") >= F.lit(HISTORY_END).cast("timestamp")),
        ),
        ("negative_price", F.coalesce(F.col("price_ghs") < 0, F.lit(False))),
    ]

    order_rules = [
        (
            "missing_key",
            F.col("order_id").isNull() | (F.trim(F.col("order_id")) == "") | F.col("line_no").isNull(),
        ),
        (
            "out_of_range_ts",
            F.col("order_ts").isNull()
            | (F.col("order_ts") < F.lit(HISTORY_START).cast("timestamp"))
            | (F.col("order_ts") >= F.lit(HISTORY_END).cast("timestamp")),
        ),
        ("non_positive_qty", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        ("negative_price", F.col("unit_price_ghs").isNull() | (F.col("unit_price_ghs") < 0)),
        (
            "invalid_discount",
            F.col("discount_ghs").isNull()
            | (F.col("discount_ghs") < 0)
            | (F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs")),
        ),
    ]

    return {
        "events": dict(
            sub="clickstream",
            ts="event_ts",
            key=["event_id"],
            order_cols=[F.col("_file_path").desc()],
            rules=event_rules,
        ),
        "order_lines": dict(
            sub="orders",
            ts="order_ts",
            key=["order_id", "line_no"],
            order_cols=[F.col("exported_at").desc(), F.col("_file_path").desc()],
            rules=order_rules,
        ),
    }


SOURCE_SUBDIRS = {"events": "clickstream", "order_lines": "orders"}
SOURCE_TS = {"events": "event_ts", "order_lines": "order_ts"}

MERGE_ON = "t.order_id = c.order_id AND t.line_no = c.line_no"
MERGE_SET = "t.discount_ghs = c.correct_discount_ghs"

PARTITION_CHANGE_TABLES_SUFFIXES = ["order_lines"]
OLD_PARTITION_FIELD = "order_ts_month"

RETAIN_LAST_SNAPSHOTS = 2
ORPHAN_OLDER_THAN_HOURS = 24


def tbl(ns, name):
    return f"{CATALOG}.{ns}.{name}"


# ----------------------------------------------------------------------------
# SMALL HELPERS
# ----------------------------------------------------------------------------
def get_spark(app_name="kk-05a"):
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    for k, v in TUNING.items():
        spark.conf.set(k, v)
    return spark


def scope(col, start, end, full):
    """Rows of one time range; full rebuild covers the entire raw export."""
    if full:
        return F.lit(True)
    c = F.col(col)
    return (c >= F.lit(start).cast("timestamp")) & (c < F.lit(end).cast("timestamp"))


def add_reject_reason(df, rules):
    """Annotate df with _reject_reason (NULL if valid). First matching rule wins."""
    reason = F.lit(None).cast("string")
    for name, bad_cond in reversed(rules):
        reason = F.when(bad_cond, F.lit(name)).otherwise(reason)
    return df.withColumn("_reject_reason", reason)


def route(df, rules):
    """Split df into (good, bad). bad carries _reject_reason. First matching rule wins."""
    annotated = add_reject_reason(df, rules)
    return annotated.filter(F.col("_reject_reason").isNull()), annotated.filter(F.col("_reject_reason").isNotNull())


def _expected_col_types(schema):
    return {f.name: _EXPECTED_PA_TYPES[f.dataType] for f in schema.fields}


def _discover_era_files(raw_dir, name):
    """Group parquet files by era pattern and fail loudly on unexpected folder layouts."""
    root = os.path.join(raw_dir, SOURCE_SUBDIRS[name])
    all_files = sorted(glob.glob(os.path.join(root, "**", "*.parquet"), recursive=True))
    if not all_files:
        raise SystemExit(f"No parquet files found under {root}")

    if name == "events":
        legacy = [f for f in all_files if "/year=" in f.replace("\\", "/")]
        platform = [f for f in all_files if "/ingest_date=" in f.replace("\\", "/")]
        unknown = sorted(set(all_files) - set(legacy) - set(platform))
        if unknown:
            raise SystemExit(f"SCHEMA DRIFT in '{name}': {len(unknown)} file(s) outside known era folders: {unknown[:5]}")
        return [("legacy", legacy, LEGACY_EVENTS_SCHEMA), ("platform", platform, PLATFORM_EVENTS_SCHEMA)]

    # orders: export_date < 2025-08-02 uses int64 customer_id; >= 2025-08-02 uses string customer_id
    legacy, platform, unknown = [], [], []
    for f in all_files:
        m = re.search(r"export_date=(\d{4}-\d{2}-\d{2})", f.replace("\\", "/"))
        if not m:
            unknown.append(f)
        elif m.group(1) < "2025-08-02":
            legacy.append(f)
        else:
            platform.append(f)
    if unknown:
        raise SystemExit(f"SCHEMA DRIFT in '{name}': {len(unknown)} file(s) outside export_date=YYYY-MM-DD: {unknown[:5]}")
    return [("legacy", legacy, LEGACY_ORDERS_SCHEMA), ("platform", platform, PLATFORM_ORDERS_SCHEMA)]


def check_drift(raw_dir, name):
    """Drill 2: stop loudly if any export file's column names or physical types differ from its era schema."""
    try:
        import pyarrow.parquet as pq
    except ImportError:
        raise SystemExit("pyarrow is needed for the schema-drift check.")

    t0 = time.perf_counter()
    era_groups = _discover_era_files(raw_dir, name)
    bad = []
    total_checked = 0
    for era_name, files, schema in era_groups:
        want = _expected_col_types(schema)
        want_cols = set(want)
        for f in files:
            total_checked += 1
            pa_schema = pq.read_schema(f)
            got_cols = set(pa_schema.names)
            if got_cols != want_cols:
                bad.append((era_name, f, f"missing={sorted(want_cols - got_cols)}, unexpected={sorted(got_cols - want_cols)}"))
                continue
            for field in pa_schema:
                if str(field.type) not in want[field.name]:
                    bad.append((era_name, f, f"type mismatch on {field.name}: got {field.type}, expected {want[field.name]}"))
                    break
    if bad:
        lines = [f"  [{era}] {f}: {msg}" for era, f, msg in bad[:10]]
        raise SystemExit(
            f"SCHEMA DRIFT in '{name}': {len(bad)} file(s) differ from expected era schema.\n"
            + "\n".join(lines)
            + "\nNothing was written."
        )
    print(f"[{name}] drift check OK: {total_checked:,} files verified in {time.perf_counter() - t0:.2f}s")
    return era_groups


def prune_era_groups(era_groups, name, start, end):
    """Prune raw folders for single-month reruns using Stage B5 lag bounds (safe superset)."""
    s_dt = datetime.strptime(start, "%Y-%m-%d")
    e_dt = datetime.strptime(end, "%Y-%m-%d")
    if name == "events":
        # Legacy folders hold up to 1 month lag; platform ingest_date has 0-7d lag (use +10d margin).
        ym_lo = s_dt.strftime("%Y-%m")
        ym_hi = e_dt.strftime("%Y-%m")
        ing_lo = start
        ing_hi = (e_dt + timedelta(days=10)).strftime("%Y-%m-%d")
        pruned = []
        for era_name, files, schema in era_groups:
            if era_name == "legacy":
                keep = [
                    f for f in files
                    if (m := re.search(r"year=(\d{4})/month=(\d{2})", f.replace("\\", "/")))
                    and ym_lo <= f"{m.group(1)}-{m.group(2)}" <= ym_hi
                ]
            else:
                keep = [
                    f for f in files
                    if (m := re.search(r"ingest_date=(\d{4}-\d{2}-\d{2})", f.replace("\\", "/")))
                    and ing_lo <= m.group(1) < ing_hi
                ]
            pruned.append((era_name, keep, schema))
        return pruned

    # Orders: export_date >= start covers month-end exports (M+1-02) and any later re-exports.
    pruned = []
    for era_name, files, schema in era_groups:
        keep = [
            f for f in files
            if (m := re.search(r"export_date=(\d{4}-\d{2}-\d{2})", f.replace("\\", "/")))
            and m.group(1) >= start
        ]
        pruned.append((era_name, keep, schema))
    return pruned


def read_normalized(spark, raw_dir, name, era_groups):
    """Read each era with its explicit StructType (no inference/merging) and conform to one canonical schema."""
    if name == "events":
        dfs = []
        for era_name, files, schema in era_groups:
            if not files:
                continue
            if era_name == "legacy":
                dirs = sorted({os.path.dirname(f) for f in files})
                df = (
                    spark.read.schema(schema).parquet(*dirs)
                    .withColumn("src_format", F.lit("legacy"))
                    .withColumn("price_ghs", F.col("price_ghs").cast("decimal(12,2)"))
                    .withColumn("app_version", F.lit(None).cast("string"))
                )
            else:
                dirs = sorted({os.path.dirname(f) for f in files})
                df = (
                    spark.read.schema(schema).parquet(*dirs)
                    .withColumn("src_format", F.lit("platform"))
                    .withColumn("customer_id", F.when(F.col("customer_id") == 0, F.lit(None).cast("long")).otherwise(F.col("customer_id")))
                    .withColumn("event_type", F.when(F.col("event_type") == "view", "page_view")
                                .when(F.col("event_type") == "add_to_cart", "cart_add")
                                .otherwise(F.col("event_type")))
                    .withColumn("price_ghs", (F.col("price_pesewas") / F.lit(100.0)).cast("decimal(12,2)"))
                    .drop("price_pesewas")
                )
            dfs.append(df.withColumn("_file_path", F.col("_metadata.file_path")))
        out = dfs[0] if len(dfs) == 1 else dfs[0].unionByName(dfs[1])
        return out.select(
            "event_id", "session_id", "customer_id", "product_id", "event_type",
            "event_ts", "price_ghs", "device", "city", "referrer", "order_id",
            "app_version", "src_format", "_file_path",
        )

    # orders: normalize customer_id (strip C0* -> long) and repair +1h app clock bug (2025-03..2026-04)
    dfs = []
    for era_name, files, schema in era_groups:
        if not files:
            continue
        df = spark.read.schema(schema).parquet(*files).withColumn("src_format", F.lit(era_name))
        if era_name == "platform":
            df = df.withColumn("customer_id", F.regexp_replace(F.col("customer_id"), r"^C0*", "").cast("long"))
        dfs.append(df.withColumn("_file_path", F.col("_metadata.file_path")))
    out = dfs[0] if len(dfs) == 1 else dfs[0].unionByName(dfs[1])
    return out.withColumn(
        "order_ts",
        F.when(
            (F.col("channel") == "app")
            & (F.col("order_ts") >= F.lit("2025-03-01 01:00:00").cast("timestamp"))
            & (F.col("order_ts") < F.lit("2026-05-01 01:00:00").cast("timestamp")),
            F.col("order_ts") - F.expr("INTERVAL 1 HOUR"),
        ).otherwise(F.col("order_ts")),
    ).select(
        "order_id", "line_no", "customer_id", "product_id", "quantity",
        "unit_price_ghs", "discount_ghs", "promo_code", "order_ts",
        "channel", "city", "status", "exported_at", "src_format", "_file_path",
    )


def write_scoped(spark, df, table, ts_col, cond):
    """Create the table on first use; afterwards replace ONLY the rows matching cond, in one atomic commit."""
    if not spark.catalog.tableExists(table):
        w = df.writeTo(table).using("iceberg").partitionedBy(F.months(ts_col))
        for k, v in TABLE_PROPS.items():
            w = w.tableProperty(k, v)
        w.create()
    else:
        target_fields = spark.table(table).schema.fields
        for field in target_fields:
            if field.name not in df.columns:
                df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
        df.select([f.name for f in target_fields]).writeTo(table).overwrite(cond)


def current_snapshot(spark, table):
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]


# ----------------------------------------------------------------------------
# BUILD: one function does the full rebuild AND the single month, so they cannot disagree.
# ----------------------------------------------------------------------------
def build_source(spark, raw_dir, ns, name, start, end, full):
    cfg = get_sources()[name]
    era_groups = check_drift(raw_dir, name)
    if not full:
        era_groups = prune_era_groups(era_groups, name, start, end)
    ts = cfg["ts"]
    raw = read_normalized(spark, raw_dir, name, era_groups).filter(scope(ts, start, end, full))

    w = Window.partitionBy(*cfg["key"]).orderBy(*cfg["order_cols"])
    raw = raw.withColumn("_rn", F.row_number().over(w))
    good, bad = route(raw, cfg["rules"] + [("duplicate", F.col("_rn") > 1)])
    data_cols = [c for c in raw.columns if c not in ("_rn", "_file_path")]

    target_tbl = tbl(ns, name)
    rejects_tbl = tbl(ns, "rejects")

    cond = scope(ts, start, end, full)
    write_scoped(spark, good.select(*data_cols), target_tbl, ts, cond)

    rejects = bad.select(
        F.lit(name).alias("src"),
        F.col("_reject_reason").alias("reason"),
        F.col(ts).alias("ts"),
        F.to_json(F.struct(*data_cols)).alias("raw_row"),
    )
    cond_r = (F.col("src") == name) if full else (scope("ts", start, end, False) & (F.col("src") == name))
    write_scoped(spark, rejects, rejects_tbl, "ts", cond_r)

    n_raw = raw.count()
    n_good = spark.table(target_tbl).filter(cond).count()
    n_bad = spark.table(rejects_tbl).filter(cond_r).count()
    print(f"[{name}] {start} -> {end}: raw {n_raw:,} = curated {n_good:,} + rejected {n_bad:,}")
    if n_raw != n_good + n_bad:
        raise SystemExit(f"RECONCILIATION FAILED for {name}: {n_raw:,} raw rows, {n_good + n_bad:,} accounted for.")


def build(spark, raw_dir, ns):
    for name in SOURCE_SUBDIRS:
        build_source(spark, raw_dir, ns, name, HISTORY_START, HISTORY_END, full=True)


def month(spark, raw_dir, ns, ym):
    start = datetime.strptime(ym, "%Y-%m")
    end = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
    s, e = start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
    if not (HISTORY_START <= s < HISTORY_END):
        raise SystemExit(f"{ym} is outside the history ({HISTORY_START} to {HISTORY_END}).")
    for name in SOURCE_SUBDIRS:
        build_source(spark, raw_dir, ns, name, s, e, full=False)

    # Preserve Finance corrections if they have already been applied to order_lines:
    # re-apply only the corrections matching orders in [s, e) without altering pre_corrections.
    lines_tbl = tbl(ns, "order_lines")
    corr_csv = f"{raw_dir}/corrections/finance_corrections.csv"
    refs = {r.name for r in spark.sql(f"SELECT name FROM {lines_tbl}.refs").collect()}
    targets = spark.table(lines_tbl)
    has_corr = ("post_corrections" in refs) or (
        "correction_reason" in targets.columns
        and targets.filter(F.col("correction_reason").isNotNull()).limit(1).count() > 0
    )
    if has_corr and os.path.exists(corr_csv):
        c_raw = (
            spark.read.schema(CORRECTIONS_SCHEMA)
            .option("header", True)
            .csv(corr_csv)
            .withColumn("raised_on", F.to_date("raised_on", "yyyy-MM-dd"))
        )
        w = Window.partitionBy("order_id", "line_no").orderBy(F.col("raised_on").desc(), F.col("correct_discount_ghs").desc())
        c_dedup = c_raw.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
        month_targets = targets.filter(scope("order_ts", s, e, False)).select("order_id", "line_no")
        c_month = c_dedup.join(month_targets, ["order_id", "line_no"], "inner")
        n_month_corr = c_month.count()
        if n_month_corr == 0:
            print(f"[month] 0 Finance corrections in {ym}; post_corrections remains current.")
            return
        stage_tbl = tbl(ns, "_corr_stage")
        c_month.coalesce(1).writeTo(stage_tbl).using("iceberg").createOrReplace()
        set_clause = MERGE_SET
        if "correction_reason" in targets.columns and "correction_reason" not in set_clause:
            set_clause = f"{set_clause}, t.correction_reason = c.reason"
        try:
            spark.sql(f"MERGE INTO {lines_tbl} t USING {stage_tbl} c ON {MERGE_ON} WHEN MATCHED THEN UPDATE SET {set_clause}")
            after = current_snapshot(spark, lines_tbl)
            if "post_corrections" in refs:
                spark.sql(f"ALTER TABLE {lines_tbl} CREATE OR REPLACE TAG post_corrections AS OF VERSION {after} RETAIN 365 DAYS")
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {stage_tbl} PURGE")
        print(f"[month] preserved {n_month_corr:,} Finance correction(s) in {ym} (snapshot={after})")


# ----------------------------------------------------------------------------
# REPORT: Spark equivalent of analyst_promo_report.py (Stage E baseline comparison)
# ----------------------------------------------------------------------------
def report(spark, raw_dir, ns, mode="as-shipped"):
    """Run analyst_promo_report.py logic in Spark ('as-shipped' or 'cleaned')."""
    products = spark.read.schema(PRODUCTS_SCHEMA).parquet(f"{raw_dir}/reference/products.parquet").select("product_id", "category")
    promos = (
        spark.read.schema(PROMOS_SCHEMA).option("header", True).csv(f"{raw_dir}/reference/promotions.csv")
        .withColumn("starts_at_local", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
        .withColumn("ends_at_local", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
    )

    if mode == "as-shipped":
        ev_l = spark.read.schema(LEGACY_EVENTS_SCHEMA).parquet(f"{raw_dir}/clickstream/year=*/month=*").select("event_type", "event_ts", "product_id")
        ev_p = spark.read.schema(PLATFORM_EVENTS_SCHEMA).parquet(f"{raw_dir}/clickstream/ingest_date=*").select("event_type", "event_ts", "product_id")
        events = ev_l.unionByName(ev_p)
        od_era = _discover_era_files(raw_dir, "order_lines")
        od_l = spark.read.schema(LEGACY_ORDERS_SCHEMA).parquet(*od_era[0][1]).select("order_id", "product_id", "quantity", "unit_price_ghs", "discount_ghs", "order_ts", "status")
        od_p = spark.read.schema(PLATFORM_ORDERS_SCHEMA).parquet(*od_era[1][1]).select("order_id", "product_id", "quantity", "unit_price_ghs", "discount_ghs", "order_ts", "status")
        orders = od_l.unionByName(od_p).filter(F.col("status") != "cancelled")
    else:
        events = spark.table(tbl(ns, "events")).select("event_type", "event_ts", "product_id")
        orders = spark.table(tbl(ns, "order_lines")).filter(~F.col("status").isin("cancelled", "returned")).select(
            "order_id", "product_id", "quantity", "unit_price_ghs", "discount_ghs", "order_ts"
        )

    ev_cat = events.join(F.broadcast(products), "product_id", "left")
    od_cat = (
        orders.join(F.broadcast(products), "product_id", "left")
        .withColumn("revenue", F.col("quantity") * F.col("unit_price_ghs").cast("double") - F.col("discount_ghs").cast("double"))
    )

    ev_agg = (
        promos.alias("p")
        .join(
            ev_cat.alias("e"),
            (F.col("e.event_ts") >= F.col("p.starts_at_local"))
            & (F.col("e.event_ts") < F.col("p.ends_at_local"))
            & ((F.col("p.category") == "ALL") | (F.col("e.category") == F.col("p.category"))),
            "left",
        )
        .groupBy("p.promo_code", "p.category", "p.starts_at_local")
        .agg(
            F.sum(F.when(F.col("e.event_type") == "page_view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("e.event_type") == "cart_add", 1).otherwise(0)).alias("cart_adds"),
            F.sum(F.when(F.col("e.event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        )
    )
    od_agg = (
        promos.alias("p")
        .join(
            od_cat.alias("o"),
            (F.col("o.order_ts") >= F.col("p.starts_at_local"))
            & (F.col("o.order_ts") < F.col("p.ends_at_local"))
            & ((F.col("p.category") == "ALL") | (F.col("o.category") == F.col("p.category"))),
            "left",
        )
        .groupBy("p.promo_code")
        .agg(
            F.countDistinct("o.order_id").alias("orders"),
            F.round(F.coalesce(F.sum("o.revenue"), F.lit(0.0)), 2).alias("revenue_ghs"),
        )
    )
    res = (
        ev_agg.join(od_agg, "promo_code")
        .withColumn("view_to_buy", F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)))
        .orderBy("starts_at_local", "promo_code")
    )
    rows = res.collect()
    print(f"[report:{mode}] computed {len(rows)} promotions; sample:")
    for r in rows[:5]:
        print(" ", r.asDict())


# ----------------------------------------------------------------------------
# CORRECTIONS: merge Finance's list, and keep the before/after provable.
# ----------------------------------------------------------------------------
def corrections(spark, raw_dir, ns):
    lines_tbl = tbl(ns, "order_lines")
    c_raw = (
        spark.read.schema(CORRECTIONS_SCHEMA)
        .option("header", True)
        .csv(f"{raw_dir}/corrections/finance_corrections.csv")
        .withColumn("raised_on", F.to_date("raised_on", "yyyy-MM-dd"))
    )
    n_total = c_raw.count()
    w = Window.partitionBy("order_id", "line_no").orderBy(F.col("raised_on").desc(), F.col("correct_discount_ghs").desc())
    c_dedup = c_raw.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    n_dedup = c_dedup.count()
    targets = spark.table(lines_tbl)
    n_unmatched = c_dedup.join(targets, ["order_id", "line_no"], "left_anti").count()
    n_matched = n_dedup - n_unmatched
    print(f"[corrections] raw={n_total}, deduped={n_dedup} (dups_removed={n_total - n_dedup}), "
          f"unmatched={n_unmatched}, matched={n_matched}")

    # Materialize deduped corrections into a small Iceberg staging table so MERGE INTO does not
    # reference target table or a DataFrame temp view (avoids Spark 4.1 SPARK-54873 TableReference bug).
    stage_tbl = tbl(ns, "_corr_stage")
    c_dedup.coalesce(1).writeTo(stage_tbl).using("iceberg").createOrReplace()

    set_clause = MERGE_SET
    if "correction_reason" in targets.columns and "correction_reason" not in set_clause:
        set_clause = f"{set_clause}, t.correction_reason = c.reason"

    before = current_snapshot(spark, lines_tbl)
    existing_refs = {
        r.name: r.snapshot_id
        for r in spark.sql(f"SELECT name, snapshot_id FROM {lines_tbl}.refs").collect()
    }
    if existing_refs.get("post_corrections") == before and existing_refs.get("pre_corrections") is not None:
        raise SystemExit(
            f"ABORTING corrections: {lines_tbl} is already at 'post_corrections' (snapshot {before}). "
            "Re-running now would overwrite 'pre_corrections' with already-corrected state; rebuild or run month first."
        )
    if existing_refs.get("pre_corrections") is not None:
        n_already_corr = (
            targets.filter(F.col("correction_reason").isNotNull()).count()
            if "correction_reason" in targets.columns
            else 0
        )
        if n_already_corr > 0:
            print(
                f"[corrections] WARNING: {n_already_corr:,} rows still have correction_reason set (e.g. after partial month rerun); "
                "keeping existing 'pre_corrections' tag so original pre-correction baseline is preserved."
            )
            tag_pre = False
        else:
            tag_pre = True
    else:
        tag_pre = True

    try:
        if tag_pre:
            spark.sql(f"ALTER TABLE {lines_tbl} CREATE OR REPLACE TAG pre_corrections AS OF VERSION {before} RETAIN 365 DAYS")
        spark.sql(f"MERGE INTO {lines_tbl} t USING {stage_tbl} c ON {MERGE_ON} WHEN MATCHED THEN UPDATE SET {set_clause}")
        after = current_snapshot(spark, lines_tbl)
        spark.sql(f"ALTER TABLE {lines_tbl} CREATE OR REPLACE TAG post_corrections AS OF VERSION {after} RETAIN 365 DAYS")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {stage_tbl} PURGE")

    print(f"corrections merged. before={before} after={after}")
    print(f"Show it:  SELECT ... FROM {lines_tbl} VERSION AS OF 'pre_corrections'   vs   VERSION AS OF 'post_corrections'")

    cmp_df = spark.sql(f"""
        SELECT 'pre_corrections' AS tag,
               COUNT(*) AS lines,
               SUM(discount_ghs) AS total_discount_ghs,
               SUM(CASE WHEN status NOT IN ('cancelled', 'returned')
                        THEN quantity * unit_price_ghs - discount_ghs ELSE 0 END) AS net_revenue_ghs
        FROM {lines_tbl} VERSION AS OF 'pre_corrections'
        UNION ALL
        SELECT 'post_corrections' AS tag,
               COUNT(*) AS lines,
               SUM(discount_ghs) AS total_discount_ghs,
               SUM(CASE WHEN status NOT IN ('cancelled', 'returned')
                        THEN quantity * unit_price_ghs - discount_ghs ELSE 0 END) AS net_revenue_ghs
        FROM {lines_tbl} VERSION AS OF 'post_corrections'
    """)
    for row in cmp_df.collect():
        print(" ", row.asDict())
    if "correction_reason" in targets.columns:
        rs = spark.sql(
            f"SELECT correction_reason, COUNT(*) AS n, SUM(discount_ghs) AS disc "
            f"FROM {lines_tbl} VERSION AS OF 'post_corrections' "
            f"WHERE correction_reason IS NOT NULL GROUP BY correction_reason"
        ).collect()
        for row in rs:
            print(" ", row.asDict())


# ----------------------------------------------------------------------------
# EVOLVE: the mid-lab change request. Metadata only: no data file is rewritten.
# ----------------------------------------------------------------------------
def evolve(spark, raw_dir, ns):
    lines_tbl = tbl(ns, "order_lines")
    spark.sql(f"ALTER TABLE {lines_tbl} ADD COLUMNS (correction_reason string COMMENT 'why this row was corrected')")
    for suffix in PARTITION_CHANGE_TABLES_SUFFIXES:
        t = tbl(ns, suffix)
        ts = SOURCE_TS[suffix]
        spark.sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD {OLD_PARTITION_FIELD} WITH day({ts})")
    print("evolved. Now check: row counts unchanged, a query across the boundary is correct, old files untouched.")


# ----------------------------------------------------------------------------
# PROMO: the table Nana asked for.
# ----------------------------------------------------------------------------
def promo(spark, raw_dir, ns):
    """Build lake.<ns>.promo_performance: one row per promotion with comparable-ordinary-day lift."""
    promos = (
        spark.read.schema(PROMOS_SCHEMA)
        .option("header", True)
        .csv(f"{raw_dir}/reference/promotions.csv")
        .withColumn("starts_at_local", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
        .withColumn("ends_at_local", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
        .filter(
            F.col("promo_code").isNotNull()
            & F.col("starts_at_local").isNotNull()
            & F.col("ends_at_local").isNotNull()
            & (F.col("ends_at_local") > F.col("starts_at_local"))
        )
        .dropDuplicates(["promo_code"])
    )
    n_promos = promos.count()
    products = (
        spark.read.schema(PRODUCTS_SCHEMA)
        .parquet(f"{raw_dir}/reference/products.parquet")
        .select("product_id", "category")
    )

    # Comparable ordinary days: same weekday and exact clock window across +/-4 weeks,
    # bounded to history and excluding any calendar day that hosted any promotion.
    promo_dates = promos.select(
        F.explode(
            F.sequence(
                F.to_date("starts_at_local"),
                F.to_date(F.col("ends_at_local") - F.expr("INTERVAL 1 SECOND")),
            )
        ).alias("promo_date")
    ).distinct()

    week_offsets = spark.createDataFrame([(-4,), (-3,), (-2,), (-1,), (1,), (2,), (3,), (4,)], "week_offset int")
    comp_candidates = (
        promos.select("promo_code", "category", "starts_at_local", "ends_at_local")
        .crossJoin(F.broadcast(week_offsets))
        .withColumn("win_start", F.expr("starts_at_local + make_interval(0, 0, week_offset, 0, 0, 0, 0)"))
        .withColumn("win_end", F.expr("ends_at_local + make_interval(0, 0, week_offset, 0, 0, 0, 0)"))
        .filter(
            (F.col("win_start") >= F.lit(HISTORY_START).cast("timestamp"))
            & (F.col("win_end") <= F.lit(HISTORY_END).cast("timestamp"))
        )
    )
    comp_windows = (
        comp_candidates.alias("cw")
        .join(
            F.broadcast(promo_dates).alias("pd"),
            (F.col("pd.promo_date") >= F.to_date("cw.win_start"))
            & (F.col("pd.promo_date") <= F.to_date(F.col("cw.win_end") - F.expr("INTERVAL 1 SECOND"))),
            "left_anti",
        )
        .select("promo_code", "category", "week_offset", "win_start", "win_end")
    )
    comp_counts = comp_windows.groupBy("promo_code").agg(F.count("*").alias("comp_days_used"))
    assert comp_counts.count() == n_promos, "At least one promotion has zero comparable ordinary days"

    ev_cat = (
        spark.table(tbl(ns, "events"))
        .select("event_type", "event_ts", "product_id")
        .withColumn("ev_date", F.to_date("event_ts"))
        .join(F.broadcast(products), "product_id", "left")
    )
    od_cat = (
        spark.table(tbl(ns, "order_lines"))
        .filter(~F.col("status").isin("cancelled", "returned"))
        .select("order_id", "customer_id", "product_id", "quantity", "unit_price_ghs", "discount_ghs", "order_ts")
        .withColumn("od_date", F.to_date("order_ts"))
        .join(F.broadcast(products), "product_id", "left")
        .withColumn("gross_ghs", (F.col("quantity") * F.col("unit_price_ghs")).cast("decimal(18,2)"))
        .withColumn("net_ghs", (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).cast("decimal(18,2)"))
    )

    # Combine promo and comparable ordinary-day windows and explode calendar dates so Spark uses
    # an equi-join on calendar date (BroadcastHashJoin) instead of BroadcastNestedLoopJoin,
    # and scans events and order_lines only ONCE each.
    promo_win = promos.select(
        "promo_code", "category",
        F.lit("promo").alias("kind"),
        F.lit(0).cast("int").alias("week_offset"),
        F.col("starts_at_local").alias("win_start"),
        F.col("ends_at_local").alias("win_end"),
    )
    comp_win = comp_windows.select(
        "promo_code", "category",
        F.lit("comp").alias("kind"),
        "week_offset", "win_start", "win_end",
    )
    all_win_dates = (
        promo_win.unionByName(comp_win)
        .withColumn(
            "win_date",
            F.explode(F.sequence(F.to_date("win_start"), F.to_date(F.col("win_end") - F.expr("INTERVAL 1 SECOND")))),
        )
    )

    ev_agg = (
        ev_cat.alias("e")
        .join(
            F.broadcast(all_win_dates).alias("w"),
            (F.col("e.ev_date") == F.col("w.win_date"))
            & (F.col("e.event_ts") >= F.col("w.win_start"))
            & (F.col("e.event_ts") < F.col("w.win_end"))
            & ((F.col("w.category") == "ALL") | (F.col("e.category") == F.col("w.category"))),
            "inner",
        )
        .groupBy("w.promo_code")
        .agg(
            F.sum(F.when((F.col("w.kind") == "promo") & (F.col("e.event_type") == "page_view"), 1).otherwise(0)).alias("views"),
            F.sum(F.when((F.col("w.kind") == "promo") & (F.col("e.event_type") == "cart_add"), 1).otherwise(0)).alias("cart_adds"),
            F.sum(F.when((F.col("w.kind") == "promo") & (F.col("e.event_type") == "purchase"), 1).otherwise(0)).alias("purchases"),
            F.sum(F.when((F.col("w.kind") == "comp") & (F.col("e.event_type") == "page_view"), 1).otherwise(0)).alias("c_views_sum"),
            F.sum(F.when((F.col("w.kind") == "comp") & (F.col("e.event_type") == "cart_add"), 1).otherwise(0)).alias("c_carts_sum"),
            F.sum(F.when((F.col("w.kind") == "comp") & (F.col("e.event_type") == "purchase"), 1).otherwise(0)).alias("c_purchases_sum"),
        )
    )

    is_promo = F.col("w.kind") == "promo"
    is_comp = F.col("w.kind") == "comp"
    is_retail = F.coalesce(F.col("o.customer_id"), F.lit(-1)) != F.lit(100001)
    od_agg = (
        od_cat.alias("o")
        .join(
            F.broadcast(all_win_dates).alias("w"),
            (F.col("o.od_date") == F.col("w.win_date"))
            & (F.col("o.order_ts") >= F.col("w.win_start"))
            & (F.col("o.order_ts") < F.col("w.win_end"))
            & ((F.col("w.category") == "ALL") | (F.col("o.category") == F.col("w.category"))),
            "inner",
        )
        .groupBy("w.promo_code")
        .agg(
            F.countDistinct(F.when(is_promo, F.col("o.order_id"))).alias("orders"),
            F.round(F.coalesce(F.sum(F.when(is_promo, F.col("o.gross_ghs"))), F.lit(0.0)), 2).alias("gross_revenue_ghs"),
            F.round(F.coalesce(F.sum(F.when(is_promo, F.col("o.discount_ghs"))), F.lit(0.0)), 2).alias("discount_cost_ghs"),
            F.round(F.coalesce(F.sum(F.when(is_promo, F.col("o.net_ghs"))), F.lit(0.0)), 2).alias("revenue_ghs"),
            F.countDistinct(F.when(is_promo & is_retail, F.col("o.order_id"))).alias("retail_orders"),
            F.round(F.coalesce(F.sum(F.when(is_promo & is_retail, F.col("o.discount_ghs"))), F.lit(0.0)), 2).alias("retail_discount_cost_ghs"),
            F.round(F.coalesce(F.sum(F.when(is_promo & is_retail, F.col("o.net_ghs"))), F.lit(0.0)), 2).alias("retail_revenue_ghs"),
            F.countDistinct(F.when(is_comp, F.struct(F.col("w.week_offset"), F.col("o.order_id")))).alias("c_orders_sum"),
            F.round(F.coalesce(F.sum(F.when(is_comp, F.col("o.discount_ghs"))), F.lit(0.0)), 2).alias("c_disc_sum"),
            F.round(F.coalesce(F.sum(F.when(is_comp, F.col("o.net_ghs"))), F.lit(0.0)), 2).alias("c_rev_sum"),
            F.countDistinct(F.when(is_comp & is_retail, F.struct(F.col("w.week_offset"), F.col("o.order_id")))).alias("c_ret_orders_sum"),
            F.round(F.coalesce(F.sum(F.when(is_comp & is_retail, F.col("o.net_ghs"))), F.lit(0.0)), 2).alias("c_ret_rev_sum"),
        )
    )

    out = (
        promos.join(ev_agg, "promo_code", "left")
        .join(od_agg, "promo_code", "left")
        .join(comp_counts, "promo_code")
        .na.fill(0, [
            "views", "cart_adds", "purchases", "c_views_sum", "c_carts_sum", "c_purchases_sum",
            "orders", "gross_revenue_ghs", "discount_cost_ghs", "revenue_ghs",
            "retail_orders", "retail_discount_cost_ghs", "retail_revenue_ghs",
            "c_orders_sum", "c_disc_sum", "c_rev_sum", "c_ret_orders_sum", "c_ret_rev_sum",
        ])
        .withColumn("view_to_buy", F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)))
        .withColumn("comp_avg_views", F.round(F.col("c_views_sum") / F.col("comp_days_used"), 1))
        .withColumn("comp_avg_cart_adds", F.round(F.col("c_carts_sum") / F.col("comp_days_used"), 1))
        .withColumn("comp_avg_purchases", F.round(F.col("c_purchases_sum") / F.col("comp_days_used"), 1))
        .withColumn("comp_avg_orders", F.round(F.col("c_orders_sum") / F.col("comp_days_used"), 1))
        .withColumn("comp_avg_discount_ghs", F.round(F.col("c_disc_sum") / F.col("comp_days_used"), 2))
        .withColumn("comp_avg_revenue_ghs", F.round(F.col("c_rev_sum") / F.col("comp_days_used"), 2))
        .withColumn("comp_avg_retail_orders", F.round(F.col("c_ret_orders_sum") / F.col("comp_days_used"), 1))
        .withColumn("comp_avg_retail_revenue_ghs", F.round(F.col("c_ret_rev_sum") / F.col("comp_days_used"), 2))
        .withColumn("orders_lift_abs", F.round(F.col("orders") - F.col("comp_avg_orders"), 1))
        .withColumn("orders_lift_pct", F.when(F.col("comp_avg_orders") > 0, F.round((F.col("orders") / F.col("comp_avg_orders") - 1.0) * 100.0, 1)))
        .withColumn("revenue_lift_abs_ghs", F.round(F.col("revenue_ghs") - F.col("comp_avg_revenue_ghs"), 2))
        .withColumn("revenue_lift_pct", F.when(F.col("comp_avg_revenue_ghs") > 0, F.round((F.col("revenue_ghs") / F.col("comp_avg_revenue_ghs") - 1.0) * 100.0, 1)))
        .withColumn("retail_revenue_lift_ghs", F.round(F.col("retail_revenue_ghs") - F.col("comp_avg_retail_revenue_ghs"), 2))
        .withColumn("retail_revenue_lift_pct", F.when(F.col("comp_avg_retail_revenue_ghs") > 0, F.round((F.col("retail_revenue_ghs") / F.col("comp_avg_retail_revenue_ghs") - 1.0) * 100.0, 1)))
        .drop("c_views_sum", "c_carts_sum", "c_purchases_sum", "c_orders_sum", "c_disc_sum", "c_rev_sum", "c_ret_orders_sum", "c_ret_rev_sum")
        .orderBy("starts_at_local", "promo_code")
    )

    rows = out.collect()
    out_count = len(rows)
    if out_count != n_promos:
        raise SystemExit(f"PROMO JOIN MULTIPLICATION: expected {n_promos} rows, got {out_count}")

    promo_tbl = tbl(ns, "promo_performance")
    spark.createDataFrame(rows, out.schema).writeTo(promo_tbl).using("iceberg").createOrReplace()
    print(f"[promo] wrote {out_count} promotions to {promo_tbl}")
    for r in rows[:5]:
        print(" ", r.asDict())


# ----------------------------------------------------------------------------
# MAINTAIN: compaction, snapshot expiry, orphan clean-up, with the effect shown.
# ----------------------------------------------------------------------------
HOT_REWRITE_START = "2026-07-03 00:00:00"  # hot 90 days before HISTORY_END


def maintain(spark, raw_dir, ns):
    now = datetime.now()
    for suffix in ("events", "order_lines", "rejects"):
        t = tbl(ns, suffix)
        short = f"{ns}.{suffix}"
        stat = lambda: spark.sql(
            f"SELECT (SELECT count(*) FROM {t}.files) AS n, "
            f"(SELECT coalesce(sum(file_size_in_bytes), 0) FROM {t}.files) AS b, "
            f"(SELECT count(*) FROM {t}.snapshots) AS snaps"
        ).first()
        before = stat()
        # On evolved order_lines (mixed month + day specs), compact only the hot 90 days so
        # historical month files (~2.8 MB) are not fractured into ~600 tiny daily files.
        if suffix == "order_lines":
            rw = spark.sql(
                f"CALL {CATALOG}.system.rewrite_data_files(table => '{short}', "
                f"where => \"order_ts >= TIMESTAMP '{HOT_REWRITE_START}'\", "
                f"options => map('min-input-files', '2'))"
            ).first()
        else:
            rw = spark.sql(
                f"CALL {CATALOG}.system.rewrite_data_files(table => '{short}', "
                f"options => map('min-input-files', '2'))"
            ).first()
        ex = spark.sql(f"""CALL {CATALOG}.system.expire_snapshots(table => '{short}',
                      older_than => TIMESTAMP '{now:%Y-%m-%d %H:%M:%S}', retain_last => {RETAIN_LAST_SNAPSHOTS})""").first()
        orphan_cutoff = now - timedelta(hours=ORPHAN_OLDER_THAN_HOURS)
        dry = spark.sql(f"""CALL {CATALOG}.system.remove_orphan_files(table => '{short}',
                       older_than => TIMESTAMP '{orphan_cutoff:%Y-%m-%d %H:%M:%S}', dry_run => true)""").collect()
        spark.sql(f"""CALL {CATALOG}.system.remove_orphan_files(table => '{short}',
                      older_than => TIMESTAMP '{orphan_cutoff:%Y-%m-%d %H:%M:%S}')""")
        after = stat()
        rw_info = rw.asDict() if rw else {}
        ex_info = ex.asDict() if ex else {}
        print(f"{t}: files {before.n} -> {after.n}, bytes {before.b:,} -> {after.b:,}, "
              f"snapshots {before.snaps} -> {after.snaps}, orphan_dry_run={len(dry)}, "
              f"rewrite={rw_info}, expire={ex_info}")


# ----------------------------------------------------------------------------
# VERIFY (Beyond the brief): automated reconciliation, uniqueness & run_log gate.
# ----------------------------------------------------------------------------
def verify(spark, raw_dir, ns):
    import pyarrow.parquet as pq

    failures = []

    # 1. Check run_log for unclosed 'started' runs (mid-write crash / kill indicator)
    unclosed = spark.sql(f"""
        SELECT s.run_id, s.command, s.at
        FROM {tbl(ns, 'run_log')} s
        LEFT ANTI JOIN (
            SELECT DISTINCT run_id FROM {tbl(ns, 'run_log')} WHERE status IN ('ok', 'failed')
        ) d ON s.run_id = d.run_id
        WHERE s.status = 'started' AND s.command NOT LIKE 'verify%'
    """).collect()
    # Note: the currently executing verify run has status='started' until exit, already excluded.
    print(f"[verify] unclosed run_log entries: {len(unclosed)}")
    if unclosed:
        failures.append(f"unclosed run_log entries: {[r.asDict() for r in unclosed]}")

    # 2. Raw Parquet footer count vs Iceberg (curated + rejected) reconciliation
    rejects_df = spark.table(tbl(ns, "rejects"))
    null_reasons = rejects_df.filter(F.col("reason").isNull()).count()
    print(f"[verify] rejects with NULL reason: {null_reasons}")
    if null_reasons:
        failures.append(f"rejects has {null_reasons} rows with NULL reason")

    for src in ("events", "order_lines"):
        era_groups = _discover_era_files(raw_dir, src)
        n_raw = sum(pq.read_metadata(f).num_rows for _, files, _ in era_groups for f in files)
        cur = spark.table(tbl(ns, src))
        n_cur = cur.count()
        n_rej = rejects_df.filter(F.col("src") == src).count()
        delta = n_raw - (n_cur + n_rej)
        print(f"[verify] {src} reconciliation: raw={n_raw:,}, curated={n_cur:,}, rejected={n_rej:,}, delta={delta}")
        if delta != 0:
            failures.append(f"{src} reconciliation mismatch: delta={delta}")

    # 3. 5B streaming contract: primary-key uniqueness in curated tables
    ev_stats = spark.sql(f"SELECT count(*) AS n, count(DISTINCT event_id) AS d FROM {tbl(ns, 'events')}").first()
    od_stats = spark.sql(f"SELECT count(*) AS n, count(DISTINCT order_id, line_no) AS d FROM {tbl(ns, 'order_lines')}").first()
    print(f"[verify] events key uniqueness: rows={ev_stats.n:,}, distinct_event_id={ev_stats.d:,}")
    print(f"[verify] order_lines key uniqueness: rows={od_stats.n:,}, distinct_(order_id,line_no)={od_stats.d:,}")
    if ev_stats.n != ev_stats.d:
        failures.append(f"events duplicate keys: {ev_stats.n - ev_stats.d}")
    if od_stats.n != od_stats.d:
        failures.append(f"order_lines duplicate keys: {od_stats.n - od_stats.d}")

    # 4. Corrections tags & promo_performance integrity (when present)
    refs = {r.name for r in spark.sql(f"SELECT name FROM {tbl(ns, 'order_lines')}.refs").collect()}
    print(f"[verify] order_lines refs: {sorted(refs)}")
    if not {"pre_corrections", "post_corrections"}.issubset(refs):
        failures.append(f"missing correction audit tags in order_lines.refs: {sorted(refs)}")
    else:
        tt = spark.sql(f"""
            SELECT 'pre_corrections' AS tag, COUNT(*) AS rows, SUM(discount_ghs) AS disc
            FROM {tbl(ns, 'order_lines')} VERSION AS OF 'pre_corrections'
            UNION ALL
            SELECT 'post_corrections' AS tag, COUNT(*) AS rows, SUM(discount_ghs) AS disc
            FROM {tbl(ns, 'order_lines')} VERSION AS OF 'post_corrections'
        """).collect()
        for r in tt:
            print(" ", r.asDict())

    promo_tbl = tbl(ns, "promo_performance")
    if spark.catalog.tableExists(promo_tbl):
        pr = spark.sql(f"SELECT count(*) AS n, count(DISTINCT promo_code) AS d FROM {promo_tbl}").first()
        print(f"[verify] promo_performance: rows={pr.n}, distinct_promo_code={pr.d}")
        if pr.n != pr.d or pr.n == 0:
            failures.append(f"promo_performance integrity error: rows={pr.n}, distinct={pr.d}")

    if failures:
        raise SystemExit("VERIFY FAILED:\n  - " + "\n  - ".join(failures))
    print("[verify] ALL CHECKS PASSED")


# ----------------------------------------------------------------------------
# ENTRY POINT: runs a command, times it, and logs started / ok / failed.
# ----------------------------------------------------------------------------
COMMANDS = {
    "build": build,
    "month": month,
    "report": report,
    "corrections": corrections,
    "evolve": evolve,
    "promo": promo,
    "maintain": maintain,
    "verify": verify,
}


RESULTS_DIR = "/home/jovyan/work/results"          # host: work/results
MACHINE = "Spark container: 4 CPUs / 6 GB"


class _Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)

    def flush(self):
        for st in self.streams:
            st.flush()


def start_results(label, raw_dir, ns):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    now = datetime.now()
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in label)
    dataset = os.path.basename(raw_dir.rstrip("/")) or raw_dir
    f = open(f"{RESULTS_DIR}/{now:%Y%m%d_%H%M%S}_{safe}.txt", "w", buffering=1)
    f.write(
        f"command: {label}\nstarted: {now.isoformat(timespec='seconds')}\n"
        f"machine: {MACHINE}\ndataset: {dataset} ({raw_dir}, ns={ns})\n\n"
    )
    sys.stdout = _Tee(sys.__stdout__, f)
    return f


def log_run(spark, ns, run_id, label, status, seconds=None):
    run_log = tbl(ns, "run_log")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {run_log} (run_id string, command string, status string, "
              f"at timestamp, seconds double) USING iceberg")
    row = [(run_id, label, status, datetime.now(), seconds)]
    spark.createDataFrame(row, "run_id string, command string, status string, at timestamp, seconds double") \
         .writeTo(run_log).append()


def main():
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument("--data", default=RAW)
    ap.add_argument("--ns", default=NS)
    ap.add_argument("--mode", default="as-shipped")
    parsed, rest = ap.parse_known_args()
    if not rest or rest[0] not in COMMANDS:
        raise SystemExit(__doc__)

    cmd, args = rest[0], rest[1:]
    label = " ".join(rest) + (f" [ns={parsed.ns}]" if parsed.ns != NS else "")
    f = start_results(label, parsed.data, parsed.ns)
    t0 = time.perf_counter()
    status = "ok"
    try:
        spark = get_spark(f"kk-05a-{cmd}")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{parsed.ns}")
        run_id = uuid.uuid4().hex[:8]
        log_run(spark, parsed.ns, run_id, label, "started")
        try:
            if cmd == "report":
                COMMANDS[cmd](spark, parsed.data, parsed.ns, parsed.mode)
            else:
                COMMANDS[cmd](spark, parsed.data, parsed.ns, *args)
        except BaseException as e:
            log_run(spark, parsed.ns, run_id, label, "failed", time.perf_counter() - t0)
            raise
        secs = time.perf_counter() - t0
        log_run(spark, parsed.ns, run_id, label, "ok", secs)
        print(f"{label}: {secs:.1f} s")
    except BaseException as e:
        status = "failed"
        print(f"error: {e!r}")
        raise
    finally:
        print(f"\nstatus: {status}\nseconds: {time.perf_counter() - t0:.1f}")
        sys.stdout = sys.__stdout__
        f.close()


if __name__ == "__main__":
    main()
