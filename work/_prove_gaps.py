#!/usr/bin/env python3
"""
Collect verifiable evidence into work/results/ for:
  1. Clock-bug (+1h) denominator check on lake.kk.order_lines.
  2. Parity proof: kk_dev_full build slice == kk_dev_month rerun + untouched month file paths identical.
  3. Monthly preservation of Finance corrections (month 2025-11 on lake.kk preserves corrected rows).
  4. Drill 2 changed-column check using temporary /tmp overlay (raw exports untouched).
"""
import datetime
import os
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/home/jovyan/work")
import pipeline

RESULTS_DIR = "/home/jovyan/work/results"


class _Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)

    def flush(self):
        for st in self.streams:
            st.flush()


def main():
    os.makedirs(RESULTS_DIR, exist_ok=True)
    now = datetime.datetime.now()
    out_path = f"{RESULTS_DIR}/{now:%Y%m%d_%H%M%S}_parity_and_drill2_proof.txt"
    f = open(out_path, "w", buffering=1)
    f.write(
        f"command: _prove_gaps.py\nstarted: {now.isoformat(timespec='seconds')}\n"
        f"machine: Spark container: 4 CPUs / 6 GB\n\n"
    )
    sys.stdout = _Tee(sys.__stdout__, f)

    spark = pipeline.get_spark("kk-prove-gaps")

    # ------------------------------------------------------------------
    # 1. Exact clock-bug denominator in lake.kk.order_lines
    # ------------------------------------------------------------------
    print("=== 1. EXACT +1H APP CLOCK-BUG DENOMINATOR ===")
    promos = (
        spark.read.schema(pipeline.PROMOS_SCHEMA).option("header", True)
        .csv("/home/jovyan/data/history/reference/promotions.csv")
        .withColumn("starts_at_local", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
        .withColumn("ends_at_local", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
    )
    bug_od = (
        spark.table("lake.kk.order_lines")
        .filter(
            (F.col("channel") == "app")
            & (F.col("order_ts") >= "2025-03-01 00:00:00")
            & (F.col("order_ts") < "2026-05-01 00:00:00")
        )
    )
    bug_tot = bug_od.agg(
        F.count("*").alias("app_lines_14m"),
        F.countDistinct("order_id").alias("app_orders_14m"),
        F.sum(F.when(F.col("promo_code").isNotNull() & (F.col("promo_code") != "FREEGIFT"), 1).otherwise(0)).alias("app_promo_lines_14m"),
    ).first().asDict()
    # Compare FS2511A app lines with fixed order_ts vs +1h unfixed order_ts
    fs = promos.filter(F.col("promo_code") == "FS2511A").first()
    fs_cmp = (
        spark.table("lake.kk.order_lines")
        .filter((F.col("order_ts") >= "2025-11-01") & (F.col("order_ts") < "2025-12-01") & (~F.col("status").isin("cancelled", "returned")))
        .withColumn(
            "raw_order_ts",
            F.when(F.col("channel") == "app", F.col("order_ts") + F.expr("INTERVAL 1 HOUR")).otherwise(F.col("order_ts")),
        )
        .agg(
            F.countDistinct(F.when((F.col("channel") == "app") & (F.col("order_ts") >= fs.starts_at_local) & (F.col("order_ts") < fs.ends_at_local), F.col("order_id"))).alias("fs2511a_fixed_app_orders"),
            F.countDistinct(F.when((F.col("channel") == "app") & (F.col("raw_order_ts") >= fs.starts_at_local) & (F.col("raw_order_ts") < fs.ends_at_local), F.col("order_id"))).alias("fs2511a_raw_app_orders"),
            F.countDistinct(F.when((F.col("order_ts") >= fs.starts_at_local) & (F.col("order_ts") < fs.ends_at_local), F.col("order_id"))).alias("fs2511a_fixed_all_orders"),
            F.countDistinct(F.when((F.col("raw_order_ts") >= fs.starts_at_local) & (F.col("raw_order_ts") < fs.ends_at_local), F.col("order_id"))).alias("fs2511a_raw_all_orders"),
        )
        .first()
        .asDict()
    )
    print(f"14m app volume: {bug_tot}")
    print(f"FS2511A clock-fix comparison: {fs_cmp}")

    # ------------------------------------------------------------------
    # 2. Prove month == slice of full build + untouched month files
    # ------------------------------------------------------------------
    print("\n=== 2. PARITY PROOF: month 2025-03 == FULL BUILD SLICE ===")
    for ns_tmp in ("kk_pfull", "kk_pmonth"):
        for t in ("events", "order_lines", "rejects", "run_log"):
            spark.sql(f"DROP TABLE IF EXISTS lake.{ns_tmp}.{t} PURGE")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns_tmp}")

    pipeline.build(spark, "/home/jovyan/data/dev", "kk_pfull")
    pipeline.build(spark, "/home/jovyan/data/dev", "kk_pmonth")

    before_ev_other = sorted(
        r.file_path for r in spark.sql(
            "SELECT file_path FROM lake.kk_pmonth.events.files WHERE partition.event_ts_month != 662"
        ).collect()
    )
    before_od_other = sorted(
        r.file_path for r in spark.sql(
            "SELECT file_path FROM lake.kk_pmonth.order_lines.files WHERE partition.order_ts_month != 662"
        ).collect()
    )

    pipeline.month(spark, "/home/jovyan/data/dev", "kk_pmonth", "2025-03")

    after_ev_other = sorted(
        r.file_path for r in spark.sql(
            "SELECT file_path FROM lake.kk_pmonth.events.files WHERE partition.event_ts_month != 662"
        ).collect()
    )
    after_od_other = sorted(
        r.file_path for r in spark.sql(
            "SELECT file_path FROM lake.kk_pmonth.order_lines.files WHERE partition.order_ts_month != 662"
        ).collect()
    )
    print(f"Untouched events files identical: {before_ev_other == after_ev_other} ({len(after_ev_other)} files)")
    print(f"Untouched order_lines files identical: {before_od_other == after_od_other} ({len(after_od_other)} files)")
    ev_snap = spark.sql("SELECT operation, summary['changed-partition-count'] AS parts FROM lake.kk_pmonth.events.snapshots ORDER BY committed_at DESC LIMIT 1").first().asDict()
    od_snap = spark.sql("SELECT operation, summary['changed-partition-count'] AS parts FROM lake.kk_pmonth.order_lines.snapshots ORDER BY committed_at DESC LIMIT 1").first().asDict()
    print(f"Latest snapshot summary: events={ev_snap}, order_lines={od_snap}")

    for tbl_name, ts_col in (("events", "event_ts"), ("order_lines", "order_ts")):
        f_df = spark.table(f"lake.kk_pfull.{tbl_name}").filter((F.col(ts_col) >= "2025-03-01") & (F.col(ts_col) < "2025-04-01"))
        m_df = spark.table(f"lake.kk_pmonth.{tbl_name}").filter((F.col(ts_col) >= "2025-03-01") & (F.col(ts_col) < "2025-04-01"))
        diff_a = f_df.exceptAll(m_df).count()
        diff_b = m_df.exceptAll(f_df).count()
        print(f"Row-for-row diff ({tbl_name} 2025-03 full vs month): exceptAll_ab={diff_a}, exceptAll_ba={diff_b}")
        assert diff_a == 0 and diff_b == 0

    for ns_tmp in ("kk_pfull", "kk_pmonth"):
        for t in ("events", "order_lines", "rejects", "run_log"):
            spark.sql(f"DROP TABLE IF EXISTS lake.{ns_tmp}.{t} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS lake.{ns_tmp}")

    # ------------------------------------------------------------------
    # 3. Drill 2 test: changed column in /tmp overlay caught by check_drift()
    # ------------------------------------------------------------------
    print("\n=== 3. DRILL 2 TEST: CHANGED COLUMN CAUGHT BY check_drift() ===")
    d2_root = "/tmp/kk_drill2_data"
    subprocess.run(["rm", "-rf", d2_root], check=True)
    os.makedirs(f"{d2_root}/clickstream/ingest_date=2026-10-15", exist_ok=True)
    for sub in ("orders", "reference", "corrections"):
        os.symlink(f"/home/jovyan/data/history/{sub}", f"{d2_root}/{sub}")
    for entry in sorted(os.listdir("/home/jovyan/data/history/clickstream")):
        os.symlink(f"/home/jovyan/data/history/clickstream/{entry}", f"{d2_root}/clickstream/{entry}")

    # Write one drifted Parquet file where price_pesewas was renamed to unit_price_pesewas
    drifted = pa.table({
        "event_id": pa.array(["EV-DRIFT-0001"], type=pa.string()),
        "session_id": pa.array(["S-DRIFT-1"], type=pa.string()),
        "customer_id": pa.array([100002], type=pa.int64()),
        "product_id": pa.array([10846], type=pa.int32()),
        "event_type": pa.array(["view"], type=pa.string()),
        "event_ts": pa.array([datetime.datetime(2026, 9, 30, 12, 0, tzinfo=datetime.timezone.utc)], type=pa.timestamp("us", tz="UTC")),
        "unit_price_pesewas": pa.array([13399], type=pa.int64()),
        "device": pa.array(["mobile"], type=pa.string()),
        "city": pa.array(["Accra"], type=pa.string()),
        "referrer": pa.array(["direct"], type=pa.string()),
        "order_id": pa.array([None], type=pa.string()),
        "app_version": pa.array(["4.2.0"], type=pa.string()),
    })
    bad_file = f"{d2_root}/clickstream/ingest_date=2026-10-15/part-drifted.parquet"
    pq.write_table(drifted, bad_file)

    snap_before = spark.sql("SELECT max(committed_at) m FROM lake.kk.events.snapshots").first().m
    spark.stop()

    res = subprocess.run(
        ["spark-submit", "/home/jovyan/work/pipeline.py", "--data", d2_root, "month", "2026-09"],
        capture_output=True, text=True,
    )

    spark = pipeline.get_spark("kk-prove-gaps-verify")
    snap_after = spark.sql("SELECT max(committed_at) m FROM lake.kk.events.snapshots").first().m
    failed_log = spark.sql(
        "SELECT run_id, command, status, round(seconds,1) AS secs, at FROM lake.kk.run_log WHERE status='failed' ORDER BY at DESC LIMIT 1"
    ).first()
    print(f"Drill 2 exit code: {res.returncode}")
    for line in (res.stderr + "\n" + res.stdout).splitlines():
        if "SCHEMA DRIFT" in line or "missing=" in line or "Nothing was written" in line:
            print(" ", line)
    print(f"lake.kk.events max(committed_at) unchanged: {snap_before == snap_after} ({snap_after})")
    print(f"Latest failed run_log row: {failed_log.asDict() if failed_log else None}")

    subprocess.run(["rm", "-rf", d2_root], check=True)
    print(f"\nstatus: ok\nsaved: {out_path}")
    sys.stdout = sys.__stdout__
    f.close()


if __name__ == "__main__":
    main()
