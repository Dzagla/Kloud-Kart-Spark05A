import glob
import os
import statistics
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, DecimalType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

DATA_DIR = "/home/jovyan/data/history"
spark = (
    SparkSession.builder.appName("kk-05a-history-diag")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 1. File inventory
for sub in ("clickstream", "orders", "corrections", "reference"):
    files = [f for f in glob.glob(f"{DATA_DIR}/{sub}/**/*", recursive=True) if os.path.isfile(f)]
    sizes = [os.path.getsize(f) for f in files]
    print(f"INV {sub}: {len(files)} files, {sum(sizes):,} B, median={statistics.median(sizes):,.0f} B")

legacy_cs = sorted(glob.glob(f"{DATA_DIR}/clickstream/year=*/month=*/*.parquet"))
plat_cs = sorted(glob.glob(f"{DATA_DIR}/clickstream/ingest_date=*/*.parquet"))
for label, flist in [("cs_legacy", legacy_cs), ("cs_platform", plat_cs)]:
    sz = [os.path.getsize(f) for f in flist]
    rows = sum(pq.read_metadata(f).num_rows for f in flist)
    print(f"INV {label}: {len(flist)} files, {rows:,} rows, {sum(sz):,} B, median={statistics.median(sz):,.0f} B")

LEGACY_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True), StructField("session_id", StringType(), True),
    StructField("customer_id", LongType(), True), StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True), StructField("event_ts", TimestampType(), True),
    StructField("price_ghs", DoubleType(), True), StructField("device", StringType(), True),
    StructField("city", StringType(), True), StructField("referrer", StringType(), True),
    StructField("order_id", StringType(), True),
])
PLATFORM_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True), StructField("session_id", StringType(), True),
    StructField("customer_id", LongType(), True), StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True), StructField("event_ts", TimestampType(), True),
    StructField("price_pesewas", LongType(), True), StructField("device", StringType(), True),
    StructField("city", StringType(), True), StructField("referrer", StringType(), True),
    StructField("order_id", StringType(), True), StructField("app_version", StringType(), True),
])
LEGACY_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), True), StructField("line_no", IntegerType(), True),
    StructField("customer_id", LongType(), True), StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True), StructField("unit_price_ghs", DecimalType(12, 2), True),
    StructField("discount_ghs", DecimalType(12, 2), True), StructField("promo_code", StringType(), True),
    StructField("order_ts", TimestampType(), True), StructField("channel", StringType(), True),
    StructField("city", StringType(), True), StructField("status", StringType(), True),
    StructField("exported_at", TimestampType(), True),
])
PLATFORM_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), True), StructField("line_no", IntegerType(), True),
    StructField("customer_id", StringType(), True), StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True), StructField("unit_price_ghs", DecimalType(12, 2), True),
    StructField("discount_ghs", DecimalType(12, 2), True), StructField("promo_code", StringType(), True),
    StructField("order_ts", TimestampType(), True), StructField("channel", StringType(), True),
    StructField("city", StringType(), True), StructField("status", StringType(), True),
    StructField("exported_at", TimestampType(), True),
])
PRODUCTS_SCHEMA = StructType([
    StructField("product_id", IntegerType(), True), StructField("product_name", StringType(), True),
    StructField("category", StringType(), True), StructField("subcategory", StringType(), True),
    StructField("brand", StringType(), True), StructField("list_price_ghs", DecimalType(12, 2), True),
    StructField("launched_on", DateType(), True),
])
PROMOS_SCHEMA = StructType([
    StructField("promo_code", StringType(), True), StructField("promo_name", StringType(), True),
    StructField("category", StringType(), True), StructField("hero_product_id", IntegerType(), True),
    StructField("discount_pct", IntegerType(), True), StructField("starts_at_local", StringType(), True),
    StructField("ends_at_local", StringType(), True),
])
CORRECTIONS_SCHEMA = StructType([
    StructField("order_id", StringType(), True), StructField("line_no", IntegerType(), True),
    StructField("correct_discount_ghs", DecimalType(12, 2), True), StructField("reason", StringType(), True),
    StructField("raised_on", StringType(), True),
])

order_files_all = sorted(glob.glob(f"{DATA_DIR}/orders/export_date=*/*.parquet"))
legacy_order_files, platform_order_files = [], []
for f in order_files_all:
    cust_type = str(pq.read_schema(f).field("customer_id").type)
    (legacy_order_files if cust_type == "int64" else platform_order_files).append(f)

ev_legacy = (
    spark.read.schema(LEGACY_EVENTS_SCHEMA).parquet(f"{DATA_DIR}/clickstream/year=*/month=*")
    .withColumn("src_format", F.lit("legacy"))
    .withColumn("price_pesewas", F.lit(None).cast("bigint"))
    .withColumn("app_version", F.lit(None).cast("string"))
    .withColumn("file_path", F.col("_metadata.file_path"))
)
ev_platform = (
    spark.read.schema(PLATFORM_EVENTS_SCHEMA).parquet(f"{DATA_DIR}/clickstream/ingest_date=*")
    .withColumn("src_format", F.lit("platform"))
    .withColumn("price_ghs", F.lit(None).cast("double"))
    .withColumn("file_path", F.col("_metadata.file_path"))
)
events_raw = ev_legacy.unionByName(ev_platform)

od_legacy = (
    spark.read.schema(LEGACY_ORDERS_SCHEMA).parquet(*legacy_order_files)
    .withColumn("src_format", F.lit("legacy"))
    .withColumn("customer_id_str", F.col("customer_id").cast("string"))
    .drop("customer_id").withColumnRenamed("customer_id_str", "customer_id")
    .withColumn("file_path", F.col("_metadata.file_path"))
)
od_platform = (
    spark.read.schema(PLATFORM_ORDERS_SCHEMA).parquet(*platform_order_files)
    .withColumn("src_format", F.lit("platform"))
    .withColumn("file_path", F.col("_metadata.file_path"))
)
orders_raw = od_legacy.unionByName(od_platform)

products = spark.read.schema(PRODUCTS_SCHEMA).parquet(f"{DATA_DIR}/reference/products.parquet")
promos = (
    spark.read.schema(PROMOS_SCHEMA).option("header", True).csv(f"{DATA_DIR}/reference/promotions.csv")
    .withColumn("starts_at_local", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
    .withColumn("ends_at_local", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
)
corrections = (
    spark.read.schema(CORRECTIONS_SCHEMA).option("header", True).csv(f"{DATA_DIR}/corrections/finance_corrections.csv")
    .withColumn("raised_on", F.to_date("raised_on", "yyyy-MM-dd"))
)

print("RAW COUNTS: events=", events_raw.count(), "orders=", orders_raw.count())

# 2. Check customer_id sentinels, nulls & quality in events
print("--- Events customer_id <= 0 or NULL ---")
events_raw.groupBy("src_format").agg(
    F.count("*").alias("total"),
    F.sum(F.when(F.col("customer_id").isNull(), 1).otherwise(0)).alias("null_cust"),
    F.sum(F.when(F.col("customer_id") == 0, 1).otherwise(0)).alias("zero_cust"),
    F.sum(F.when(F.col("customer_id") < 0, 1).otherwise(0)).alias("neg_cust"),
    F.min("customer_id").alias("min_cust"),
    F.max("customer_id").alias("max_cust"),
).show()

print("--- Events quality & out-of-range ---")
events_raw.select(
    F.sum(F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""), 1).otherwise(0)).alias("bad_id"),
    F.sum(F.when(F.col("event_ts").isNull(), 1).otherwise(0)).alias("null_ts"),
    F.sum(F.when(F.col("event_ts") < "2024-10-01", 1).otherwise(0)).alias("before_start"),
    F.sum(F.when(F.col("event_ts") >= "2026-10-01", 1).otherwise(0)).alias("after_end"),
    F.sum(F.when((F.col("price_ghs") < 0) | (F.col("price_pesewas") < 0), 1).otherwise(0)).alias("neg_price"),
).show()

print("--- Events out-of-range breakdown ---")
events_raw.filter("(event_ts < '2024-10-01') OR (event_ts >= '2026-10-01')").groupBy(
    F.date_format("event_ts", "yyyy-MM").alias("ym"), "src_format"
).count().orderBy("ym").show(20)

print("--- Events duplicates ---")
ev_dups = events_raw.groupBy("event_id").agg(
    F.count("*").alias("cnt"),
    F.countDistinct(F.date_format("event_ts", "yyyy-MM")).alias("n_months"),
).filter("cnt > 1")
print("Events dup keys:", ev_dups.count(), "extra:", ev_dups.agg(F.sum(F.col("cnt") - 1)).first()[0],
      "cross-month:", ev_dups.filter("n_months > 1").count())

print("--- Orders quality & duplicates ---")
orders_raw.select(
    F.sum(F.when(F.col("order_id").isNull() | (F.trim("order_id") == ""), 1).otherwise(0)).alias("bad_oid"),
    F.sum(F.when(F.col("order_ts") < "2024-10-01", 1).otherwise(0)).alias("before_start"),
    F.sum(F.when(F.col("order_ts") >= "2026-10-01", 1).otherwise(0)).alias("after_end"),
    F.sum(F.when(F.col("quantity") <= 0, 1).otherwise(0)).alias("qty_le_0"),
    F.sum(F.when(F.col("unit_price_ghs") <= 0, 1).otherwise(0)).alias("price_le_0"),
    F.sum(F.when(F.col("discount_ghs") < 0, 1).otherwise(0)).alias("disc_lt_0"),
    F.sum(F.when(F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"), 1).otherwise(0)).alias("disc_gt_gross"),
).show()

od_dups = orders_raw.groupBy("order_id", "line_no").agg(
    F.count("*").alias("cnt"),
    F.countDistinct(F.date_format("order_ts", "yyyy-MM")).alias("n_months"),
    F.countDistinct("status").alias("n_statuses"),
    F.countDistinct("discount_ghs").alias("n_discounts"),
).filter("cnt > 1")
print("Orders dup keys:", od_dups.count(), "extra:", od_dups.agg(F.sum(F.col("cnt") - 1)).first()[0],
      "cross-month:", od_dups.filter("n_months > 1").count(),
      "status differs:", od_dups.filter("n_statuses > 1").count(),
      "disc differs:", od_dups.filter("n_discounts > 1").count())

# 3. Deep dive into the 1-hour offset (2025-03 to 2026-04) & promo window leakage
purchases = events_raw.filter("event_type = 'purchase'").select("order_id", "event_ts", "device", "src_format").distinct()
ord_hdr = orders_raw.groupBy("order_id").agg(F.min("order_ts").alias("order_ts"), F.first("channel").alias("channel"), F.first("promo_code").alias("promo_code"))
j = purchases.join(ord_hdr, "order_id", "inner").withColumn("diff_s", F.unix_timestamp("event_ts") - F.unix_timestamp("order_ts"))
print("--- 1-hour shift breakdown by channel / device during 2025-03..2026-04 ---")
j.filter("order_ts >= '2025-03-01' AND order_ts < '2026-05-01'").groupBy(
    "channel", "device", (F.col("diff_s") < -1800).alias("shifted_1h")
).count().orderBy("channel", "device", "shifted_1h").show(50)

print("--- Order lines with promo_code vs promo window ---")
orders_raw.filter("promo_code IS NOT NULL AND promo_code != 'FREEGIFT'").join(promos, "promo_code", "left").groupBy(
    "channel",
    (F.col("order_ts") >= F.col("starts_at_local")).alias("after_start"),
    (F.col("order_ts") < F.col("ends_at_local")).alias("before_end"),
    ((F.col("order_ts") >= "2025-03-01") & (F.col("order_ts") < "2026-05-01")).alias("in_bug_window"),
    (F.col("discount_ghs") == 0).alias("zero_disc")
).count().orderBy("in_bug_window", "channel", "after_start", "before_end").show(50)

# 4. Corrections classification on FULL history
print("--- Finance corrections on FULL history ---")
print("total:", corrections.count(), "exact_dups:", corrections.count() - corrections.dropDuplicates().count())
corrections.groupBy("order_id", "line_no").agg(
    F.count("*").alias("n"),
    F.countDistinct("correct_discount_ghs").alias("n_disc"),
    F.collect_list("correct_discount_ghs").alias("discs"),
    F.collect_list("reason").alias("reasons"),
).filter("n > 1").show(30, False)

od_dedup = orders_raw.withColumn("rn", F.row_number().over(Window.partitionBy("order_id", "line_no").orderBy(F.col("exported_at").desc(), F.col("file_path").desc()))).filter("rn = 1")
unmatched = corrections.join(od_dedup, ["order_id", "line_no"], "left_anti")
print("unmatched:", unmatched.count())
unmatched.show(20, False)
matched = corrections.dropDuplicates(["order_id", "line_no"]).join(od_dedup, ["order_id", "line_no"], "inner")
matched.groupBy("status").count().show()
matched.select(
    F.count("*").alias("n_matched"),
    F.sum("discount_ghs").alias("old_disc"),
    F.sum("correct_discount_ghs").alias("new_disc"),
    F.sum(F.col("correct_discount_ghs") - F.col("discount_ghs")).alias("delta_disc"),
    F.sum(F.when(F.col("correct_discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"), 1).otherwise(0)).alias("corr_gt_gross"),
).show()
