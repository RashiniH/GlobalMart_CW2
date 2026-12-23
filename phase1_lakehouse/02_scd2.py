import os
import sys
import random
from pyspark.sql import SparkSession, Window, functions as F
from delta import DeltaTable
from lakehouse_io import TARGET_ADLS, describe_target, get_spark, layer_path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

BASE = "lakehouse"
SILVER = layer_path("silver", "warehouse_iot")
DIM = layer_path("gold", "dim_product_state")
EVIDENCE = ("evidence/phase_1/scd2_evidence_adls.txt" if TARGET_ADLS
            else "evidence/phase_1/scd2_evidence.txt")
SEED = 42
CHANGE_TS = "2025-01-01 00:00:00"      # SYNTHETIC effective time of the change batch
MAX_PRODUCTS = 500

builder = (SparkSession.builder.appName("cw2-scd2").master("local[*]")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog",
                   "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.session.timeZone", "UTC"))
spark = get_spark(builder)
spark.sparkContext.setLogLevel("ERROR")
out = [describe_target()]


def fmt(df):
    cols = [F.col(c).cast("string").alias(c) if t == "timestamp" else F.col(c)
            for c, t in df.dtypes]
    return [str(r.asDict()) for r in df.select(*cols).collect()]

# ---------- 1. Initial load: one current row per product_id ----------
s = spark.read.format("delta").load(SILVER)
w = (Window.partitionBy("product_id")
     .orderBy(F.col("event_timestamp").desc(), F.col("record_id").desc()))
base = (s.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
        .select("product_id",
                F.col("scd_value").cast("double").alias("scd_value"),
                F.col("event_timestamp").alias("valid_from"),
                F.lit(None).cast("timestamp").alias("valid_to"),
                F.lit(True).alias("is_current"),
                F.lit("native_latest_record").alias("change_origin")))
base.write.format("delta").mode("overwrite").save(DIM)
n_products = spark.read.format("delta").load(DIM).count()
out.append(f"Initial Dim_ProductState rows (one per product_id): {n_products}")

# ---------- 2. Deterministic synthetic change batch ----------
current = (spark.read.format("delta").load(DIM).filter("is_current")
           .select("product_id", "scd_value").orderBy("product_id").collect())
current = current[:MAX_PRODUCTS]
rng = random.Random(SEED)
rows = []
for i, r in enumerate(current):
    old = r["scd_value"]
    if i % 5 == 0:
        new = old                                   # deliberate no-change row
    else:
        new = max(0.0, old + rng.randint(-40, 40))
        if new == old:
            new = old + 1.0
    rows.append((r["product_id"], float(new)))
batch = (spark.createDataFrame(rows, "product_id string, new_value double")
         .withColumn("effective_from", F.to_timestamp(F.lit(CHANGE_TS))))
out.append(f"Change batch size: {batch.count()} (seed={SEED}, effective_from={CHANGE_TS}, SYNTHETIC)")

# ---------- 3. Change detection ----------
dim_cur = (spark.read.format("delta").load(DIM).filter("is_current")
           .select("product_id", F.col("scd_value").alias("old_value")))
changes = (batch.join(dim_cur, "product_id")
           .filter(F.col("new_value") != F.col("old_value")))
n_changes = changes.count()
out.append(f"Products with a changed scd_value: {n_changes} | unchanged (skipped): {batch.count() - n_changes}")

sample_ids = [r["product_id"] for r in changes.orderBy("product_id").limit(3).collect()]
before = (spark.read.format("delta").load(DIM).filter(F.col("product_id").isin(sample_ids))
          .orderBy("product_id", "valid_from"))
out.append("BEFORE (sample products): ")
out += fmt(before)

staged = (changes.select(F.col("product_id").alias("merge_key"), "product_id",
                         "new_value", "effective_from")
          .unionByName(changes.select(F.lit(None).cast("string").alias("merge_key"),
                                      "product_id", "new_value", "effective_from")))

# ---------- 4. ONE atomic Delta MERGE ----------
dim = DeltaTable.forPath(spark, DIM)
(dim.alias("t")
    .merge(staged.alias("s"), "t.product_id = s.merge_key AND t.is_current = true")
    .whenMatchedUpdate(condition="t.scd_value <> s.new_value",
                       set={"is_current": F.lit(False), "valid_to": F.col("s.effective_from")})
    .whenNotMatchedInsert(values={
        "product_id": F.col("s.product_id"),
        "scd_value": F.col("s.new_value"),
        "valid_from": F.col("s.effective_from"),
        "valid_to": F.lit(None).cast("timestamp"),
        "is_current": F.lit(True),
        "change_origin": F.lit("synthetic_change_batch")})
    .execute())

after_df = spark.read.format("delta").load(DIM)
after = (after_df.filter(F.col("product_id").isin(sample_ids))
         .orderBy("product_id", "valid_from"))
out.append("AFTER (same products): ")
out += fmt(after)

# ---------- 5. Integrity checks ----------
total = after_df.count()
cur_per_product = (after_df.filter("is_current").groupBy("product_id").count()
                   .filter("count > 1").count())
closed_missing_end = after_df.filter("is_current = false AND valid_to IS NULL").count()
current_with_end = after_df.filter("is_current = true AND valid_to IS NOT NULL").count()
out.append(f"Total rows after merge: {total} (expected {n_products + n_changes})")
out.append(f"Products with more than one current row: {cur_per_product} (expected 0)")
out.append(f"Closed rows missing valid_to: {closed_missing_end} (expected 0)")
out.append(f"Current rows with valid_to set: {current_with_end} (expected 0)")

hist = dim.history().select("version", "timestamp", "operation", "operationMetrics").collect()
out.append("Delta history:")
for h in hist:
    out.append(f"  v{h['version']} {h['operation']} {dict(h['operationMetrics'])}")

os.makedirs(os.path.dirname(EVIDENCE), exist_ok=True)
with open(EVIDENCE, "w") as f:
    f.write("\n".join(out))
print("\n".join(out))
spark.stop()
