import os
import sys
from pyspark.sql import SparkSession, Window, functions as F
from delta import configure_spark_with_delta_pip

os.environ["PYSPARK_PYTHON"] = sys.executable          # avoids Windows worker errors
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

RAW = "data/raw/warehouse_iot_dataset.csv"
DATASET = "colabsss/warehouse-iot-multi-source-operations-data"
ACCOUNT = "stbdacw2w2053038"
USE_ADLS = os.environ.get("USE_ADLS") == "1"
EVIDENCE = ("evidence/phase_1/counts_medallion_adls.txt" if USE_ADLS
            else "evidence/phase_1/counts_medallion.txt")


def path(layer):
    if USE_ADLS:
        return f"abfss://{layer}@{ACCOUNT}.dfs.core.windows.net/warehouse_iot"
    return f"lakehouse/{layer}/warehouse_iot"

builder = (SparkSession.builder.appName("cw2-medallion").master("local[*]")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog",
                   "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.session.timeZone", "UTC"))
extra = []
if USE_ADLS:
    builder = builder.config(
        f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net",
        os.environ["ADLS_KEY"])
    extra = ["org.apache.hadoop:hadoop-azure:3.3.4"]   # ADLS driver
spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
log = []
log.append("Paths: " + ", ".join(path(x) for x in ("bronze", "silver", "gold")))

# ---------------- BRONZE: native columns, all strings, plus provenance ----------------
raw = (spark.read.option("header", True).option("inferSchema", False).csv(RAW))
order_w = Window.orderBy(F.monotonically_increasing_id())
bronze = (raw
    .withColumn("source_row_number", F.row_number().over(order_w))
    .withColumn("ingest_timestamp", F.current_timestamp())
    .withColumn("source_file", F.lit("warehouse_iot_dataset.csv"))
    .withColumn("source_dataset", F.lit(DATASET)))
bronze.write.format("delta").mode("overwrite").save(path("bronze"))
n_bronze = spark.read.format("delta").load(path("bronze")).count()
log.append(f"Bronze rows: {n_bronze}")
log.append("Bronze columns: " + ", ".join(bronze.columns))

# ---------------- SILVER ----------------
b = spark.read.format("delta").load(path("bronze"))
silver = (b
    # typed native fields (names kept for auditability)
    .withColumn("Current_Stock_Level", F.col("Current_Stock_Level").cast("double"))
    .withColumn("Stock_Capacity", F.col("Stock_Capacity").cast("double"))
    .withColumn("Temperature_C", F.col("Temperature_C").cast("double"))
    .withColumn("Humidity_%", F.col("`Humidity_%`").cast("double"))
    .withColumn("Order_Quantity", F.col("Order_Quantity").cast("double"))
    .withColumn("Order_Fulfillment_Time_sec", F.col("Order_Fulfillment_Time_sec").cast("double"))
    .withColumn("Transport_Delay_sec", F.col("Transport_Delay_sec").cast("double"))
    .withColumn("Actual_Demand", F.col("Actual_Demand").cast("double"))
    # Table 3 derived columns
    .withColumn("record_id", F.sha2(F.concat_ws("|", F.col("source_file"),
                F.col("source_row_number").cast("string")), 256))
    .withColumn("product_id", F.trim(F.col("Product_ID")).cast("string"))
    .withColumn("category", F.trim(F.col("Warehouse_ID")).cast("string"))
    .withColumn("primary_metric", F.col("Current_Stock_Level"))
    .withColumn("secondary_metric", F.col("Order_Fulfillment_Time_sec"))
    .withColumn("target_label", F.col("Target").cast("int"))
    .withColumn("event_timestamp", F.to_timestamp("Timestamp", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("scd_value", F.col("Current_Stock_Level"))
    # GENERATED text, built only from native values
    .withColumn("summary_context", F.concat_ws(" ",
        F.lit("Warehouse"), F.col("Warehouse_ID"), F.lit("section"), F.col("Section_ID"),
        F.lit("holds"), F.col("Current_Stock_Level").cast("int"),
        F.lit("units against a capacity of"), F.col("Stock_Capacity").cast("int"),
        F.lit("at"), F.col("Temperature_C"), F.lit("degrees Celsius with a transport delay of"),
        F.col("Transport_Delay_sec").cast("int"), F.lit("seconds.")))
    .withColumn("summary_context_origin", F.lit("generated_from_native_fields")))

n_in = silver.count()
valid = silver.filter(F.col("product_id").isNotNull() & (F.col("product_id") != ""))
n_out = valid.count()
n_unique = valid.select("record_id").distinct().count()
log.append(f"Silver in: {n_in} | rejected (null/empty product_id): {n_in - n_out} | out: {n_out}")
log.append(f"Silver record_id unique: {n_unique == n_out} ({n_unique} distinct)")
log.append(f"Silver null event_timestamp: {valid.filter(F.col('event_timestamp').isNull()).count()}")
log.append(f"Silver null target_label: {valid.filter(F.col('target_label').isNull()).count()}")
log.append(f"Distinct warehouses (partitions): {valid.select('category').distinct().count()}")

(valid.write.format("delta").mode("overwrite").partitionBy("category")
      .save(path("silver")))

# ---------------- GOLD ----------------
s = spark.read.format("delta").load(path("silver"))
gold = (s.groupBy("category", "product_id").agg(
    F.count("*").alias("record_count"),
    F.avg("primary_metric").alias("avg_stock_level_units"),
    F.avg("secondary_metric").alias("avg_fulfillment_time_sec"),
    F.avg("target_label").alias("at_risk_rate")))
gold.write.format("delta").mode("overwrite").save(path("gold"))
log.append(f"Gold groups (category x product_id): {gold.count()}")

# class balance, useful later for AutoML
bal = s.groupBy("target_label").count().orderBy("target_label").collect()
log.append("Target balance: " + ", ".join(f"{r['target_label']}={r['count']}" for r in bal))

os.makedirs(os.path.dirname(EVIDENCE), exist_ok=True)
with open(EVIDENCE, "w") as f:
    f.write("\n".join(log))
print("\n".join(log))
gold.show(5, truncate=False)
spark.stop()
