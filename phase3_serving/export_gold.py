import os
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (
    SparkSession.builder
    .appName("GlobalMartGoldParquetExport")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

source = "lakehouse/gold/warehouse_iot"
destination = "phase3_serving/gold_warehouse_iot_parquet"

gold = spark.read.format("delta").load(source)

print("Source Gold rows:", gold.count())

gold.write.mode("overwrite").parquet(destination)

check = spark.read.parquet(destination)

print("Exported Parquet rows:", check.count())
print("Exported columns:", check.columns)
print("Export folder:", destination)

spark.stop()
