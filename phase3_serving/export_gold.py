
# Import the required modules for environment configuration and file paths.
import os
import sys
from pathlib import Path

# Configure PySpark to use the same Python interpreter as the current environment.
# This helps avoid Python version mismatches between the driver and workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Import SparkSession to create the Spark application.
# Import the Delta helper to configure Spark with Delta Lake dependencies.
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Build the Spark session configuration for exporting the Gold Delta table.
builder = (
    SparkSession.builder
    # Set a descriptive name for the Spark application.
    .appName("GlobalMartGoldParquetExport")
    # Run Spark locally using all available CPU cores.
    .master("local[*]")
    # Enable the Delta Lake Spark SQL extension.
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    # Register the Delta Lake catalog so Spark can work with Delta tables.
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

# Apply the Delta Lake dependencies and create the Spark session.
spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Reduce Spark log output to show only errors.
spark.sparkContext.setLogLevel("ERROR")

# Define the source Gold Delta table and the destination Parquet export folder.
source = "lakehouse/gold/warehouse_iot"
destination = "phase3_serving/gold_warehouse_iot_parquet"

# Read the curated Gold data from the Delta Lake table.
gold = spark.read.format("delta").load(source)

# Display the number of records in the source Gold table.
print("Source Gold rows:", gold.count())

# Export the Gold data to Parquet format.
# Overwrite mode replaces any existing data in the destination folder.
gold.write.mode("overwrite").parquet(destination)

# Read the exported Parquet data to verify that the export can be accessed.
check = spark.read.parquet(destination)

# Display the exported record count and column names for validation.
print("Exported Parquet rows:", check.count())
print("Exported columns:", check.columns)

# Display the destination folder containing the Parquet export.
print("Export folder:", destination)

# Stop the Spark session and release the associated resources.
spark.stop()
