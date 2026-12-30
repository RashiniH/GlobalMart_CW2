
import contextlib
import io
import os
import statistics
import sys
import time
from pyspark.sql import SparkSession, functions as F
from lakehouse_io import TARGET_ADLS, describe_target, get_spark, layer_path

# Configure Python to use the same interpreter for both the Spark driver and workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Define the Silver Delta table location and the output file for execution evidence.
# The evidence path depends on whether the project is using Azure Data Lake Storage.
SILVER = layer_path("silver", "warehouse_iot")
EVIDENCE = ("evidence/phase_1/plans_rdd_vs_df_adls.txt" if TARGET_ADLS
            else "evidence/phase_1/plans_rdd_vs_df.txt")

# Set the low-outcome threshold for the EVEN track.
# A record is considered low-outcome when stock capacity is positive
# and current stock is below 25% of the available capacity.
THRESHOLD = 0.25        # EVEN low-outcome rule: stock / capacity < 0.25, capacity > 0

# Repeat each implementation five times to compare execution performance.
RUNS = 5

# Configure the Spark session with Delta Lake support.
builder = (SparkSession.builder.appName("cw2-plans").master("local[*]")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog",
                   "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.session.timeZone", "UTC"))

# Create the Spark session and reduce unnecessary log output.
spark = get_spark(builder)
spark.sparkContext.setLogLevel("ERROR")

# Store the execution details and results that will be written to the evidence file.
out = [describe_target()]

# Read the required columns from the Silver Delta table.
# Only the fields needed for the low-outcome calculation and grouping are selected.
base = (spark.read.format("delta").load(SILVER)
        .select("category", "Section_ID", "Current_Stock_Level", "Stock_Capacity"))

# Record the number of Silver records and the rule used for identifying low-outcome records.
out.append(f"Silver rows read: {base.count()}")
out.append(f"Low-outcome rule: Stock_Capacity > 0 AND Current_Stock_Level / Stock_Capacity < {THRESHOLD}")


# ---------------- A. Low-level RDD version (map, reduceByKey) ----------------
# Implement the aggregation using Spark's lower-level RDD operations.
def build_rdd():
    # Filter out records with missing stock or capacity values.
    # Also exclude records with zero or negative capacity to avoid invalid division.
    # Retain only records where current stock is below the defined threshold.
    low = base.rdd.filter(
        lambda r: r["Stock_Capacity"] is not None
        and r["Current_Stock_Level"] is not None
        and r["Stock_Capacity"] > 0
        and r["Current_Stock_Level"] / r["Stock_Capacity"] < THRESHOLD)

    # Create key-value pairs using category and Section_ID as the grouping key.
    # Each qualifying record contributes a value of 1 to its group.
    pairs = low.map(lambda r: ((r["category"], r["Section_ID"]), 1))

    # Aggregate the records by key by adding the individual counts together.
    return pairs.reduceByKey(lambda a, b: a + b)


# ---------------- B. Catalyst-optimised DataFrame version ----------------
# Implement the same low-outcome aggregation using the DataFrame API.
def build_df():
    # Filter records using Spark SQL column expressions.
    # Group the qualifying records by category and Section_ID,
    # then calculate the number of records in each group.
    return (base.filter((F.col("Stock_Capacity") > 0)
                        & (F.col("Current_Stock_Level") / F.col("Stock_Capacity") < THRESHOLD))
            .groupBy("category", "Section_ID").count())


# ---------------- Plans ----------------
# Build the RDD aggregation and capture its execution lineage.
# toDebugString() shows the sequence of RDD transformations and dependencies.
rdd_counts = build_rdd()
out.append("\n===== RDD LINEAGE: toDebugString() =====")
out.append(rdd_counts.toDebugString().decode("utf-8"))

# Build the DataFrame aggregation and capture its extended execution plan.
# The extended plan includes the logical and physical plans before execution.
df = build_df()
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    df.explain(extended=True)
out.append("\n===== DATAFRAME: explain(extended=True), before execution =====")
out.append(buf.getvalue())


# ---------------- Timing and result equivalence ----------------
# Measure the execution time of each implementation over the configured number of runs.
def time_runs(builder_fn, collect_fn):
    times = []
    result = None

    # Build and execute the query on each iteration, recording the elapsed time.
    for _ in range(RUNS):
        t0 = time.perf_counter()
        result = collect_fn(builder_fn())
        times.append(time.perf_counter() - t0)

    # Return the final result together with all recorded execution times.
    return result, times


# Execute both implementations five times and collect their results.
rdd_res, rdd_times = time_runs(build_rdd, lambda x: x.collect())
df_rows, df_times = time_runs(build_df, lambda x: x.collect())

# Convert both result sets into dictionaries with the same key structure.
# This allows a direct comparison of the counts produced by each implementation.
rdd_dict = {k: v for k, v in rdd_res}
df_dict = {(r["category"], r["Section_ID"]): r["count"] for r in df_rows}

# Record the number of groups, total qualifying records and whether both results match.
out.append("\n===== RESULT CHECK =====")
out.append(f"Groups (category, Section_ID): RDD={len(rdd_dict)} DataFrame={len(df_dict)}")
out.append(f"Total low-outcome records: RDD={sum(rdd_dict.values())} DataFrame={sum(df_dict.values())}")
out.append(f"Results identical: {rdd_dict == df_dict}")

# Record individual execution times and the median for each implementation.
# The measurements include reading the Delta table.
out.append("\n===== TIMING (seconds, includes reading the Delta table) =====")
out.append("RDD runs:       " + ", ".join(f"{t:.2f}" for t in rdd_times)
           + f" | median {statistics.median(rdd_times):.2f}")
out.append("DataFrame runs: " + ", ".join(f"{t:.2f}" for t in df_times)
           + f" | median {statistics.median(df_times):.2f}")

# Note that the first run may include one-off startup and warm-up overhead.
# The dataset contains only 2,500 rows, so results should be interpreted in that context.
out.append("Note: run 1 of each includes one-off JVM/Python warm-up; dataset is only 2,500 rows.")

# ---------------- Final DataFrame execution plan ----------------
# Execute the DataFrame query before capturing its formatted physical plan.
# This allows Spark to display the final adaptive execution plan where applicable.
df_exec = build_df()
df_exec.collect()

# Capture the formatted execution plan after the query has run.
buf2 = io.StringIO()
with contextlib.redirect_stdout(buf2):
    df_exec.explain(mode="formatted")
out.append("\n===== DATAFRAME: explain(formatted), after execution =====")
out.append(buf2.getvalue())

# Create the evidence directory if it does not already exist.
# Save all captured plans, validation results and timing information to a text file.
os.makedirs(os.path.dirname(EVIDENCE), exist_ok=True)
with open(EVIDENCE, "w") as f:
    f.write("\n".join(out))

# Display the same evidence in the terminal for immediate review.
print("\n".join(out))

# Display the Spark UI address so execution details can be inspected in a browser.
print(f"\nSpark UI is open at {spark.sparkContext.uiWebUrl}")
print("Open it in your browser now: take screenshots of the Jobs, Stages and SQL tabs.")

# Keep Spark running while the user captures the required UI screenshots.
# Press Enter in the terminal after completing the evidence collection.
input("Press Enter here when you have finished, to close Spark... ")

# Stop the Spark session and release the associated resources.
spark.stop()
