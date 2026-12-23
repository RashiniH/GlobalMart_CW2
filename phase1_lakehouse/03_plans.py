import contextlib
import io
import os
import statistics
import sys
import time
from pyspark.sql import SparkSession, functions as F
from lakehouse_io import TARGET_ADLS, describe_target, get_spark, layer_path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

SILVER = layer_path("silver", "warehouse_iot")
EVIDENCE = ("evidence/phase_1/plans_rdd_vs_df_adls.txt" if TARGET_ADLS
            else "evidence/phase_1/plans_rdd_vs_df.txt")
THRESHOLD = 0.25        # EVEN low-outcome rule: stock / capacity < 0.25, capacity > 0
RUNS = 5

builder = (SparkSession.builder.appName("cw2-plans").master("local[*]")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog",
                   "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.session.timeZone", "UTC"))
spark = get_spark(builder)
spark.sparkContext.setLogLevel("ERROR")
out = [describe_target()]

base = (spark.read.format("delta").load(SILVER)
        .select("category", "Section_ID", "Current_Stock_Level", "Stock_Capacity"))
out.append(f"Silver rows read: {base.count()}")
out.append(f"Low-outcome rule: Stock_Capacity > 0 AND Current_Stock_Level / Stock_Capacity < {THRESHOLD}")


# ---------------- A. Low-level RDD version (map, reduceByKey) ----------------
def build_rdd():
    low = base.rdd.filter(
        lambda r: r["Stock_Capacity"] is not None
        and r["Current_Stock_Level"] is not None
        and r["Stock_Capacity"] > 0
        and r["Current_Stock_Level"] / r["Stock_Capacity"] < THRESHOLD)
    pairs = low.map(lambda r: ((r["category"], r["Section_ID"]), 1))
    return pairs.reduceByKey(lambda a, b: a + b)


# ---------------- B. Catalyst-optimised DataFrame version ----------------
def build_df():
    return (base.filter((F.col("Stock_Capacity") > 0)
                        & (F.col("Current_Stock_Level") / F.col("Stock_Capacity") < THRESHOLD))
            .groupBy("category", "Section_ID").count())


# ---------------- Plans ----------------
rdd_counts = build_rdd()
out.append("\n===== RDD LINEAGE: toDebugString() =====")
out.append(rdd_counts.toDebugString().decode("utf-8"))

df = build_df()
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    df.explain(extended=True)
out.append("\n===== DATAFRAME: explain(extended=True), before execution =====")
out.append(buf.getvalue())


# ---------------- Timing and result equivalence ----------------
def time_runs(builder_fn, collect_fn):
    times = []
    result = None
    for _ in range(RUNS):
        t0 = time.perf_counter()
        result = collect_fn(builder_fn())
        times.append(time.perf_counter() - t0)
    return result, times


rdd_res, rdd_times = time_runs(build_rdd, lambda x: x.collect())
df_rows, df_times = time_runs(build_df, lambda x: x.collect())

rdd_dict = {k: v for k, v in rdd_res}
df_dict = {(r["category"], r["Section_ID"]): r["count"] for r in df_rows}
out.append("\n===== RESULT CHECK =====")
out.append(f"Groups (category, Section_ID): RDD={len(rdd_dict)} DataFrame={len(df_dict)}")
out.append(f"Total low-outcome records: RDD={sum(rdd_dict.values())} DataFrame={sum(df_dict.values())}")
out.append(f"Results identical: {rdd_dict == df_dict}")

out.append("\n===== TIMING (seconds, includes reading the Delta table) =====")
out.append("RDD runs:       " + ", ".join(f"{t:.2f}" for t in rdd_times)
           + f" | median {statistics.median(rdd_times):.2f}")
out.append("DataFrame runs: " + ", ".join(f"{t:.2f}" for t in df_times)
           + f" | median {statistics.median(df_times):.2f}")
out.append("Note: run 1 of each includes one-off JVM/Python warm-up; dataset is only 2,500 rows.")

# plan after execution (shows the final adaptive plan)
df_exec = build_df()
df_exec.collect()
buf2 = io.StringIO()
with contextlib.redirect_stdout(buf2):
    df_exec.explain(mode="formatted")
out.append("\n===== DATAFRAME: explain(formatted), after execution =====")
out.append(buf2.getvalue())

os.makedirs(os.path.dirname(EVIDENCE), exist_ok=True)
with open(EVIDENCE, "w") as f:
    f.write("\n".join(out))
print("\n".join(out))

print(f"\nSpark UI is open at {spark.sparkContext.uiWebUrl}")
print("Open it in your browser now: take screenshots of the Jobs, Stages and SQL tabs.")
input("Press Enter here when you have finished, to close Spark... ")
spark.stop()
