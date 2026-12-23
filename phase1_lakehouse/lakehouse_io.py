"""Storage helper for the Phase 1 scripts: local folders (default) or ADLS Gen2 (abfss).

ADLS mode is switched on with the environment variables
    USE_ADLS=1        ADLS_KEY=<storage account key>      (never hard-code the key)
Optional: ADLS_ACCOUNT (default stbdacw2w2053038).
"""
import os

from delta import configure_spark_with_delta_pip

TARGET_ADLS = os.environ.get("USE_ADLS") == "1"
ACCOUNT = os.environ.get("ADLS_ACCOUNT", "stbdacw2w2053038")
HADOOP_AZURE = "org.apache.hadoop:hadoop-azure:3.3.4"


def layer_path(layer, name):
    """Path of table `name` in medallion layer `layer` (bronze, silver or gold)."""
    if TARGET_ADLS:
        return f"abfss://{layer}@{ACCOUNT}.dfs.core.windows.net/{name}"
    return f"lakehouse/{layer}/{name}"


def describe_target():
    if TARGET_ADLS:
        return f"Storage target: ADLS Gen2 account {ACCOUNT} (abfss://<layer>@{ACCOUNT}.dfs.core.windows.net)"
    return "Storage target: local folder lakehouse/<layer>"


def get_spark(builder):
    extra = []
    if TARGET_ADLS:
        key = os.environ.get("ADLS_KEY")
        if not key:
            raise SystemExit("Set ADLS_KEY in the environment (never hard-code it).")
        builder = (builder
                   .config(f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net", key)
                   # keep the key out of the Spark UI Environment tab
                   .config("spark.redaction.regex",
                           "fs.azure.account.key"))
        extra = [HADOOP_AZURE]
    return configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
