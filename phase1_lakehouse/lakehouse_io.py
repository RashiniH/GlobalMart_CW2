
"""Storage helper for the Phase 1 scripts: local folders (default) or ADLS Gen2 (abfss).

ADLS mode is switched on with the environment variables
    USE_ADLS=1        ADLS_KEY=<storage account key>      (never hard-code the key)
Optional: ADLS_ACCOUNT (default stbdacw2w2053038).
"""

# Import os to access environment variables used for storage configuration.
import os

# Import the Delta Lake helper used to configure Spark with Delta support.
from delta import configure_spark_with_delta_pip

# Determine whether the project should use Azure Data Lake Storage Gen2.
# ADLS mode is enabled only when the USE_ADLS environment variable is set to "1".
# Otherwise, the scripts use local folders for storage.
TARGET_ADLS = os.environ.get("USE_ADLS") == "1"

# Read the Azure Storage account name from the environment.
# Use the default account name when ADLS_ACCOUNT has not been configured.
ACCOUNT = os.environ.get("ADLS_ACCOUNT", "stbdacw2w2053038")

# Specify the Hadoop Azure connector dependency required for ADLS Gen2 access.
HADOOP_AZURE = "org.apache.hadoop:hadoop-azure:3.3.4"


def layer_path(layer, name):
    """Path of table `name` in medallion layer `layer` (bronze, silver or gold)."""

    # Construct an ABFSS path when Azure Data Lake Storage is enabled.
    # The layer name is used as the container name and the table name as its directory.
    if TARGET_ADLS:
        return f"abfss://{layer}@{ACCOUNT}.dfs.core.windows.net/{name}"

    # Otherwise, return the corresponding local lakehouse directory.
    return f"lakehouse/{layer}/{name}"


def describe_target():
    # Return a description of the configured ADLS Gen2 storage destination.
    if TARGET_ADLS:
        return f"Storage target: ADLS Gen2 account {ACCOUNT} (abfss://<layer>@{ACCOUNT}.dfs.core.windows.net)"

    # Identify local folder storage when ADLS mode is disabled.
    return "Storage target: local folder lakehouse/<layer>"


def get_spark(builder):
    # Prepare a list for additional Spark dependencies.
    # The Azure connector is added only when ADLS storage is enabled.
    extra = []

    if TARGET_ADLS:
        # Retrieve the storage account access key from the environment.
        # Keeping credentials outside the source code avoids hard-coding secrets.
        key = os.environ.get("ADLS_KEY")

        # Stop execution if the required ADLS access key has not been provided.
        if not key:
            raise SystemExit("Set ADLS_KEY in the environment (never hard-code it).")

        # Configure Spark to authenticate with the ADLS Gen2 storage account.
        # Set the redaction pattern to help prevent the storage key from
        # being displayed in the Spark UI Environment tab.
        builder = (builder
                   .config(f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net", key)
                   # keep the key out of the Spark UI Environment tab
                   .config("spark.redaction.regex",
                           "fs.azure.account.key"))

        # Add the Hadoop Azure connector required for ADLS Gen2 connectivity.
        extra = [HADOOP_AZURE]

    # Configure Delta Lake support, include any required additional dependencies,
    # and create or retrieve the active Spark session.
    return configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
