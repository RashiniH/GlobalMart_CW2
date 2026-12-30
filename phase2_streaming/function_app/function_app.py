
"""Phase 2.3 - blob-triggered validation Function (Python v2 programming model).

Trigger : new or updated blob in the `streamingsink` container (Stream Analytics output).
Action  : parse each newline-delimited JSON window row, raise a documented alert when
          AvgMetricValue > 0.75 (Track EVEN: low capacity remaining), and write
          structured log lines that Application Insights stores as traces.

The 0.75 value is a COURSEWORK threshold, not an observed operational policy.

App settings (never hard-code secrets):
    SINK_STORAGE_CONNECTION  connection string of the storage account holding `streamingsink`
    BLOB_TRIGGER_SOURCE      optional: LogsAndContainerScan (default) or EventGrid
Query the logs in Application Insights (Logs):
    traces | where message startswith "WINDOW_ALERT" or message startswith "BLOB_PROCESSED"
"""

# Import json for parsing and formatting JSON data in log messages.
import json

# Import logging to record validation results, alerts and processing information.
import logging

# Import os to read application configuration from environment variables.
import os

# Import the Azure Functions library for defining the Function App and Blob Trigger.
import azure.functions as func

# Import the coursework alert threshold and the function that validates blob contents.
from window_rules import ALERT_THRESHOLD, evaluate_blob

# Create the Azure Functions application using the Python v2 programming model.
app = func.FunctionApp()

# Read the Blob Trigger source configuration from the application settings.
# Use LogsAndContainerScan when no alternative source has been configured.
TRIGGER_SOURCE = os.environ.get("BLOB_TRIGGER_SOURCE", "LogsAndContainerScan")


# Register a Blob Trigger that runs when a blob is created or updated
# in the streamingsink container.
# The storage connection string is obtained from the SINK_STORAGE_CONNECTION setting.
@app.blob_trigger(arg_name="blob", path="streamingsink/{name}",
                  connection="SINK_STORAGE_CONNECTION", source=TRIGGER_SOURCE)
def validate_windows(blob: func.InputStream) -> None:
    # Read the complete contents of the triggered blob.
    raw = blob.read()

    # Check whether the blob contains any data.
    # Log an informational message and stop processing if it is empty.
    if not raw:
        logging.info("BLOB_EMPTY %s", json.dumps({"blob": blob.name}))
        return

    # Decode the blob contents as UTF-8, allowing an optional UTF-8 byte-order mark.
    # Pass the decoded newline-delimited JSON content to the validation function.
    # Malformed content is logged, never raised: raising would make the runtime retry the
    # blob and finally park it in the poison queue.
    result = evaluate_blob(raw.decode("utf-8-sig"))

    # Record each invalid JSON window row or validation error.
    # The structured JSON details identify the source blob, line number and reason.
    for line_no, reason in result["errors"]:
        logging.error("WINDOW_INVALID %s",
                      json.dumps({"blob": blob.name, "line": line_no, "reason": reason}))

    # Record a warning for every window that meets the configured alert condition.
    # Include the blob name and alert details in the structured log message.
    for alert in result["alerts"]:
        logging.warning("WINDOW_ALERT %s", json.dumps({"blob": blob.name, **alert}))

    # Record a summary of the completed blob validation.
    # This includes the blob size, number of processed windows, invalid rows,
    # generated alerts and the threshold used during evaluation.
    logging.info("BLOB_PROCESSED %s", json.dumps({
        "blob": blob.name,
        "bytes": blob.length,
        "windows": result["windows"],
        "invalid_lines": result["invalid_lines"],
        "alerts": len(result["alerts"]),
        "threshold": ALERT_THRESHOLD,
    }))
