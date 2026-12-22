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
import json
import logging
import os

import azure.functions as func

from window_rules import ALERT_THRESHOLD, evaluate_blob

app = func.FunctionApp()

TRIGGER_SOURCE = os.environ.get("BLOB_TRIGGER_SOURCE", "LogsAndContainerScan")


@app.blob_trigger(arg_name="blob", path="streamingsink/{name}",
                  connection="SINK_STORAGE_CONNECTION", source=TRIGGER_SOURCE)
def validate_windows(blob: func.InputStream) -> None:
    raw = blob.read()
    if not raw:
        logging.info("BLOB_EMPTY %s", json.dumps({"blob": blob.name}))
        return

    # Malformed content is logged, never raised: raising would make the runtime retry the
    # blob and finally park it in the poison queue.
    result = evaluate_blob(raw.decode("utf-8-sig"))

    for line_no, reason in result["errors"]:
        logging.error("WINDOW_INVALID %s",
                      json.dumps({"blob": blob.name, "line": line_no, "reason": reason}))
    for alert in result["alerts"]:
        logging.warning("WINDOW_ALERT %s", json.dumps({"blob": blob.name, **alert}))

    logging.info("BLOB_PROCESSED %s", json.dumps({
        "blob": blob.name,
        "bytes": blob.length,
        "windows": result["windows"],
        "invalid_lines": result["invalid_lines"],
        "alerts": len(result["alerts"]),
        "threshold": ALERT_THRESHOLD,
    }))
