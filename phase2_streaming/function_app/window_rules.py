
"""Pure validation and alert logic for the window-file Azure Function (no Azure imports).

INPUT   Newline-delimited JSON written by Azure Stream Analytics: one row per
        (10-second tumbling window, warehouse) with the fields
        category, WindowEnd, EventVolume, AvgMetricValue, MaxLatencyMs.
RULE    Track EVEN: alert when AvgMetricValue > ALERT_THRESHOLD (low capacity remaining).

ALERT_THRESHOLD is a COURSEWORK threshold. It is not an observed operational policy.

Run locally on any window file:
    python window_rules.py path/to/windows.jsonl
"""

# Import json to parse input records and format alert output.
import json

# Import sys to access command-line arguments when running the script locally.
import sys

# Define the coursework threshold for identifying low remaining capacity.
# An alert is generated only when AvgMetricValue is strictly greater than 0.75.
ALERT_THRESHOLD = 0.75

# List the fields that every valid window record must contain.
REQUIRED_FIELDS = ("category", "WindowEnd", "EventVolume", "AvgMetricValue", "MaxLatencyMs")

# Identify the fields that must contain numeric values.
NUMERIC_FIELDS = ("EventVolume", "AvgMetricValue", "MaxLatencyMs")


def _check_row(row):
    """Return a problem description, or None when the row is valid."""

    # Confirm that the decoded JSON value is an object (dictionary).
    if not isinstance(row, dict):
        return "not a JSON object"

    # Identify any required fields that are missing from the record.
    missing = [f for f in REQUIRED_FIELDS if f not in row]

    # Return an error message listing all missing fields.
    if missing:
        return "missing fields: " + ", ".join(missing)

    # Validate that each required numeric field contains an integer or float.
    # Boolean values are excluded because Python treats bool as a subclass of int.
    for field in NUMERIC_FIELDS:
        value = row[field]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return f"{field} is not numeric"

    # EventVolume must be greater than zero because a valid window must contain events.
    if row["EventVolume"] <= 0:
        return "EventVolume must be positive"

    # Check that AvgMetricValue falls within its expected range of 0 to 1.
    if not 0.0 <= row["AvgMetricValue"] <= 1.0:
        return "AvgMetricValue outside [0, 1]"

    # Return None when the record passes all validation checks.
    return None


def parse_windows(text):
    """Parse newline-delimited JSON. Returns (valid_rows, errors); never raises on bad data."""

    # Create separate lists to store valid records and validation errors.
    rows, errors = [], []

    # Process the input one line at a time, using line numbers starting from 1.
    for line_no, line in enumerate(text.splitlines(), start=1):

        # Remove leading and trailing whitespace from the current line.
        line = line.strip()

        # Ignore empty lines rather than treating them as invalid records.
        if not line:
            continue

        # Attempt to decode the current line as a JSON record.
        try:
            row = json.loads(line)

        # Capture JSON syntax errors and record the line number and error message.
        # Continue processing the remaining lines instead of stopping the entire file.
        except json.JSONDecodeError as exc:
            errors.append((line_no, f"invalid JSON: {exc.msg}"))
            continue

        # Apply the field and data-type validation rules to the decoded record.
        problem = _check_row(row)

        # Store invalid records with their corresponding line number and reason.
        if problem:
            errors.append((line_no, problem))

        # Add records that pass all checks to the valid rows list.
        else:
            rows.append(row)

    # Return the successfully validated records and all recorded errors.
    return rows, errors


def evaluate_window(row, threshold=ALERT_THRESHOLD):
    """Return an alert dict when the window breaches the threshold (strictly greater), else None."""

    # Convert the average metric value to a float for the threshold comparison.
    avg = float(row["AvgMetricValue"])

    # Do not generate an alert when the average is equal to or below the threshold.
    if avg <= threshold:
        return None

    # Build a structured alert containing the warehouse, window and metric details.
    # The rule description identifies the threshold as a coursework setting.
    return {
        "alert": "LOW_CAPACITY_REMAINING",
        "category": row["category"],
        "window_end": row["WindowEnd"],
        "avg_metric_value": avg,
        "event_volume": row["EventVolume"],
        "max_latency_ms": row["MaxLatencyMs"],
        "threshold": threshold,
        "rule": f"AvgMetricValue > {threshold} (coursework threshold, not operational policy)",
    }


def evaluate_blob(text, threshold=ALERT_THRESHOLD):
    # Parse the newline-delimited JSON and separate valid records from invalid lines.
    rows, errors = parse_windows(text)

    # Evaluate each valid record and retain only those that produce an alert.
    alerts = [a for a in (evaluate_window(r, threshold) for r in rows) if a]

    # Return a summary containing the number of valid windows, invalid lines,
    # generated alerts and details of any validation errors.
    return {"windows": len(rows), "invalid_lines": len(errors), "alerts": alerts, "errors": errors}


# Run the following section only when this file is executed directly.
# Importing this module from the Azure Function does not execute the CLI code.
if __name__ == "__main__":

    # Check that exactly one input file path has been supplied as a command-line argument.
    if len(sys.argv) != 2:
        raise SystemExit("usage: python window_rules.py <windows.jsonl>")

    # Open the input file using UTF-8 encoding and support an optional byte-order mark.
    with open(sys.argv[1], encoding="utf-8-sig") as f:

        # Read the complete file and apply the same validation and alert logic.
        result = evaluate_blob(f.read())

    # Print a summary of valid windows, invalid lines, alerts and the threshold used.
    print(f"windows={result['windows']} invalid_lines={result['invalid_lines']} "
          f"alerts={len(result['alerts'])} (threshold {ALERT_THRESHOLD})")

    # Display the structured details of every generated alert.
    for alert in result["alerts"]:
        print("ALERT", json.dumps(alert))

    # Display validation errors with their original input line numbers.
    for line_no, reason in result["errors"]:
        print(f"INVALID line {line_no}: {reason}")
