"""Pure validation and alert logic for the window-file Azure Function (no Azure imports).

INPUT   Newline-delimited JSON written by Azure Stream Analytics: one row per
        (10-second tumbling window, warehouse) with the fields
        category, WindowEnd, EventVolume, AvgMetricValue, MaxLatencyMs.
RULE    Track EVEN: alert when AvgMetricValue > ALERT_THRESHOLD (low capacity remaining).

ALERT_THRESHOLD is a COURSEWORK threshold. It is not an observed operational policy.

Run locally on any window file:
    python window_rules.py path/to/windows.jsonl
"""
import json
import sys

ALERT_THRESHOLD = 0.75
REQUIRED_FIELDS = ("category", "WindowEnd", "EventVolume", "AvgMetricValue", "MaxLatencyMs")
NUMERIC_FIELDS = ("EventVolume", "AvgMetricValue", "MaxLatencyMs")


def _check_row(row):
    """Return a problem description, or None when the row is valid."""
    if not isinstance(row, dict):
        return "not a JSON object"
    missing = [f for f in REQUIRED_FIELDS if f not in row]
    if missing:
        return "missing fields: " + ", ".join(missing)
    for field in NUMERIC_FIELDS:
        value = row[field]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return f"{field} is not numeric"
    if row["EventVolume"] <= 0:
        return "EventVolume must be positive"
    if not 0.0 <= row["AvgMetricValue"] <= 1.0:
        return "AvgMetricValue outside [0, 1]"
    return None


def parse_windows(text):
    """Parse newline-delimited JSON. Returns (valid_rows, errors); never raises on bad data."""
    rows, errors = [], []
    for line_no, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as exc:
            errors.append((line_no, f"invalid JSON: {exc.msg}"))
            continue
        problem = _check_row(row)
        if problem:
            errors.append((line_no, problem))
        else:
            rows.append(row)
    return rows, errors


def evaluate_window(row, threshold=ALERT_THRESHOLD):
    """Return an alert dict when the window breaches the threshold (strictly greater), else None."""
    avg = float(row["AvgMetricValue"])
    if avg <= threshold:
        return None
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
    rows, errors = parse_windows(text)
    alerts = [a for a in (evaluate_window(r, threshold) for r in rows) if a]
    return {"windows": len(rows), "invalid_lines": len(errors), "alerts": alerts, "errors": errors}


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python window_rules.py <windows.jsonl>")
    with open(sys.argv[1], encoding="utf-8-sig") as f:
        result = evaluate_blob(f.read())
    print(f"windows={result['windows']} invalid_lines={result['invalid_lines']} "
          f"alerts={len(result['alerts'])} (threshold {ALERT_THRESHOLD})")
    for alert in result["alerts"]:
        print("ALERT", json.dumps(alert))
    for line_no, reason in result["errors"]:
        print(f"INVALID line {line_no}: {reason}")
