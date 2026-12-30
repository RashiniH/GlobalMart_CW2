
"""Unit tests for the Phase 2.3 alert logic. Fixtures are hand-written, not pipeline output."""

# Import sys to configure the module search path for the test file.
import sys

# Import unittest to define and execute automated unit tests.
import unittest

# Import Path to work with file and directory paths.
from pathlib import Path

# Identify the directory containing this test file.
HERE = Path(__file__).resolve().parent

# Add the Azure Function application directory to the Python module search path.
# This allows the tests to import window_rules.py from the function_app folder.
sys.path.insert(0, str(HERE.parent / "function_app"))

# Import the alert threshold and the functions being tested.
# noqa: E402 prevents Ruff from reporting the import as incorrectly positioned,
# because the module search path is configured immediately above.
from window_rules import (ALERT_THRESHOLD, evaluate_blob, evaluate_window,  # noqa: E402
                          parse_windows)


# Load a hand-written JSONL test fixture from the fixtures directory.
# Fixtures provide sample normal, stress and malformed window records.
def fixture(name):
    return (HERE / "fixtures" / name).read_text(encoding="utf-8")


# Create a standard test window record with a configurable average metric value.
# Other fields use fixed sample values so individual tests can focus on the threshold.
def row(avg):
    return {"category": "W1", "WindowEnd": "2026-01-01T10:00:10Z",
            "EventVolume": 10, "AvgMetricValue": avg, "MaxLatencyMs": 1000}


# Group the Phase 2.3 validation and alert tests into a unittest test case.
class WindowRuleTests(unittest.TestCase):

    # Confirm that the alert threshold matches the documented coursework value.
    def test_threshold_is_the_documented_coursework_value(self):
        self.assertEqual(ALERT_THRESHOLD, 0.75)

    # Verify that the threshold comparison is strict.
    # A value equal to 0.75 should not trigger an alert, while a higher value should.
    def test_boundary_is_strictly_greater(self):
        self.assertIsNone(evaluate_window(row(0.75)))
        self.assertIsNotNone(evaluate_window(row(0.7501)))

    # Check that normal window records are processed successfully without generating alerts.
    # The fixture is expected to contain three valid windows.
    def test_normal_windows_raise_no_alert(self):
        result = evaluate_blob(fixture("windows_normal.jsonl"))
        self.assertEqual(result["windows"], 3)
        self.assertEqual(result["alerts"], [])

    # Check that stress window records exceeding the threshold generate alerts.
    # Verify that alerts are generated for warehouses W1, W2 and W3.
    def test_stress_windows_raise_alerts(self):
        result = evaluate_blob(fixture("windows_stress.jsonl"))
        self.assertEqual(result["windows"], 4)
        self.assertEqual([a["category"] for a in result["alerts"]], ["W1", "W2", "W3"])

    # Verify that an alert contains the expected alert name and rule description.
    # The rule description must identify the threshold as a coursework setting.
    def test_alert_names_its_rule_and_marks_it_as_coursework(self):
        alert = evaluate_window(row(0.9))
        self.assertEqual(alert["alert"], "LOW_CAPACITY_REMAINING")
        self.assertIn("coursework threshold", alert["rule"])

    # Confirm that malformed input lines are reported as validation errors
    # rather than causing the entire blob evaluation to raise an exception.
    # The fixture is expected to contain one valid window and three invalid lines.
    def test_malformed_lines_are_reported_not_raised(self):
        result = evaluate_blob(fixture("windows_malformed.jsonl"))
        self.assertEqual(result["windows"], 1)
        self.assertEqual(result["invalid_lines"], 3)
        self.assertEqual(len(result["alerts"]), 1)

    # Verify that an empty input string is handled safely.
    # No valid records or validation errors should be returned.
    def test_empty_text_is_harmless(self):
        rows, errors = parse_windows("")
        self.assertEqual((rows, errors), ([], []))

    # Confirm that AvgMetricValue values outside the permitted 0-to-1 range
    # are rejected during input validation.
    def test_avg_outside_unit_range_is_invalid(self):
        _, errors = parse_windows('{"category":"W1","WindowEnd":"x","EventVolume":1,'
                                  '"AvgMetricValue":1.7,"MaxLatencyMs":1}')
        self.assertEqual(len(errors), 1)


# Run the unit tests when this file is executed directly.
# Importing this test module from another file will not automatically start the tests.
if __name__ == "__main__":
    unittest.main()
