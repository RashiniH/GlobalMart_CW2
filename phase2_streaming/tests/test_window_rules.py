"""Unit tests for the Phase 2.3 alert logic. Fixtures are hand-written, not pipeline output."""
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "function_app"))

from window_rules import (ALERT_THRESHOLD, evaluate_blob, evaluate_window,  # noqa: E402
                          parse_windows)


def fixture(name):
    return (HERE / "fixtures" / name).read_text(encoding="utf-8")


def row(avg):
    return {"category": "W1", "WindowEnd": "2026-01-01T10:00:10Z",
            "EventVolume": 10, "AvgMetricValue": avg, "MaxLatencyMs": 1000}


class WindowRuleTests(unittest.TestCase):
    def test_threshold_is_the_documented_coursework_value(self):
        self.assertEqual(ALERT_THRESHOLD, 0.75)

    def test_boundary_is_strictly_greater(self):
        self.assertIsNone(evaluate_window(row(0.75)))
        self.assertIsNotNone(evaluate_window(row(0.7501)))

    def test_normal_windows_raise_no_alert(self):
        result = evaluate_blob(fixture("windows_normal.jsonl"))
        self.assertEqual(result["windows"], 3)
        self.assertEqual(result["alerts"], [])

    def test_stress_windows_raise_alerts(self):
        result = evaluate_blob(fixture("windows_stress.jsonl"))
        self.assertEqual(result["windows"], 4)
        self.assertEqual([a["category"] for a in result["alerts"]], ["W1", "W2", "W3"])

    def test_alert_names_its_rule_and_marks_it_as_coursework(self):
        alert = evaluate_window(row(0.9))
        self.assertEqual(alert["alert"], "LOW_CAPACITY_REMAINING")
        self.assertIn("coursework threshold", alert["rule"])

    def test_malformed_lines_are_reported_not_raised(self):
        result = evaluate_blob(fixture("windows_malformed.jsonl"))
        self.assertEqual(result["windows"], 1)
        self.assertEqual(result["invalid_lines"], 3)
        self.assertEqual(len(result["alerts"]), 1)

    def test_empty_text_is_harmless(self):
        rows, errors = parse_windows("")
        self.assertEqual((rows, errors), ([], []))

    def test_avg_outside_unit_range_is_invalid(self):
        _, errors = parse_windows('{"category":"W1","WindowEnd":"x","EventVolume":1,'
                                  '"AvgMetricValue":1.7,"MaxLatencyMs":1}')
        self.assertEqual(len(errors), 1)


if __name__ == "__main__":
    unittest.main()
