import pandas as pd

from llm_inference import SYSTEM, build_context, validate

DF = pd.DataFrame([{"Product_ID": "P1", "Warehouse_ID": "W1", "Section_ID": "A01",
                    "Current_Stock_Level": 10, "Stock_Capacity": 100, "Temperature_C": 20.5,
                    "Transport_Delay_sec": 30, "Target": 1}])
CONTEXT = build_context(DF)


def output(finding):
    return {"key_findings": [finding], "evidence_fields": ["stock_units"],
            "recommended_action": "Review replenishment."}


def test_valid_output_passes():
    assert validate(output("Stock is 10 units"), CONTEXT) == []


def test_missing_key_fails():
    assert validate({"key_findings": []}, CONTEXT)


def test_invented_number_fails():
    assert validate(output("Stock is 999 units"), CONTEXT)


def test_quotation_fails():
    assert validate(output('A customer said "bad"'), CONTEXT)


def test_prompt_forbids_invention():
    assert "Never invent" in SYSTEM