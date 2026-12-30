
# Import Pandas to create a small sample warehouse dataset for testing.
import pandas as pd

# Import the system prompt, context builder and validation function
# from the Phase 4.2 LLM inference module.
from llm_inference import SYSTEM, build_context, validate

# Create a sample DataFrame containing one warehouse inventory record.
# This provides controlled input for testing the LLM output validation logic.
DF = pd.DataFrame([{"Product_ID": "P1", "Warehouse_ID": "W1", "Section_ID": "A01",
                    "Current_Stock_Level": 10, "Stock_Capacity": 100, "Temperature_C": 20.5,
                    "Transport_Delay_sec": 30, "Target": 1}])

# Convert the sample DataFrame into the structured context expected by validate().
CONTEXT = build_context(DF)


# Create a helper function that generates a correctly structured sample response.
# The finding can be changed to test different validation scenarios.
def output(finding):
    return {"key_findings": [finding], "evidence_fields": ["stock_units"],
            "recommended_action": "Review replenishment."}


# Check that a correctly structured response with a supported number passes validation.
def test_valid_output_passes():
    assert validate(output("Stock is 10 units"), CONTEXT) == []


# Check that a response with missing required keys fails validation.
def test_missing_key_fails():
    assert validate({"key_findings": []}, CONTEXT)


# Check that a response containing a number not found in the supplied context fails.
def test_invented_number_fails():
    assert validate(output("Stock is 999 units"), CONTEXT)


# Check that quotation marks in the generated text are rejected.
def test_quotation_fails():
    assert validate(output('A customer said "bad"'), CONTEXT)


# Check that the system prompt explicitly instructs the model not to invent information.
def test_prompt_forbids_invention():
    assert "Never invent" in SYSTEM
