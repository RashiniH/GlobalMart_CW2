
"""Phase 4.2: grounded JSON summary of 10 warehouse records with a Foundry model."""

# Import modules for command-line arguments, JSON handling, environment variables and validation.
import argparse
import json
import os
import re
from pathlib import Path

# Import Pandas to load and filter the warehouse dataset.
import pandas as pd

# Define the exact JSON keys expected in the model's response.
KEYS = {"key_findings", "evidence_fields", "recommended_action"}

# Define a pattern for extracting numerical values from text.
# This is used to check whether the model has introduced numbers
# that are not present in the supplied warehouse data.
NUMBER = re.compile(r"(?<![A-Za-z0-9_.])\d+(?:\.\d+)?")

# Define the system instructions for the language model.
# The model must use only the supplied data, avoid invented information,
# and return a JSON response with the required structure.
SYSTEM = (
    "You summarise warehouse inventory records. Use only the data supplied. "
    "Never invent quotations, sensor measurements or other numbers, and do not calculate "
    "new numbers. Do not use quotation marks. Reply with JSON only, with exactly these keys: "
    "key_findings (list of short strings), evidence_fields (list of field names taken from "
    "the data), recommended_action (string).")


# Prepare a structured context containing individual warehouse records and aggregate metrics.
def build_context(df):
    # Convert each selected DataFrame row into a dictionary containing
    # the relevant product, warehouse, inventory and operational information.
    records = [{
        "product_id": r.Product_ID, "warehouse": r.Warehouse_ID, "section": r.Section_ID,
        "stock_units": int(r.Current_Stock_Level), "capacity_units": int(r.Stock_Capacity),
        "temperature_c": float(r.Temperature_C), "delay_s": int(r.Transport_Delay_sec),

        # Assign an inventory status based on the existing Target label.
        "inventory_status": "at_risk" if r.Target == 1 else "normal",
    } for r in df.itertuples()]

    # Calculate aggregate statistics for the selected warehouse records.
    # Average values are rounded to one decimal place.
    totals = {
        "record_count": len(df),
        "at_risk_count": int(df["Target"].sum()),
        "avg_stock_units": round(float(df["Current_Stock_Level"].mean()), 1),
        "avg_capacity_units": round(float(df["Stock_Capacity"].mean()), 1),
        "avg_temperature_c": round(float(df["Temperature_C"].mean()), 1),
        "avg_delay_s": round(float(df["Transport_Delay_sec"].mean()), 1),
    }

    # Create a concise text summary using the calculated aggregate values.
    summary = (f"{totals['record_count']} records, {totals['at_risk_count']} at risk, "
               f"average stock {totals['avg_stock_units']} units of average capacity "
               f"{totals['avg_capacity_units']}, average temperature "
               f"{totals['avg_temperature_c']} C, average delay {totals['avg_delay_s']} s.")

    # Return the summary, aggregate statistics and individual records as one context object.
    return {"summary_context": summary, "aggregates": totals, "records": records}


# Validate the language model's response against the expected structure and supplied data.
def validate(output, context):
    """Return a list of problems; an empty list means the output passed."""

    # Check that the response is a dictionary containing exactly the required keys.
    if not isinstance(output, dict) or set(output) != KEYS:
        return ["keys must be exactly " + ", ".join(sorted(KEYS))]

    # Extract the findings, evidence fields and recommended action from the response.
    findings, fields = output["key_findings"], output["evidence_fields"]
    action = output["recommended_action"]

    # Confirm that findings and evidence fields are non-empty lists containing strings.
    for name, value in (("key_findings", findings), ("evidence_fields", fields)):
        if not (isinstance(value, list) and value and all(isinstance(v, str) for v in value)):
            return [f"{name} must be a non-empty list of strings"]

    # Confirm that the recommended action is a non-empty string.
    if not (isinstance(action, str) and action.strip()):
        return ["recommended_action must be a non-empty string"]

    # Create a list to collect any validation problems found in the response.
    problems = []

    # Identify all field names that are available in the aggregate data
    # or in an individual warehouse record.
    allowed_fields = set(context["aggregates"]) | set(context["records"][0])

    # Check whether the model has referenced any field names outside the supplied context.
    unknown = set(fields) - allowed_fields
    if unknown:
        problems.append(f"unknown evidence fields: {sorted(unknown)}")

    # Combine the findings and recommended action for text-based validation.
    text = " ".join(findings + [action])

    # Check that quotation marks are not used in the generated text.
    if any(mark in text for mark in ('"', "\u201c", "\u201d")):
        problems.append("quotation marks are not allowed")

    # Extract numerical values available in the supplied context.
    known = {float(n) for n in NUMBER.findall(json.dumps(context))}

    # Identify numerical values in the generated text that do not appear in the context.
    invented = [n for n in NUMBER.findall(text) if float(n) not in known]
    if invented:
        problems.append(f"numbers not found in the data: {invented}")

    # Return all identified validation problems.
    # An empty list indicates that the response passed these checks.
    return problems


# Load environment variables from the specified .env file.
def load_env(path=".env"):
    # Read the file using UTF-8 with BOM support and process it line by line.
    for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
        # Process lines containing an equals sign as key-value pairs.
        if "=" in line:
            key, value = line.split("=", 1)

            # Add the variable to the environment only if it is not already defined.
            os.environ.setdefault(key.strip(), value.strip())


# Main execution function for preparing data, calling the model and validating its response.
def main():
    # Import the OpenAI client used to communicate with the Foundry model endpoint.
    from openai import OpenAI

    # Configure command-line arguments for selecting the warehouse.
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", default="W1")
    args = parser.parse_args()

    # Load environment variables from .env when the file is available.
    if Path(".env").exists():
        load_env()

    # Load the original warehouse IoT dataset.
    df = pd.read_csv("data/raw/warehouse_iot_dataset.csv")

    # Filter records for the selected warehouse, sort them chronologically,
    # and select the latest 10 records.
    df = df[df["Warehouse_ID"] == args.warehouse].sort_values("Timestamp").tail(10)

    # Stop execution if fewer than 10 records are available for the selected warehouse.
    if len(df) < 10:
        raise SystemExit("Fewer than 10 records for that warehouse.")

    # Convert the selected records into the structured context supplied to the model.
    context = build_context(df)

    # Construct the Foundry-compatible API base URL from the configured endpoint.
    base = os.environ["LLM_ENDPOINT"].split("/openai")[0].rstrip("/") + "/openai/v1/"

    # Initialise the OpenAI client using the endpoint and API key from environment variables.
    client = OpenAI(base_url=base, api_key=os.environ["LLM_API_KEY"])

    # Retrieve the configured model deployment name.
    model = os.environ["LLM_DEPLOYMENT"]

    # Prepare the conversation messages containing the system instructions
    # and the warehouse data in JSON format.
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": json.dumps(context)}]

    # Allow up to three attempts to obtain a valid JSON response from the model.
    for attempt in range(1, 4):
        # Send the request to the model with temperature 0 for more consistent output.
        # Request a JSON object as the response format.
        reply = client.chat.completions.create(
            model=model, messages=messages, temperature=0,
            response_format={"type": "json_object"}).choices[0].message.content

        # Parse the returned JSON text into a Python dictionary.
        output = json.loads(reply)

        # Validate the response structure, evidence fields, quotation marks and numbers.
        problems = validate(output, context)

        # Display whether the current attempt passed validation or identify its problems.
        print(f"Attempt {attempt}: {'PASSED' if not problems else problems}")

        # Stop retrying when the response passes all validation checks.
        if not problems:
            break

        # If validation fails, add the previous response and validation feedback
        # to the conversation so the model can attempt to correct its output.
        messages += [{"role": "assistant", "content": reply},
                     {"role": "user", "content": f"Fix these problems: {problems}"}]

    # If all three attempts fail, stop execution without saving an invalid result.
    else:
        raise SystemExit("No valid output after 3 attempts.")

    # Combine the model name, selected warehouse, original input context
    # and validated model response into the final evidence structure.
    result = {"model": model, "warehouse": args.warehouse, "input": context, "output": output}

    # Save the complete input and validated output as a formatted JSON evidence file.
    Path("evidence/phase_4/4_2_llm_output.json").write_text(json.dumps(result, indent=2))

    # Print the warehouse summary and the validated model response in the terminal.
    print(context["summary_context"])
    print(json.dumps(output, indent=2))


# Run the main function only when this script is executed directly.
if __name__ == "__main__":
    main()
