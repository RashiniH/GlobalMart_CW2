"""Phase 4.2: grounded JSON summary of 10 warehouse records with a Foundry model."""
import argparse
import json
import os
import re
from pathlib import Path

import pandas as pd

KEYS = {"key_findings", "evidence_fields", "recommended_action"}
NUMBER = re.compile(r"(?<![A-Za-z0-9_.])\d+(?:\.\d+)?")
SYSTEM = (
    "You summarise warehouse inventory records. Use only the data supplied. "
    "Never invent quotations, sensor measurements or other numbers, and do not calculate "
    "new numbers. Do not use quotation marks. Reply with JSON only, with exactly these keys: "
    "key_findings (list of short strings), evidence_fields (list of field names taken from "
    "the data), recommended_action (string).")


def build_context(df):
    records = [{
        "product_id": r.Product_ID, "warehouse": r.Warehouse_ID, "section": r.Section_ID,
        "stock_units": int(r.Current_Stock_Level), "capacity_units": int(r.Stock_Capacity),
        "temperature_c": float(r.Temperature_C), "delay_s": int(r.Transport_Delay_sec),
        "inventory_status": "at_risk" if r.Target == 1 else "normal",
    } for r in df.itertuples()]
    totals = {
        "record_count": len(df), "at_risk_count": int(df["Target"].sum()),
        "avg_stock_units": round(float(df["Current_Stock_Level"].mean()), 1),
        "avg_capacity_units": round(float(df["Stock_Capacity"].mean()), 1),
        "avg_temperature_c": round(float(df["Temperature_C"].mean()), 1),
        "avg_delay_s": round(float(df["Transport_Delay_sec"].mean()), 1),
    }
    summary = (f"{totals['record_count']} records, {totals['at_risk_count']} at risk, "
               f"average stock {totals['avg_stock_units']} units of average capacity "
               f"{totals['avg_capacity_units']}, average temperature "
               f"{totals['avg_temperature_c']} C, average delay {totals['avg_delay_s']} s.")
    return {"summary_context": summary, "aggregates": totals, "records": records}


def validate(output, context):
    """Return a list of problems; an empty list means the output passed."""
    if not isinstance(output, dict) or set(output) != KEYS:
        return ["keys must be exactly " + ", ".join(sorted(KEYS))]
    findings, fields = output["key_findings"], output["evidence_fields"]
    action = output["recommended_action"]
    for name, value in (("key_findings", findings), ("evidence_fields", fields)):
        if not (isinstance(value, list) and value and all(isinstance(v, str) for v in value)):
            return [f"{name} must be a non-empty list of strings"]
    if not (isinstance(action, str) and action.strip()):
        return ["recommended_action must be a non-empty string"]
    problems = []
    allowed_fields = set(context["aggregates"]) | set(context["records"][0])
    unknown = set(fields) - allowed_fields
    if unknown:
        problems.append(f"unknown evidence fields: {sorted(unknown)}")
    text = " ".join(findings + [action])
    if any(mark in text for mark in ('"', "\u201c", "\u201d")):
        problems.append("quotation marks are not allowed")
    known = {float(n) for n in NUMBER.findall(json.dumps(context))}
    invented = [n for n in NUMBER.findall(text) if float(n) not in known]
    if invented:
        problems.append(f"numbers not found in the data: {invented}")
    return problems


def load_env(path=".env"):
    for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def main():
    from openai import OpenAI

    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", default="W1")
    args = parser.parse_args()
    if Path(".env").exists():
        load_env()
    df = pd.read_csv("data/raw/warehouse_iot_dataset.csv")
    df = df[df["Warehouse_ID"] == args.warehouse].sort_values("Timestamp").tail(10)
    if len(df) < 10:
        raise SystemExit("Fewer than 10 records for that warehouse.")
    context = build_context(df)

    base = os.environ["LLM_ENDPOINT"].split("/openai")[0].rstrip("/") + "/openai/v1/"
    client = OpenAI(base_url=base, api_key=os.environ["LLM_API_KEY"])
    model = os.environ["LLM_DEPLOYMENT"]
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": json.dumps(context)}]
    for attempt in range(1, 4):
        reply = client.chat.completions.create(
            model=model, messages=messages, temperature=0,
            response_format={"type": "json_object"}).choices[0].message.content
        output = json.loads(reply)
        problems = validate(output, context)
        print(f"Attempt {attempt}: {'PASSED' if not problems else problems}")
        if not problems:
            break
        messages += [{"role": "assistant", "content": reply},
                     {"role": "user", "content": f"Fix these problems: {problems}"}]
    else:
        raise SystemExit("No valid output after 3 attempts.")

    result = {"model": model, "warehouse": args.warehouse, "input": context, "output": output}
    Path("evidence/phase_4/4_2_llm_output.json").write_text(json.dumps(result, indent=2))
    print(context["summary_context"])
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()