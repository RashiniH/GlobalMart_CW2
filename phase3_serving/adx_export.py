import csv

SOURCE = "data/raw/warehouse_iot_dataset.csv"
rows = []
with open(SOURCE, newline="", encoding="utf-8-sig") as f:
    for r in csv.DictReader(f):
        rows.append({
            "product_id": r["Product_ID"].strip(),
            "category": r["Warehouse_ID"].strip(),
            "section_id": r["Section_ID"],
            "primary_metric": float(r["Current_Stock_Level"]),
            "secondary_metric": float(r["Order_Fulfillment_Time_sec"]),
            "target_label": int(r["Target"]),
            "event_timestamp": r["Timestamp"].replace(" ", "T") + "Z",
            "summary_context": (
                f"Warehouse {r['Warehouse_ID']} section {r['Section_ID']} holds "
                f"{r['Current_Stock_Level']} units against a capacity of {r['Stock_Capacity']} "
                f"at {r['Temperature_C']} degrees Celsius with a transport delay of "
                f"{r['Transport_Delay_sec']} seconds."),
        })

with open("lakehouse/adx_records.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=rows[0].keys())
    w.writeheader()
    w.writerows(rows)
print("Exported", len(rows), "rows")