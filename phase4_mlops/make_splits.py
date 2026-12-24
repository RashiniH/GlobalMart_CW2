import pandas as pd

FEATURES = ["Warehouse_ID", "Section_ID", "Current_Stock_Level", "Stock_Capacity",
            "Temperature_C", "Humidity_%", "Order_Quantity",
            "Order_Fulfillment_Time_sec", "Transport_Delay_sec", "Actual_Demand"]

df = pd.read_csv("data/raw/warehouse_iot_dataset.csv", parse_dates=["Timestamp"])
df = df.sort_values("Timestamp").reset_index(drop=True)
a, b = int(len(df) * 0.70), int(len(df) * 0.85)

for name, part in {"train": df[:a], "valid": df[a:b], "test": df[b:]}.items():
    part[FEATURES + ["Target"]].to_csv(f"lakehouse/automl_{name}.csv", index=False)
    print(name, len(part), "rows | at risk:", f"{part['Target'].mean():.1%}",
          "|", part["Timestamp"].min(), "to", part["Timestamp"].max())