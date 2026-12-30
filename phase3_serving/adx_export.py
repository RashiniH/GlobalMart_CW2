
# Import csv to read the source warehouse dataset and write the ADX export file.
import csv

# Define the location of the original warehouse IoT dataset.
SOURCE = "data/raw/warehouse_iot_dataset.csv"

# Create a list to hold the transformed records before exporting them.
rows = []

# Open the source CSV using UTF-8 encoding and support an optional byte-order mark.
with open(SOURCE, newline="", encoding="utf-8-sig") as f:

    # Read each source record as a dictionary using the CSV column headers.
    for r in csv.DictReader(f):

        # Transform the original dataset fields into the structure required for ADX.
        # Also create summary_context, which combines selected source values
        # into a descriptive text field for downstream use.
        rows.append({
            # Copy the product identifier and remove surrounding whitespace.
            "product_id": r["Product_ID"].strip(),

            # Use the warehouse identifier as the operational category.
            "category": r["Warehouse_ID"].strip(),

            # Preserve the original warehouse section identifier.
            "section_id": r["Section_ID"],

            # Convert current stock level into a numeric primary metric.
            "primary_metric": float(r["Current_Stock_Level"]),

            # Convert order fulfilment time into a numeric secondary metric.
            "secondary_metric": float(r["Order_Fulfillment_Time_sec"]),

            # Convert the original target value into an integer label.
            "target_label": int(r["Target"]),

            # Convert the source timestamp into an ISO-style UTC timestamp string.
            "event_timestamp": r["Timestamp"].replace(" ", "T") + "Z",

            # Build a descriptive text field using warehouse, section, stock,
            # capacity, temperature and transport delay information.
            "summary_context": (
                f"Warehouse {r['Warehouse_ID']} section {r['Section_ID']} holds "
                f"{r['Current_Stock_Level']} units against a capacity of {r['Stock_Capacity']} "
                f"at {r['Temperature_C']} degrees Celsius with a transport delay of "
                f"{r['Transport_Delay_sec']} seconds."),
        })

# Write the transformed records to a CSV file for Azure Data Explorer ingestion.
with open("lakehouse/adx_records.csv", "w", newline="", encoding="utf-8") as f:

    # Create a CSV writer using the keys from the first transformed record as column headers.
    w = csv.DictWriter(f, fieldnames=rows[0].keys())

    # Write the column headers to the output file.
    w.writeheader()

    # Write all transformed warehouse records to the CSV file.
    w.writerows(rows)

# Display the number of records exported successfully.
print("Exported", len(rows), "rows")
