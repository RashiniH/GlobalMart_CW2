
# Import csv to read the original warehouse IoT dataset.
# Import hashlib to generate deterministic SHA-256 document identifiers.
# Import os to create the evidence output directory.
# Import statistics to calculate median document counts per partition key.
import csv, hashlib, os, statistics

# Import Counter to count the number of documents associated with each partition key.
from collections import Counter

# Import ThreadPoolExecutor to perform multiple Cosmos DB upserts concurrently.
from concurrent.futures import ThreadPoolExecutor

# Import the Cosmos DB client to connect to the database and container.
from azure.cosmos import CosmosClient

# Read the Cosmos DB endpoint and access key from the local environment file.
# This keeps connection credentials outside the Python source code.
env = dict(l.strip().split("=", 1) for l in open(".env") if "=" in l)

# Create a Cosmos DB client using the configured connection details.
client = CosmosClient(env["COSMOS_ENDPOINT"], env["COSMOS_KEY"])

# Connect to the GlobalMart database and its products container.
box = client.get_database_client("globalmart").get_container_client("products")

# Define the source dataset filename used when generating document identifiers.
SOURCE = "warehouse_iot_dataset.csv"


# ---------------- Document preparation ----------------
# Transform a source CSV row into a Cosmos DB document.
def doc(n, r):  # same mapping as the Silver table

    # Generate a deterministic SHA-256 identifier using the source filename
    # and original row number. This provides a consistent record identifier.
    rid = hashlib.sha256(f"{SOURCE}|{n}".encode()).hexdigest()

    # Build the document using the same field mapping as the Silver table.
    return {
        # Use the generated identifier as both the Cosmos DB document ID
        # and the record identifier.
        "id": rid, "record_id": rid,

        # Copy the product identifier and warehouse identifier from the source.
        "product_id": r["Product_ID"].strip(), "category": r["Warehouse_ID"].strip(),

        # Preserve the warehouse section identifier.
        "section_id": r["Section_ID"],

        # Convert current stock level into a numeric primary metric.
        "primary_metric": float(r["Current_Stock_Level"]),

        # Convert order fulfilment time into a numeric secondary metric.
        "secondary_metric": float(r["Order_Fulfillment_Time_sec"]),

        # Convert the target label into an integer.
        "target_label": int(r["Target"]),

        # Convert the source timestamp into an ISO-style UTC timestamp string.
        "event_timestamp": r["Timestamp"].replace(" ", "T") + "Z",

        # Build descriptive context using warehouse, section, stock, capacity,
        # temperature and transport delay information.
        "summary_context": (
            f"Warehouse {r['Warehouse_ID']} section {r['Section_ID']} holds "
            f"{r['Current_Stock_Level']} units against a capacity of {r['Stock_Capacity']} "
            f"at {r['Temperature_C']} degrees Celsius with a transport delay of "
            f"{r['Transport_Delay_sec']} seconds."),
    }


# ---------------- Source data loading ----------------
# Read the original CSV file and convert its records into Cosmos DB documents.
# Use UTF-8 encoding with support for an optional byte-order mark.
# Enumerate records from 1 so the generated IDs use the original row positions.
# Limit the upload to the first 1,000 records for the Cosmos DB experiment.
with open(f"data/raw/{SOURCE}", newline="", encoding="utf-8-sig") as f:
    docs = [doc(n, r) for n, r in enumerate(csv.DictReader(f), 1)][:1000]


# ---------------- Cosmos DB upsert ----------------
# Insert a document or replace an existing document with the same ID and partition key.
def upsert(d):

    # Create a list to capture the request unit charge returned by Cosmos DB.
    ru = []

    # Perform the upsert and use the response hook to capture the RU charge.
    # The response header x-ms-request-charge reports the request's RU consumption.
    box.upsert_item(d, response_hook=lambda h, _: ru.append(float(h["x-ms-request-charge"])))

    # Return the recorded RU charge for this document operation.
    return ru[0]


# Use a thread pool with ten workers to perform document upserts concurrently.
# Collect the RU charge returned for each upsert operation.
with ThreadPoolExecutor(10) as pool:
    charges = list(pool.map(upsert, docs))


# ---------------- Request charge retrieval ----------------
# Retrieve the request unit charge from the most recent Cosmos DB response.
def last_ru():
    return float(box.client_connection.last_response_headers["x-ms-request-charge"])


# ---------------- Query execution and RU measurement ----------------
# Execute a Cosmos DB query and calculate the total number of returned documents
# and the accumulated request unit charge across all result pages.
def query(sql, **kw):

    # Initialise the document count and total RU consumption.
    count, ru = 0, 0.0

    # Process the query results page by page.
    for page in box.query_items(sql, **kw).by_page():

        # Count the documents returned in the current page.
        count += len(list(page))

        # Add the request charge for the current page to the total.
        ru += last_ru()

    # Return the total document count and accumulated RU charge.
    return count, ru


# ---------------- Evidence collection ----------------
# Initialise the output with the total number of upserts and their combined RU charge.
out = [f"Upserted: {len(charges)} | total RU: {sum(charges):.1f}"]

# Compare the distribution of documents across the two possible partition-key fields.
# This helps assess how evenly each field distributes the stored records.
for field in ("product_id", "category"):

    # Count the number of documents associated with each distinct field value.
    c = Counter(d[field] for d in docs)

    # Record the number of distinct keys and the minimum, median and maximum
    # number of documents associated with a key.
    out.append(f"{field}: {len(c)} keys | docs per key min {min(c.values())}, "
               f"median {statistics.median(c.values())}, max {max(c.values())}")

# Select the first uploaded document for the point-read and single-partition query tests.
first = docs[0]

# Retrieve its product ID, which is the partition key used by the Cosmos DB container.
pk = first["product_id"]

# ---------------- Point read benchmark ----------------
# Read one document using its ID and partition key.
# A point read targets a specific document rather than searching across the container.
box.read_item(first["id"], partition_key=pk)

# Record the RU charge for the point-read operation.
out.append(f"Point read: {last_ru():.2f} RU")

# ---------------- Single-partition query benchmark ----------------
# Query records belonging to the selected product ID.
# The partition_key argument restricts the query to the specified partition.
# Only the record identifier and primary metric are returned.
n, ru = query("SELECT c.record_id, c.primary_metric FROM c WHERE c.product_id = @p",
              parameters=[{"name": "@p", "value": pk}], partition_key=pk)

# Record the number of returned documents and the total RU consumption.
out.append(f"Single-partition projected query: {n} docs, {ru:.2f} RU")

# ---------------- Cross-partition query benchmark ----------------
# Retrieve documents with a target label of 1.
# Cross-partition querying is enabled because the query does not specify
# a partition-key value to restrict the search to one partition.
# The query returns only the product ID and primary metric.
n, ru = query("SELECT c.product_id, c.primary_metric FROM c WHERE c.target_label = 1",
              enable_cross_partition_query=True)

# Record the number of returned documents and the total RU consumption.
out.append(f"Cross-partition query: {n} docs, {ru:.2f} RU")

# ---------------- Save Cosmos DB experiment evidence ----------------
# Create the Phase 3 evidence directory if it does not already exist.
os.makedirs("evidence/phase_3", exist_ok=True)

# Save the upsert results, partition-key distribution and query RU measurements
# to a text file for inclusion in the coursework evidence.
with open("evidence/phase_3/3_1_cosmos_results.txt", "w") as f:
    f.write("\n".join(out))

# Print the same results in the terminal for immediate inspection.
print("\n".join(out))
