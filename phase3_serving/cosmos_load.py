import csv, hashlib, os, statistics
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from azure.cosmos import CosmosClient

env = dict(l.strip().split("=", 1) for l in open(".env") if "=" in l)
client = CosmosClient(env["COSMOS_ENDPOINT"], env["COSMOS_KEY"])
box = client.get_database_client("globalmart").get_container_client("products")
SOURCE = "warehouse_iot_dataset.csv"


def doc(n, r):  # same mapping as the Silver table
    rid = hashlib.sha256(f"{SOURCE}|{n}".encode()).hexdigest()
    return {
        "id": rid, "record_id": rid,
        "product_id": r["Product_ID"].strip(), "category": r["Warehouse_ID"].strip(),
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
    }


with open(f"data/raw/{SOURCE}", newline="", encoding="utf-8-sig") as f:
    docs = [doc(n, r) for n, r in enumerate(csv.DictReader(f), 1)][:1000]


def upsert(d):
    ru = []
    box.upsert_item(d, response_hook=lambda h, _: ru.append(float(h["x-ms-request-charge"])))
    return ru[0]


with ThreadPoolExecutor(10) as pool:
    charges = list(pool.map(upsert, docs))


def last_ru():
    return float(box.client_connection.last_response_headers["x-ms-request-charge"])


def query(sql, **kw):
    count, ru = 0, 0.0
    for page in box.query_items(sql, **kw).by_page():
        count += len(list(page))
        ru += last_ru()
    return count, ru


out = [f"Upserted: {len(charges)} | total RU: {sum(charges):.1f}"]
for field in ("product_id", "category"):
    c = Counter(d[field] for d in docs)
    out.append(f"{field}: {len(c)} keys | docs per key min {min(c.values())}, "
               f"median {statistics.median(c.values())}, max {max(c.values())}")

first = docs[0]
pk = first["product_id"]
box.read_item(first["id"], partition_key=pk)
out.append(f"Point read: {last_ru():.2f} RU")
n, ru = query("SELECT c.record_id, c.primary_metric FROM c WHERE c.product_id = @p",
              parameters=[{"name": "@p", "value": pk}], partition_key=pk)
out.append(f"Single-partition projected query: {n} docs, {ru:.2f} RU")
n, ru = query("SELECT c.product_id, c.primary_metric FROM c WHERE c.target_label = 1",
              enable_cross_partition_query=True)
out.append(f"Cross-partition query: {n} docs, {ru:.2f} RU")

os.makedirs("evidence/phase_3", exist_ok=True)
with open("evidence/phase_3/3_1_cosmos_results.txt", "w") as f:
    f.write("\n".join(out))
print("\n".join(out))