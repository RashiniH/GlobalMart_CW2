# 6DATA006W.1 Big Data Analytics - Coursework 2 (GlobalMart Omnichannel Intelligence Platform)

| Item | Value |
|---|---|
| Student ID | w2053038  |
| Student ID terminal digit (D0) | 8 |
| Allocated track | **EVEN** - Warehouse IoT & Multi-Source Operations |
| Python / Spark | Python 3.11, PySpark 3.5.1, Delta Lake 3.2.0 |
| Video demonstration | Drive Link - https://drive.google.com/file/d/1ViuHxcAePQ6O0m0a8vbHZ_Mn-S0BL3e4/view?usp=sharing  | Youtube link - https://youtu.be/PwUYXIzabAE
                     

## 1. Source dataset (native data)

| Field | Value |
|---|---|
| Dataset | Warehouse IoT Multi-Source Operations Data |
| URL | https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data |
| Publisher | colabsss |
| Date accessed | 13 December 2026  |
| File | `data/raw/warehouse_iot_dataset.csv` ( original) |
| Rows | 2,500 data rows (plus header) |
| Licence | CC0: Public Domain (No Copyright) |

Native columns (18): `Timestamp, Warehouse_ID, Section_ID, Shelf_ID, Product_ID, RFID_Tag_ID,
Current_Stock_Level, Stock_Capacity, Temperature_C, Humidity_%, Order_ID, Order_Quantity,
Order_Fulfillment_Time_sec, Picking_Route_ID, Agent_ID, Transport_Delay_sec, Actual_Demand, Target`.

Observed structure: 3 warehouses (W1-W3), 100 distinct `Product_ID` values, 300 warehouse x product groups,
`Target` balance 0 = 1,702 and 1 = 798.

## 2. Native vs derived vs synthetic data

Nothing below is presented as an original Kaggle observation unless marked **native**.

| Item | Origin |
|---|---|
| All Bronze columns | **Native** (strings, unaltered) plus `ingest_timestamp`, `source_file`, `source_dataset`, `source_row_number` (provenance metadata) |
| Silver `product_id`, `category`, `primary_metric`, `secondary_metric`, `target_label`, `scd_value` | **Derived** by renaming/casting native fields (`Product_ID`, `Warehouse_ID`, `Current_Stock_Level`, `Order_Fulfillment_Time_sec`, `Target`, `Current_Stock_Level`) |
| Silver `event_timestamp` | **Native** `Timestamp`, parsed (not synthetic for the EVEN track) |
| Silver `record_id` | **Derived**: SHA-256 of source file name and row position |
| Silver `summary_context` | **Generated** text built only from native values; flagged by `summary_context_origin` |
| `Dim_ProductState` initial rows | **Derived**: latest native record per `product_id` |
| `Dim_ProductState` change batch | **Synthetic**: seed 42, products ordered by `product_id`, effective 2025-01-01 00:00:00, labelled `change_origin = synthetic_change_batch` |
| Streaming events (Phase 2) | **Replayed, source-derived**: `data_origin = replayed_from_kaggle_warehouse_iot`; `event_type` assigned by a documented seeded rule; `event_timestamp` is the replay time; the original timestamp is kept in `source_timestamp` |

## 3. Repository layout

```
data/raw/                 unmodified Kaggle file
phase1_lakehouse/         01_medallion.py, 02_scd2.py, 03_plans.py
phase2_streaming/         producer.py, ASA query, Azure Function
phase3_serving/           Cosmos DB, ADX KQL, Streamlit app
phase4_mlops/             AutoML notes, llm_inference.py, safety tests
.github/workflows/        evaluate.yml
evidence/                 logs and screenshots per phase
```

## 4. Setup

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

* Java 17 is required for Spark. On Windows, Spark also needs `winutils.exe` and `hadoop.dll` (Hadoop 3.3.x) in `C:\hadoop\bin`, with `HADOOP_HOME=C:\hadoop`.
* Secrets are never committed. Copy `.env.example` to `.env` and fill in values locally.

## 5. Running

Phase 1 (from the repository root):

```powershell
python phase1_lakehouse\01_medallion.py   # Bronze / Silver / Gold Delta tables in lakehouse/
python phase1_lakehouse\02_scd2.py        # Dim_ProductState, atomic MERGE
python phase1_lakehouse\03_plans.py       # RDD lineage vs DataFrame explain(extended=True)
```

Phase 2 producer (dry run needs no Azure):

```powershell
python phase2_streaming\producer.py --dry-run --max-events 60 --rate 20
```

Phases 3 and 4: *(to be completed)*

## 6. Generative AI use

See the declaration on page 2 of the Technical Report.
