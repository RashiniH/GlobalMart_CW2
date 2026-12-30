# 6DATA006W.1 Big Data Analytics – Coursework 2
## GlobalMart Omnichannel Intelligence Platform

| Item | Details |
|---|---|
| Student ID | `w2053038` |
| Student ID terminal digit (D0) | 8 |
| Allocated track | **EVEN – Warehouse IoT & Multi-Source Operations** |
| Python | 3.11 |
| PySpark | 3.5.1 |
| Delta Lake | 3.2.0 |
| Video demonstration | [Google Drive](https://drive.google.com/file/d/1ViuHxcAePQ6O0m0a8vbHZ_Mn-S0BL3e4/view?usp=sharing) · [YouTube](https://youtu.be/PwUYXIzabAE) |

---

## 1. Project overview

This project implements a cloud-based data platform for GlobalMart, an omnichannel retailer operating IoT-enabled warehouses. It integrates batch processing, real-time event ingestion, operational serving, business intelligence, machine learning and generative AI.

The implementation follows four main phases:

1. **Lakehouse Engineering:** Medallion architecture, Delta Lake, data transformation, SCD Type 2 and Spark performance analysis.
2. **Real-Time Streaming:** Azure Event Hubs, Azure Stream Analytics and serverless event routing using Azure Functions.
3. **Operational Serving and Analytics:** Azure Cosmos DB, Azure Data Explorer (ADX) and a Streamlit dashboard.
4. **MLOps and AI Integration:** Automated ML classification, leakage analysis, LLM-based summarisation, content safety testing and GitHub Actions CI.

## 2. Source dataset (native data)

| Field | Details |
|---|---|
| Dataset | Warehouse IoT Multi-Source Operations Data |
| Publisher | colabsss |
| Source | [Kaggle dataset](https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data) |
| Date accessed | 13 December 2026 |
| Original file | `data/raw/warehouse_iot_dataset.csv` |
| Records | 2,500 data rows, excluding the header |
| Licence | CC0: Public Domain (as stated by the dataset publisher) |

### Dataset structure

The original dataset contains 18 native columns:

`Timestamp`, `Warehouse_ID`, `Section_ID`, `Shelf_ID`, `Product_ID`, `RFID_Tag_ID`, `Current_Stock_Level`, `Stock_Capacity`, `Temperature_C`, `Humidity_%`, `Order_ID`, `Order_Quantity`, `Order_Fulfillment_Time_sec`, `Picking_Route_ID`, `Agent_ID`, `Transport_Delay_sec`, `Actual_Demand` and `Target`.

Observed characteristics:

- Three warehouses: W1, W2 and W3.
- 100 distinct `Product_ID` values.
- 300 warehouse–product groups.
- Target distribution: 1,702 records labelled 0 and 798 records labelled 1.

## 3. Native, derived and synthetic data

The project distinguishes original dataset observations from transformed, generated and synthetic information.

| Item | Origin |
|---|---|
| Bronze source columns | Native Kaggle values preserved as strings, with ingestion metadata added. |
| Ingestion metadata | Generated: `ingest_timestamp`, `source_file`, `source_dataset` and `source_row_number`. |
| Silver standardised fields | Derived by renaming and casting native fields, including `product_id`, `category`, `primary_metric`, `secondary_metric`, `target_label` and `scd_value`. |
| Silver `event_timestamp` | Parsed from the native `Timestamp` field. |
| Silver `record_id` | Derived using SHA-256 from the source filename and row position. |
| Silver `summary_context` | Generated text based on native values, with its origin flagged. |
| Initial `Dim_ProductState` records | Derived from the latest native record per product. |
| SCD Type 2 change batch | Synthetic stock adjustments generated using seed 42, effective from 1 January 2025. |
| Streaming events | Replayed from the Kaggle dataset. The original timestamp is retained as `source_timestamp`, while `event_timestamp` represents replay time. |

## 4. Repository structure

```text
GlobalMart_CW2/
│
├── data/
│   └── raw/
│       └── warehouse_iot_dataset.csv
│
├── phase1_lakehouse/
│   ├── 01_medallion.py
│   ├── 02_scd2.py
│   ├── 03_plans.py
│   └── lakehouse_io.py
│
├── phase2_streaming/
│   ├── producer.py
│   ├── function_app/
│   │   ├── function_app.py
│   │   ├── window_rules.py
│   │   ├── host.json
│   │   └── requirements.txt
│   └── tests/
│
├── phase3_serving/
│   ├── app.py
│   ├── cosmos_load.py
│   ├── adx_export.py
│   └── export_gold.py
│
├── phase4_mlops/
│   ├── leakage_ablation.py
│   ├── llm_inference.py
│   ├── safety_test.py
│   ├── test_llm_inference.py
│   └── automl_data/
│
├── evidence/
│   ├── phase_1/
│   ├── phase_2/
│   ├── phase_3/
│   └── phase_4/
│
├── .github/
│   └── workflows/
│
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

Generated data, temporary files, local credentials and environment-specific settings are excluded from version control.

## 5. Environment setup

### Prerequisites

- Python 3.11
- Java 17 for Spark
- Git
- Azure account and the required Azure services for cloud-based phases

For Windows Spark execution, `winutils.exe` and `hadoop.dll` may also be required under `C:\hadoop\bin`, with `HADOOP_HOME=C:\hadoop`.

### Create the Python environment

Run the following commands from the repository root:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Configure environment variables

Copy `.env.example` to `.env` and enter the required local configuration values.

```powershell
Copy-Item .env.example .env
```

Azure credentials and other secrets must remain in local configuration files and must never be committed to GitHub.

## 6. Phase 1 – Lakehouse Engineering and Spark Optimisation

### 6.1 Medallion architecture

An Azure Data Lake Storage Gen2 lakehouse was implemented using PySpark and Delta Lake.

- **Bronze:** Ingested the original 2,500 CSV records with schema inference disabled, preserving the original source values as strings and adding ingestion metadata.
- **Silver:** Applied data type conversions, standardised the EVEN-track fields, generated SHA-256 record identifiers and performed data quality checks.
- **Gold:** Created aggregated business-level metrics, including record counts, average stock levels, fulfilment metrics and at-risk rates.

### 6.2 Slowly Changing Dimension Type 2

Implemented an SCD Type 2 process for `Dim_ProductState` using an atomic Delta Lake `MERGE`.

A synthetic stock adjustment batch was generated using seed 42, with an effective date of 1 January 2025.

The operation:
- Closed 80 existing records.
- Inserted 80 new current versions.
- Produced a final dimension containing 180 records.

### 6.3 Spark performance analysis

Compared RDD-based and DataFrame-based implementations of the analytical query.

| Implementation | Median runtime |
|---|---:|
| RDD | 3.57 seconds |
| DataFrame | 0.67 seconds |

The DataFrame implementation was faster in the measured runs. Spark UI execution details, stages, shuffle activity and query execution plans were used to examine performance.

The phase also considered narrow and wide dependencies, Broadcast Hash Joins, data skew and Adaptive Query Execution.

**Main scripts:**

```text
phase1_lakehouse/01_medallion.py
phase1_lakehouse/02_scd2.py
phase1_lakehouse/03_plans.py
```

Run from the repository root:

```powershell
python phase1_lakehouse\01_medallion.py
python phase1_lakehouse\02_scd2.py
python phase1_lakehouse\03_plans.py
```

## 7. Phase 2 – Real-Time Streaming and Serverless Routing

### 7.1 Event ingestion

Azure Event Hubs was used as the streaming ingestion service. The Python producer uses Blob Storage access and asynchronous Event Hubs messaging to process source-derived events.

The implementation includes a 2,500-record dry-run replay. This was a dry run and should not be interpreted as 2,500 events being sent to Event Hubs.

A separate live test successfully sent 250 events, with 250 successful sends and zero failures.

### 7.2 Stream Analytics

Azure Stream Analytics processes incoming events using a 10-second tumbling window.

The query calculates:

- Event volume.
- Average metric value.
- Maximum latency.
- Aggregated results by category.

Results are routed to Azure Data Lake Storage in newline-delimited JSON format using date/time-based partitioning.

### 7.3 Serverless routing

An Azure Function evaluates aggregated operational risk against a configured threshold of 0.75 and records alert information.

Normal and stress scenarios were tested using local function tests and Azure monitoring evidence.

**Main files:**

```text
phase2_streaming/producer.py
phase2_streaming/function_app/function_app.py
phase2_streaming/function_app/window_rules.py
phase2_streaming/tests/
```

Run a local producer dry run:

```powershell
python phase2_streaming\producer.py --dry-run --max-events 60 --rate 20
```

This command does not require sending events to a live Event Hubs namespace.

## 8. Phase 3 – Operational Serving, Analytics and Dashboard

### 8.1 Azure Cosmos DB

Azure Cosmos DB NoSQL was used for operational serving, with `/product_id` as the partition key.

The initial serving test loaded 1,000 records.

Measured request unit consumption:

| Operation | Records | RU consumption |
|---|---:|---:|
| Point read | 1 | 1.00 |
| Single-product query | 13 | 3.11 |
| Cross-partition query | 308 | 9.95 |

The dataset contains 100 distinct product IDs and three warehouse categories.

### 8.2 Azure Data Explorer

Azure Data Explorer was used for telemetry analysis through Kusto Query Language (KQL).

The analysis included fulfilment-time percentiles, category filtering and daily time-window aggregation.

Observed fulfilment-time percentiles were approximately:

- P50: 253–262 seconds.
- P95: 471–478 seconds.

### 8.3 Streamlit dashboard

The GlobalMart Stock Watch dashboard integrates operational data and Gold analytical output.

Its features include:

- Live Cosmos DB data access.
- Gold Parquet offline fallback.
- Warehouse filtering.
- KPI summaries.
- Lowest-stock shelf visualisation.
- Order fulfilment-time histogram.
- Warehouse/product risk heatmap.
- Ten lowest-stock product locations table.

The dashboard displays an offline-mode notice when it uses the Gold Parquet snapshot. Offline values are not automatically updated.

**Main files:**

```text
phase3_serving/app.py
phase3_serving/cosmos_load.py
phase3_serving/adx_export.py
phase3_serving/export_gold.py
```

To generate the Gold Parquet dashboard data from the repository root:

```powershell
python phase3_serving\export_gold.py
```

To launch the dashboard:

```powershell
streamlit run phase3_serving\app.py
```

For live Cosmos DB access, configure the required Cosmos DB credentials in the local `.env` file. The offline dashboard requires the generated Gold Parquet output.

## 9. Phase 4 – MLOps and AI Integration

### 9.1 Automated ML classification

Azure Machine Learning Automated ML was used to predict the binary `Target` label for at-risk inventory classification.

The dataset was divided chronologically:

| Dataset | Records | At-risk proportion |
|---|---:|---:|
| Training | 1,750 | 31.9% |
| Validation | 375 | 30.7% |
| Testing | 375 | 33.1% |

The selected model was a VotingEnsemble.

Reported test performance:

| Metric | Result |
|---|---:|
| ROC-AUC | 0.9999 |
| F1-score | 0.988 |
| True negatives | 248 |
| False positives | 3 |
| False negatives | 0 |
| True positives | 124 |

**Important limitation:** The `Target` label is closely determined by the relationship between `Current_Stock_Level` and `Actual_Demand`. These features therefore provide information that directly defines the target. The very high model performance must be interpreted in light of this deterministic relationship and the associated target leakage risk. It should not be treated as proof of equivalent performance on independent real-world inventory data.

### 9.2 LLM-based summarisation

The LLM inference component uses `gpt-4.1-mini` to generate structured summaries of recent warehouse records.

The implementation produces JSON-formatted output and includes inventory information such as stock levels and at-risk records.

### 9.3 AI safety testing

Content safety testing was implemented to evaluate benign and adversarial prompts. The tests examined whether potentially unsafe prompts were blocked according to the configured severity threshold.

### 9.4 Continuous integration

GitHub Actions was configured to run automated code-quality and testing checks.

The project includes Ruff checks and unit tests for the relevant components. The recorded test run completed with 13 passing tests.

**Main files:**

```text
phase4_mlops/leakage_ablation.py
phase4_mlops/llm_inference.py
phase4_mlops/safety_test.py
phase4_mlops/test_llm_inference.py
```

## 10. Evidence and supporting materials

Screenshots, logs and result files are organised by coursework phase.

| Folder | Evidence |
|---|---|
| `evidence/phase_1/` | ADLS Gen2 ingestion, Bronze/Silver/Gold processing, SCD Type 2 and Spark execution evidence. |
| `evidence/phase_2/` | Event Hubs configuration, producer tests, Stream Analytics, Azure Functions and monitoring evidence. |
| `evidence/phase_3/` | Cosmos DB results and live/offline dashboard screenshots. |
| `evidence/phase_4/` | AutoML configuration, chronological split, model evaluation, leakage analysis, LLM output, safety tests and CI results. |

## 11. Security and reproducibility

- Azure credentials and API keys are not stored in the repository.
- `.env` and `local.settings.json` are excluded through `.gitignore`.
- Example configuration files are provided where applicable.
- Generated Parquet dashboard data is excluded and can be regenerated using `export_gold.py`.
- Synthetic SCD Type 2 changes use a documented random seed.
- Source-derived streaming events retain their origin information.

## 12. Generative AI declaration

Generative AI tools, including ChatGPT and Claude, were used to support coursework development. Their use included clarifying requirements, assisting with code development, debugging, explaining technical concepts and reviewing report content.

The detailed declaration is included in the submitted technical report.