# PySpark × dbt End-to-End Data Engineering Project (Databricks)

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=databricks&logoColor=white)

An end-to-end **Modern Data Lakehouse** project built on **Databricks (Unity Catalog + Serverless Compute + Lakeflow Jobs)** combining **PySpark Structured Streaming**, **Delta Lake `MERGE` upserts**, and **dbt** (incremental models, SCD Type 2 snapshots, custom macros, and automated data quality tests).

> **New to PySpark, dbt, or Databricks?** Start with the step-by-step study guide in [docs/BEGINNER_NOTES.md](docs/BEGINNER_NOTES.md).

---

## Architecture

```mermaid
flowchart LR
    S["Raw CSVs (Unity Catalog Volume)"] --> B["Bronze Layer (PySpark Streaming)"]
    B --> S1["Silver Layer - 5 Entities (PySpark OOP + Delta MERGE)"]
    B --> S2["Silver Layer - Trips (dbt Incremental Merge)"]
    S1 --> G1["Gold Dimensions (dbt SCD Type 2 Snapshots)"]
    S1 --> G2["Gold Fact & KPI Marts (dbt SQL + Macros)"]
    S2 --> G2
    G1 --> T["Automated Quality Checks (dbt test)"]
    G2 --> T
```

### Medallion Layers (`pysparkcatalog`)

| Layer | Schema | Tooling | Tables |
|---|---|---|---|
| **Source** | `pysparkcatalog.source` | Unity Catalog Volume (`source_data`) | `customers.csv`, `drivers.csv`, `locations.csv`, `payments.csv`, `trips.csv`, `vehicles.csv` |
| **Bronze** | `pysparkcatalog.bronze` | PySpark Structured Streaming (`trigger(availableNow=True)`) | `customers` (200), `drivers` (50), `locations` (50), `payments` (1,000), `trips` (1,000), `vehicles` (50) |
| **Silver** | `pysparkcatalog.silver` | PySpark OOP Utils (`dedup`, `upsert`) + dbt Incremental (`trips`) | `customers` (200), `drivers` (50), `locations` (50), `payments` (1,000), `vehicles` (50), `trips` (1,000) |
| **Gold** | `pysparkcatalog.gold` | dbt Snapshots (SCD Type 2) + Star Schema Fact + Analytics Marts | `dim_customers`, `dim_drivers`, `dim_locations`, `dim_payments`, `dim_vehicles`, `fact_trips` (1,000), `gold_driver_performance` (50), `gold_city_revenue` (959) |

---

## Repository Structure

```text
pyspark_dbt_project/
├── README.md
├── .gitignore
├── docs/
│   └── BEGINNER_NOTES.md                 # Beginner-friendly walkthrough & interview glossary
├── jobs/
│   └── pyspark_dbt_pipeline.json         # Databricks Serverless Lakeflow Job definition
├── pyspark/
│   ├── bronze_ingestion.py               # Incremental Spark Structured Streaming to Bronze
│   ├── Silver_transformation.py          # PySpark cleansing, dedup & Delta MERGE to Silver
│   └── utils/
│       └── custom_utils.py               # Reusable transformation class (dedup, process_timestamp, upsert)
└── dbt_project/
    ├── dbt_project.yml                   # dbt project config & schema routing
    ├── macros/
    │   ├── generate_schema_name.sql      # Clean schema naming (silver / gold)
    │   └── custom_macros.sql             # safe_divide SQL macro
    ├── models/
    │   ├── sources/
    │   │   └── sources.yml               # Bronze & Silver Unity Catalog source declarations
    │   ├── silver/
    │   │   └── trips.sql                 # Incremental merge model for trips
    │   ├── gold/
    │   │   ├── fact_trips.sql            # Star-schema fact table joined with payments
    │   │   ├── gold_driver_performance.sql
    │   │   └── gold_city_revenue.sql
    │   └── schema.yml                    # unique, not_null, accepted_values tests
    └── snapshots/
        └── gold_snapshots.sql            # 5 SCD Type 2 dimension snapshots
```

---

## Key Features Implemented

- **Incremental Streaming Ingestion (`bronze_ingestion.py`)**: Per-entity schema inference with `spark.readStream`, `checkpointLocation` in Unity Catalog Volumes, and `.trigger(availableNow=True)` for serverless efficiency.
- **Reusable PySpark OOP Utilities (`utils/custom_utils.py`)**:
  - `dedup()` using `Window.partitionBy(...).orderBy(col(cdc).desc())` + `row_number() == 1`.
  - `process_timestamp()` for ingestion auditability.
  - `upsert()` using Delta Lake `MERGE INTO` (SCD Type 1).
- **Entity Cleansing (`Silver_transformation.py`)**: Email domain extraction, regex phone sanitization, full-name concatenation, derived `online_payment_status`, and standardized vehicle makes.
- **dbt Incremental Models & Macros**: `models/silver/trips.sql` with `is_incremental()` + `merge` strategy; custom `generate_schema_name` and `safe_divide` macros.
- **SCD Type 2 Dimensional Modeling (`snapshots/gold_snapshots.sql`)**: Full historical tracking (`dbt_valid_from`, `dbt_valid_to`) across `dim_customers`, `dim_drivers`, `dim_vehicles`, `dim_locations`, and `dim_payments`.
- **Automated Data Quality Testing (`models/schema.yml`)**: `unique`, `not_null`, and `accepted_values` tests executed automatically via `dbt test`.
- **Serverless Orchestration (`jobs/pyspark_dbt_pipeline.json`)**: Single 3-task Databricks Lakeflow Job (`bronze_ingestion` → `silver_transformation` → `dbt_transformations`).

---

## How to Deploy on Databricks

### Prerequisites
- A Databricks workspace with Unity Catalog enabled (works on **Databricks Free Edition** or AWS/Azure/GCP)
- [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/install.html) (`>= v1.0.0`) authenticated via OAuth:
  ```bash
  databricks auth login --host https://<your-workspace-url> --profile pyspark-dbt
  ```

### 1. Create Catalog, Schemas, and Volumes
In Databricks SQL Editor or via CLI, create `pysparkcatalog` with schemas `source`, `bronze`, `silver`, and `gold`, plus:
- Volume `pysparkcatalog.source.source_data` (upload the 6 CSVs into per-entity folders: `customers/`, `drivers/`, `locations/`, `payments/`, `trips/`, `vehicles/`)
- Volume `pysparkcatalog.bronze.checkpoint`

### 2. Upload PySpark Notebooks & dbt Project
```bash
WS_ROOT="/Users/<your-email>/pyspark_dbt_folder"

databricks workspace mkdirs "$WS_ROOT/pyspark/utils" --profile pyspark-dbt
databricks workspace import "$WS_ROOT/pyspark/utils/custom_utils.py" --file pyspark/utils/custom_utils.py --format AUTO --overwrite --profile pyspark-dbt
databricks workspace import "$WS_ROOT/pyspark/bronze_ingestion" --file pyspark/bronze_ingestion.py --format SOURCE --language PYTHON --overwrite --profile pyspark-dbt
databricks workspace import "$WS_ROOT/pyspark/Silver_transformation" --file pyspark/Silver_transformation.py --format SOURCE --language PYTHON --overwrite --profile pyspark-dbt
databricks workspace import-dir dbt_project "$WS_ROOT/dbt_project" --overwrite --profile pyspark-dbt
```

### 3. Create & Run the Serverless Lakeflow Job
Update `<YOUR_EMAIL>` and `<YOUR_WAREHOUSE_ID>` in `jobs/pyspark_dbt_pipeline.json`, then run:
```bash
databricks jobs create --json @jobs/pyspark_dbt_pipeline.json --profile pyspark-dbt
databricks jobs run-now <JOB_ID> --profile pyspark-dbt
```

---

## Acknowledgements

Inspired by the hands-on tutorial [**PYSPARK X DBT End-To-End Data Engineering Project**](https://www.youtube.com/watch?v=cq7Uv7ctGjw) by **Ansh Lamba** (source datasets from `anshlambagit/AnshLambaYoutube/PySpark_DBT_Project`).
