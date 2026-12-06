# Beginner's Guide & Study Notes: PySpark × dbt End-to-End Data Engineering Project

> **Video Reference:** *PYSPARK X DBT End-To-End Data Engineering Project* by Ansh Lamba ([YouTube](https://www.youtube.com/watch?v=cq7Uv7ctGjw))  
> **Platform:** Databricks (Unity Catalog + Serverless Compute + Lakeflow Jobs)  
> **Stack:** PySpark · Delta Lake · Spark Structured Streaming · dbt (`dbt-databricks`)

---

## 1. The Big Picture: What Are We Building?

Imagine you are a Data Engineer at a ride-sharing company (like Uber). Every day, operational systems drop 6 raw CSV files into cloud storage:

| Source File | What It Contains | Type |
|---|---|---|
| `customers.csv` | Rider profiles (name, email, phone, city, signup date) | Dimension |
| `drivers.csv` | Driver profiles (name, phone, vehicle, rating, city) | Dimension |
| `vehicles.csv` | Fleet details (license plate, make, model, year, type) | Dimension |
| `locations.csv` | Cities, states, countries, latitude/longitude | Dimension |
| `payments.csv` | Payment transactions linked to trips (method, status, amount) | Transactional |
| `trips.csv` | Every ride taken (start/end time, distance, fare, status) | Fact / Events |

Raw CSV files are messy: they have duplicate records, inconsistent phone numbers, unstandardized text, and no historical tracking. Our job is to turn those raw files into **clean, reliable, analytics-ready tables** using the **Medallion Architecture**.

```mermaid
flowchart LR
    A["Raw CSV Files (Unity Catalog Volume)"] --> B["Bronze Layer (PySpark Streaming)"]
    B --> C["Silver Layer (PySpark + dbt Incremental)"]
    C --> D["Gold Layer (dbt Star Schema + SCD2 Snapshots)"]
    D --> E["BI Dashboards & Analytics"]
```

### Why Use Both PySpark and dbt?

Beginners often ask: *"Why not do everything in PySpark, or everything in dbt?"*

- **PySpark** excels at **raw ingestion and heavy Python-style data engineering**: reading unstructured/semi-structured files from Volumes, running Spark Structured Streaming with checkpoints, regex cleaning, and building reusable Object-Oriented Python utilities.
- **dbt (data build tool)** excels at **SQL-based analytics engineering**: modular SQL transformations, automatic dependency graphs (DAGs), incremental merges, built-in **Slowly Changing Dimension (SCD Type 2) snapshots**, reusable SQL macros, and automated data quality tests.

Together, they represent one of the most popular modern data engineering stacks in industry.

---

## 2. Databricks Unity Catalog Basics

Databricks organizes all data assets using a **3-level namespace**:

```text
<catalog>.<schema>.<table_or_volume>
```

In our project:
- **Catalog:** `pysparkcatalog` — top-level container for the entire project.
- **Schemas (Databases):**
  - `pysparkcatalog.source` — holds raw incoming files.
  - `pysparkcatalog.bronze` — raw ingested Delta tables + streaming checkpoints.
  - `pysparkcatalog.silver` — cleaned, deduplicated, upserted Delta tables.
  - `pysparkcatalog.gold` — dimensional model (Star Schema) + business KPI marts.
- **Volumes vs. Tables:**
  - A **Volume** (e.g., `/Volumes/pysparkcatalog/source/source_data/`) stores **non-tabular files** like raw CSVs, JSONs, images, or Spark streaming checkpoints.
  - A **Managed Delta Table** (e.g., `pysparkcatalog.silver.customers`) stores structured rows in **Delta Lake** format (Parquet files + a transaction log that gives you ACID transactions, `MERGE`, and time travel).

---

## 3. Layer 1 — Bronze Layer (PySpark Structured Streaming)

**Code:** [pyspark/bronze_ingestion.py](../pyspark/bronze_ingestion.py)

### What Is the Bronze Layer?
The Bronze layer is your **raw landing zone** inside Delta Lake. You copy data as-is from source files without changing business values, so you always have an auditable raw copy.

### Why Use Spark Structured Streaming for CSV Files?
If you use normal batch reads (`spark.read.csv(...)`), every time you run the job it re-reads **all** files—even ones you already processed yesterday.

With **Spark Structured Streaming** + a **Checkpoint**:
1. Spark keeps a bookmark (checkpoint) in `/Volumes/pysparkcatalog/bronze/checkpoint/<entity>`.
2. On Run 1, it ingests all existing CSV files and records their names in the checkpoint.
3. On Run 2, if 1 new CSV file arrives, Spark **only processes the new file** and skips the old ones!

### Key Setting: `.trigger(availableNow=True)`
Normally, a streaming job runs 24/7 (expensive!). Setting `.trigger(availableNow=True)` tells Spark:
> *"Process all new files that have arrived since the last checkpoint, then stop automatically."*

This gives you **incremental streaming reliability at batch-job cost**—and it is the required trigger mode for **Databricks Serverless**.

### How the Code Works
```python
entities = ["customers", "trips", "locations", "payments", "vehicles", "drivers"]

for entity in entities:
    # 1. Infer THIS entity's own schema
    df_batch = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"/Volumes/pysparkcatalog/source/source_data/{entity}/")
    )

    # 2. Stream incrementally using that schema
    df_stream = (
        spark.readStream.format("csv")
        .option("header", True)
        .schema(df_batch.schema)
        .load(f"/Volumes/pysparkcatalog/source/source_data/{entity}/")
    )

    # 3. Append to Bronze Delta table with a checkpoint
    query = (
        df_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"/Volumes/pysparkcatalog/bronze/checkpoint/{entity}")
        .trigger(availableNow=True)
        .toTable(f"pysparkcatalog.bronze.{entity}")
    )
    query.awaitTermination()
```

> **Common Beginner Mistake:** Never hardcode one entity's schema (like `schema_customers`) inside a loop over multiple entities. Each entity must infer its own schema, otherwise every Bronze table will inherit the wrong column names!

---

## 4. Layer 2 — Silver Layer (Cleansing, OOP Utils & Delta Upsert)

**Code:** [pyspark/utils/custom_utils.py](../pyspark/utils/custom_utils.py) · [pyspark/Silver_transformation.py](../pyspark/Silver_transformation.py)

### What Is the Silver Layer?
The Silver layer is where raw data becomes **clean, deduplicated, and standardized**:
- Broken phone numbers are cleaned.
- Names are formatted consistently.
- Duplicate records are removed, keeping only the latest version.
- Existing tables are updated via **Upsert (`MERGE`)** instead of being overwritten.

### Reusable OOP Utility Class (`pyspark/utils/custom_utils.py`)
Instead of copy-pasting deduplication and merge logic 5 times, we build a Python class called `transformation` with 3 methods:

#### 1. `dedup(df, dedup_cols, cdc)` — Deduplication with Window Functions
Suppose `customer_id = 42` appears twice in Bronze with two different `last_updated_timestamp` values. Which one do we keep? **The most recent one.**

- `Window.partitionBy("dedupKey")` groups rows by primary key.
- `.orderBy(col(cdc).desc())` sorts each group from newest to oldest.
- `row_number()` numbers them `1, 2, 3...`.
- `.filter(col("dedupCounts") == 1)` keeps only the latest row!

#### 2. `process_timestamp(df)` — Audit Column
Adds a `process_timestamp` column using `current_timestamp()` so you always know *when* a row was loaded into Silver.

#### 3. `upsert(df, key_cols, table, cdc)` — Delta Lake `MERGE` (SCD Type 1)
Instead of deleting and rewriting the whole Silver table every run, Delta Lake's `MERGE` checks each incoming row (`src`) against the target table (`trg`):
- **Matched AND newer (`src.last_updated_timestamp >= trg.last_updated_timestamp`)**: Update the existing row in place.
- **Not matched (brand new key)**: Insert the new row.

This pattern is called an **Upsert** (Update + Insert) and implements **SCD Type 1** (always keeping the latest value).

### Entity-by-Entity Silver Transformations

| Entity | Transformations Applied | Primary Key |
|---|---|---|
| **Customers** | Extract email `domain` via `split(email, '@')[1]`; strip non-digits from `phone_number` using `regexp_replace(..., r"[^0-9]", "")`; combine `first_name` + `last_name` into `full_name` and drop originals | `customer_id` |
| **Drivers** | Clean `phone_number` (digits only); combine `first_name` + `last_name` into `full_name` | `driver_id` |
| **Locations** | Deduplicate + `process_timestamp` + Delta upsert | `location_id` |
| **Payments** | Derive `online_payment_status` using `when()`: Card + Success → `APPROVED`, Card + Failed/Pending → `PENDING`, Cash/Other → `NOT_APPLICABLE` | `payment_id` |
| **Vehicles** | Standardize `make` with `upper(trim(make))` | `vehicle_id` |
| **Trips** | Built as a **dbt incremental model** (see Section 5!) | `trip_id` |

---

## 5. Layer 3 — dbt Project (Incremental Models, Snapshots, Macros & Gold Layer)

**Config:** [dbt_project/dbt_project.yml](../dbt_project/dbt_project.yml)

### How a dbt Project Is Organized
```text
dbt_project/
├── dbt_project.yml              # Project settings & default materializations
├── macros/
│   ├── generate_schema_name.sql # Routes models cleanly to silver / gold schemas
│   └── custom_macros.sql        # Reusable SQL functions (e.g., safe_divide)
├── models/
│   ├── sources/sources.yml      # Declares existing Bronze & Silver tables
│   ├── silver/trips.sql         # Incremental Silver model for trips
│   ├── gold/
│   │   ├── fact_trips.sql       # Star-schema Fact table
│   │   ├── gold_driver_performance.sql
│   │   └── gold_city_revenue.sql
│   └── schema.yml               # Automated data quality tests
└── snapshots/
    └── gold_snapshots.sql       # SCD Type 2 historical dimension tables
```

### Concept 1: `source()` vs. `ref()`
- **`{{ source('bronze', 'trips') }}`** points to a table created *outside* dbt (for example, by our PySpark notebook). Declared in [sources.yml](../dbt_project/models/sources/sources.yml).
- **`{{ ref('trips') }}`** points to another dbt model. dbt uses `ref()` to automatically figure out the right execution order (DAG): it runs `trips` before `fact_trips`, and `fact_trips` before `gold_driver_performance` and `gold_city_revenue`.

### Concept 2: Custom Macros (Jinja in SQL)
Macros are reusable SQL functions written in Jinja:
1. **[generate_schema_name.sql](../dbt_project/macros/generate_schema_name.sql):** By default, dbt concatenates your target schema and custom schema (creating messy names like `gold_silver`). Overriding this macro ensures models with `+schema: silver` write directly to `pysparkcatalog.silver` and `+schema: gold` write directly to `pysparkcatalog.gold`.
2. **[custom_macros.sql](../dbt_project/macros/custom_macros.sql):** Defines `safe_divide(numerator, denominator)` so dividing `fare_amount / distance_km` never crashes or returns infinity when distance is `0` or `NULL`.

### Concept 3: Incremental Models ([trips.sql](../dbt_project/models/silver/trips.sql))
Fact tables like `trips` can grow to billions of rows. Rebuilding the whole table every run is slow and expensive.

An **incremental model** uses:
```sql
{{
    config(
        materialized='incremental',
        unique_key='trip_id',
        incremental_strategy='merge'
    )
}}
```
And inside the `WHERE` clause:
```sql
{% if is_incremental() %}
WHERE last_updated_timestamp > (
    SELECT COALESCE(MAX(last_updated_timestamp), TIMESTAMP('1900-01-01 00:00:00'))
    FROM {{ this }}
)
{% endif %}
```
- **First run:** `is_incremental()` is `False` → builds the entire `pysparkcatalog.silver.trips` table.
- **Every run after that:** `is_incremental()` is `True` → only reads rows newer than the latest timestamp already in `silver.trips` and merges them by `trip_id`!
- It also computes `trip_duration_minutes` and `trip_date`.

### Concept 4: Dimensional Modeling & SCD Type 2 Snapshots ([gold_snapshots.sql](../dbt_project/snapshots/gold_snapshots.sql))

#### Fact Tables vs. Dimension Tables (Star Schema)
- **Fact Table (`fact_trips`):** Stores *events and numeric measurements* (fare amount, distance, trip duration, paid amount) plus foreign keys (`customer_id`, `driver_id`, `vehicle_id`).
- **Dimension Tables (`dim_customers`, `dim_drivers`, `dim_vehicles`, `dim_locations`, `dim_payments`):** Store *descriptive context* (who, what, where) that analysts filter and group by.

#### SCD Type 1 vs. SCD Type 2
Suppose a customer changes their city from **New York** to **Austin**:
- **SCD Type 1 (Overwrite — Silver Layer):** Updates `city` to `Austin`. The old value (`New York`) is gone forever.
- **SCD Type 2 (Keep History — Gold Snapshots):** Closes the old row by setting `dbt_valid_to = <change timestamp>` and inserts a **new row** with `city = Austin`, `dbt_valid_from = <change timestamp>`, and `dbt_valid_to = NULL` (meaning "currently active").

dbt builds SCD Type 2 tables automatically with `dbt snapshot`:
```sql
{% snapshot dim_customers %}
{{
    config(
        target_database='pysparkcatalog',
        target_schema='gold',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='last_updated_timestamp'
    )
}}
SELECT * FROM {{ source('silver', 'customers') }}
{% endsnapshot %}
```
dbt automatically manages 4 metadata columns on every snapshot table: `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from`, and `dbt_valid_to`.

### Concept 5: Gold Star Schema & Analytics Marts
- **[fact_trips.sql](../dbt_project/models/gold/fact_trips.sql):** Joins `silver.trips` with aggregated `silver.payments` and calculates `fare_per_km` using our `safe_divide` macro.
- **[gold_driver_performance.sql](../dbt_project/models/gold/gold_driver_performance.sql):** Ready-to-query driver leaderboard (total trips, completed/cancelled counts, total fare, distance, average duration).
- **[gold_city_revenue.sql](../dbt_project/models/gold/gold_city_revenue.sql):** Ready-to-query revenue and approved online payment counts by pickup location.

### Concept 6: Automated Data Quality Tests ([schema.yml](../dbt_project/models/schema.yml))
Running `dbt test` automatically executes SQL assertions against your tables and fails the pipeline if bad data slips in:
- `unique` — verifies no duplicate primary keys exist (e.g., `trip_id`, `driver_id`).
- `not_null` — verifies required keys are never `NULL`.
- `accepted_values` — verifies `trip_status` only contains `Completed`, `Cancelled`, or `Ongoing`.

---

## 6. Orchestration: Databricks Lakeflow Jobs (Serverless)

**Job Spec:** [jobs/pyspark_dbt_pipeline.json](../jobs/pyspark_dbt_pipeline.json)

Instead of manually clicking "Run" on notebooks one by one, production pipelines run as an automated **DAG (Directed Acyclic Graph)** in **Databricks Lakeflow Jobs**:

```mermaid
flowchart LR
    T1["Task 1: bronze_ingestion (PySpark Notebook)"] --> T2["Task 2: silver_transformation (PySpark Notebook)"]
    T2 --> T3["Task 3: dbt_transformations (dbt run -> dbt snapshot -> dbt test)"]
```

In our workspace job **`PySpark_DBT_End_To_End_Pipeline`**:
1. **Task 1 (`bronze_ingestion`)** runs on Serverless compute and streams any new CSV files into `pysparkcatalog.bronze.*`.
2. **Task 2 (`silver_transformation`)** runs only if Task 1 succeeds, cleansing and upserting the 5 entities into `pysparkcatalog.silver.*`.
3. **Task 3 (`dbt_transformations`)** runs only if Task 2 succeeds, executing:
   - `dbt run` — builds `silver.trips`, `gold.fact_trips`, `gold.gold_driver_performance`, and `gold.gold_city_revenue`.
   - `dbt snapshot` — updates all 5 SCD Type 2 `gold.dim_*` tables.
   - `dbt test` — validates all data quality rules.

---

## 7. Quick-Review Glossary (Great for Interviews!)

| Term | Plain-English Meaning |
|---|---|
| **Medallion Architecture** | 3-layer data lakehouse design: **Bronze** (raw) → **Silver** (cleaned/deduped) → **Gold** (business star schema & KPIs). |
| **Unity Catalog** | Databricks' governance layer using `catalog.schema.table` names and Volumes for raw files. |
| **Delta Lake** | Storage format on top of Parquet that adds ACID transactions, `MERGE` upserts, schema enforcement, and time travel. |
| **Checkpoint** | A bookmark folder used by Spark Structured Streaming to remember which files were already processed. |
| **`trigger(availableNow=True)`** | Runs a Spark stream once to process all newly arrived data, then shuts down—streaming semantics at batch cost. |
| **Window Function (`row_number`)** | Ranks rows within each primary-key group so you can keep only the latest record (`rn = 1`) for deduplication. |
| **Upsert (`MERGE INTO`)** | Updates matching rows if newer and inserts non-matching rows in a single atomic operation. |
| **Incremental Model (`is_incremental()`)** | A dbt model that processes only new/changed rows after the first full load. |
| **SCD Type 1 vs. Type 2** | **Type 1** overwrites old values (no history). **Type 2** keeps every historical version with `valid_from` / `valid_to` timestamps. |
| **Star Schema** | A Gold-layer design with a central **Fact** table (metrics/events) surrounded by **Dimension** tables (context). |
| **Jinja & Macros** | Templating language inside dbt SQL that enables loops, `if` blocks, and reusable SQL functions. |
| **Lakeflow Jobs** | Databricks' built-in workflow orchestrator that chains notebooks, SQL, and dbt tasks together on serverless compute. |
