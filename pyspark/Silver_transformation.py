# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — PySpark Cleansing, Deduplication & Delta Upsert (MERGE)
# MAGIC Transforms `customers`, `drivers`, `locations`, `payments`, and `vehicles` from
# MAGIC `pysparkcatalog.bronze.*` into `pysparkcatalog.silver.*` using `utils/custom_utils.py`.

# COMMAND ----------

import os
import sys
import importlib
from pyspark.sql.functions import col, concat_ws, regexp_replace, split, upper, trim, when

current_dir = os.getcwd()
if current_dir not in sys.path:
    sys.path.append(current_dir)

import utils.custom_utils
importlib.reload(utils.custom_utils)
from utils.custom_utils import transformation

trans = transformation()


def save_or_upsert(df, key_cols, target_table, cdc_col="last_updated_timestamp"):
    if not spark.catalog.tableExists(target_table):
        df.write.format("delta").mode("append").saveAsTable(target_table)
    else:
        trans.upsert(df, key_cols, target_table, cdc_col)
    print(f"Loaded {target_table}: {spark.table(target_table).count()} rows")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Customers

# COMMAND ----------

df_cust = spark.read.table("pysparkcatalog.bronze.customers")
df_cust = (
    df_cust.withColumn("domain", split(col("email"), "@").getItem(1))
    .withColumn("phone_number", regexp_replace(col("phone_number"), r"[^0-9]", ""))
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name")))
    .drop("first_name", "last_name")
)
df_cust = trans.dedup(df_cust, ["customer_id"], "last_updated_timestamp")
df_cust = trans.process_timestamp(df_cust)
save_or_upsert(df_cust, ["customer_id"], "pysparkcatalog.silver.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Drivers

# COMMAND ----------

df_drivers = spark.read.table("pysparkcatalog.bronze.drivers")
df_drivers = (
    df_drivers.withColumn("phone_number", regexp_replace(col("phone_number"), r"[^0-9]", ""))
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name")))
    .drop("first_name", "last_name")
)
df_drivers = trans.dedup(df_drivers, ["driver_id"], "last_updated_timestamp")
df_drivers = trans.process_timestamp(df_drivers)
save_or_upsert(df_drivers, ["driver_id"], "pysparkcatalog.silver.drivers")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Locations

# COMMAND ----------

df_loc = spark.read.table("pysparkcatalog.bronze.locations")
df_loc = trans.dedup(df_loc, ["location_id"], "last_updated_timestamp")
df_loc = trans.process_timestamp(df_loc)
save_or_upsert(df_loc, ["location_id"], "pysparkcatalog.silver.locations")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Payments

# COMMAND ----------

df_pay = spark.read.table("pysparkcatalog.bronze.payments")
df_pay = df_pay.withColumn(
    "online_payment_status",
    when(
        (col("payment_method") == "Card") & (col("payment_status") == "Success"),
        "APPROVED",
    )
    .when(
        (col("payment_method") == "Card") & (col("payment_status").isin("Failed", "Pending")),
        "PENDING",
    )
    .otherwise("NOT_APPLICABLE"),
)
df_pay = trans.dedup(df_pay, ["payment_id"], "last_updated_timestamp")
df_pay = trans.process_timestamp(df_pay)
save_or_upsert(df_pay, ["payment_id"], "pysparkcatalog.silver.payments")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Vehicles

# COMMAND ----------

df_veh = spark.read.table("pysparkcatalog.bronze.vehicles")
df_veh = df_veh.withColumn("make", upper(trim(col("make"))))
df_veh = trans.dedup(df_veh, ["vehicle_id"], "last_updated_timestamp")
df_veh = trans.process_timestamp(df_veh)
save_or_upsert(df_veh, ["vehicle_id"], "pysparkcatalog.silver.vehicles")
