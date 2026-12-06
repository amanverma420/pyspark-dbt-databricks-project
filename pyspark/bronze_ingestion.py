# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Incremental Spark Structured Streaming Ingestion
# MAGIC Reads each raw CSV entity from `/Volumes/pysparkcatalog/source/source_data/<entity>/`
# MAGIC using its own inferred schema and appends incrementally to `pysparkcatalog.bronze.<entity>`
# MAGIC with `trigger(availableNow=True)` and per-entity checkpoints.

# COMMAND ----------

entities = ["customers", "trips", "locations", "payments", "vehicles", "drivers"]

for entity in entities:
    source_path = f"/Volumes/pysparkcatalog/source/source_data/{entity}/"
    checkpoint_path = f"/Volumes/pysparkcatalog/bronze/checkpoint/{entity}"
    target_table = f"pysparkcatalog.bronze.{entity}"

    # Infer each entity's own schema from the source CSV files
    df_batch = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(source_path)
    )
    schema_entity = df_batch.schema

    # Incremental Spark Structured Streaming ingestion into Bronze Delta table
    df_stream = (
        spark.readStream.format("csv")
        .option("header", True)
        .schema(schema_entity)
        .load(source_path)
    )

    query = (
        df_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()

    row_count = spark.table(target_table).count()
    print(f"Successfully processed {target_table}: {row_count} rows")
