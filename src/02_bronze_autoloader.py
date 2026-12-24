# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Bronze: incremental ingestion with Auto Loader
# MAGIC
# MAGIC - Reads new CSV files from the landing volume with Auto Loader (`cloudFiles`)
# MAGIC - The checkpoint remembers which files were already processed, so a rerun only picks up new files
# MAGIC - All columns stay strings (no type inference): bronze is a faithful copy of the source
# MAGIC - Adds `_ingested_at` and `_source_file` for lineage and deduplication
# MAGIC - `trigger(availableNow=True)` processes everything new and then stops, so it runs as a batch job

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "o2c")
catalog = dbutils.widgets.get("catalog")

landing = f"/Volumes/{catalog}/landing/sap_extracts"
checkpoints = f"/Volumes/{catalog}/landing/checkpoints"
tables = ["kna1", "vbak", "vbap", "lips"]

# COMMAND ----------

def ingest(table):
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{checkpoints}/{table}/_schema")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("pathGlobFilter", "*.csv")
        .load(f"{landing}/{table}/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    query = (
        stream.writeStream
        .option("checkpointLocation", f"{checkpoints}/{table}/_checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{catalog}.bronze.{table}")
    )
    query.awaitTermination()
    rows = sum(p.get("numInputRows", 0) for p in query.recentProgress)
    print(f"bronze.{table}: {rows} new rows")


for t in tables:
    ingest(t)
