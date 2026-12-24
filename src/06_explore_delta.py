# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Explore: where the data lives, history, time travel
# MAGIC
# MAGIC Interactive notebook, not part of the job. Run it after the second extract
# MAGIC (`include_changes = true`) to see the MERGE at work.

# COMMAND ----------

dbutils.widgets.text("catalog", "o2c")
c = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md ## Physical location of a managed table (abfss path in your ADLS account)

# COMMAND ----------

display(spark.sql(f"DESCRIBE DETAIL {c}.silver.sales_orders")
        .select("name", "location", "format", "numFiles", "sizeInBytes"))

# COMMAND ----------

# MAGIC %md ## Transaction log: every write and MERGE is a version

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {c}.silver.sales_orders")
        .select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time travel: the corrected orders before and after the second load
# MAGIC Version 0 is the CREATE TABLE, version 1 the first MERGE. If you ran silver more often,
# MAGIC pick the version just before the second load from the history above.

# COMMAND ----------

display(spark.sql(f"""
SELECT cur.sales_order_id,
       old.net_value  AS net_value_v1,
       cur.net_value  AS net_value_now,
       cur.changed_on
FROM {c}.silver.sales_orders cur
JOIN {c}.silver.sales_orders VERSION AS OF 1 old USING (sales_order_id)
WHERE cur.net_value <> old.net_value
ORDER BY sales_order_id
LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md ## Ingestion lineage in bronze

# COMMAND ----------

display(spark.sql(f"""
SELECT _source_file, count(*) AS rows, min(_ingested_at) AS ingested_at
FROM {c}.bronze.vbak
GROUP BY _source_file
ORDER BY ingested_at
"""))
