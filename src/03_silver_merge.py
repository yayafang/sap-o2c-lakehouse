# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Silver: clean, type, deduplicate, MERGE
# MAGIC
# MAGIC - Translates SAP column names into business names
# MAGIC - Parses `YYYYMMDD` strings into dates and casts amounts to decimals (`try_` functions, so bad
# MAGIC   values become NULL and are caught by the quality checks instead of crashing the job)
# MAGIC - Keeps only the latest version of every key (`QUALIFY row_number()`)
# MAGIC - Upserts with `MERGE INTO` (SCD type 1). The `_ingested_at` condition makes reruns idempotent:
# MAGIC   running the job twice on the same data changes nothing.

# COMMAND ----------

dbutils.widgets.text("catalog", "o2c")
c = dbutils.widgets.get("catalog")


def sap_date(col):
    return f"to_date(try_to_timestamp({col}, 'yyyyMMdd'))"

# COMMAND ----------

# MAGIC %md ## Customers (KNA1)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {c}.silver.customers (
  customer_id   STRING NOT NULL,
  customer_name STRING,
  country       STRING,
  industry      STRING,
  _ingested_at  TIMESTAMP
) COMMENT 'Customer master from SAP KNA1 (SCD type 1)'
""")

spark.sql(f"""
MERGE INTO {c}.silver.customers AS t
USING (
  SELECT KUNNR                AS customer_id,
         trim(NAME1)          AS customer_name,
         initcap(trim(LAND1)) AS country,
         upper(trim(BRSCH))   AS industry,
         _ingested_at
  FROM {c}.bronze.kna1
  WHERE KUNNR IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY KUNNR ORDER BY _ingested_at DESC) = 1
) AS s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s._ingested_at > t._ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").display()

# COMMAND ----------

# MAGIC %md ## Sales orders (VBAK)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {c}.silver.sales_orders (
  sales_order_id STRING NOT NULL,
  order_date     DATE,
  order_type     STRING,
  customer_id    STRING,
  net_value      DECIMAL(15,2),
  currency       STRING,
  overall_status STRING,
  changed_on     DATE,
  _ingested_at   TIMESTAMP
) COMMENT 'Sales order headers from SAP VBAK (SCD type 1)'
""")

spark.sql(f"""
MERGE INTO {c}.silver.sales_orders AS t
USING (
  SELECT VBELN                                AS sales_order_id,
         {sap_date('ERDAT')}                  AS order_date,
         AUART                                AS order_type,
         KUNNR                                AS customer_id,
         try_cast(NETWR AS DECIMAL(15,2))     AS net_value,
         WAERK                                AS currency,
         CASE GBSTK WHEN 'A' THEN 'open'
                    WHEN 'B' THEN 'partially_processed'
                    WHEN 'C' THEN 'completed' END AS overall_status,
         {sap_date('AEDAT')}                  AS changed_on,
         _ingested_at
  FROM {c}.bronze.vbak
  WHERE VBELN IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY VBELN ORDER BY AEDAT DESC, _ingested_at DESC) = 1
) AS s
ON t.sales_order_id = s.sales_order_id
WHEN MATCHED AND s._ingested_at > t._ingested_at AND s.changed_on >= t.changed_on THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").display()

# COMMAND ----------

# MAGIC %md ## Sales order items (VBAP)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {c}.silver.sales_order_items (
  sales_order_id STRING NOT NULL,
  item_no        STRING NOT NULL,
  material_id    STRING,
  order_qty      DECIMAL(13,3),
  net_value      DECIMAL(15,2),
  currency       STRING,
  _ingested_at   TIMESTAMP
) COMMENT 'Sales order items from SAP VBAP (SCD type 1)'
""")

spark.sql(f"""
MERGE INTO {c}.silver.sales_order_items AS t
USING (
  SELECT VBELN                            AS sales_order_id,
         POSNR                            AS item_no,
         MATNR                            AS material_id,
         try_cast(KWMENG AS DECIMAL(13,3)) AS order_qty,
         try_cast(NETWR AS DECIMAL(15,2))  AS net_value,
         WAERK                            AS currency,
         _ingested_at
  FROM {c}.bronze.vbap
  WHERE VBELN IS NOT NULL AND POSNR IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY VBELN, POSNR ORDER BY _ingested_at DESC) = 1
) AS s
ON t.sales_order_id = s.sales_order_id AND t.item_no = s.item_no
WHEN MATCHED AND s._ingested_at > t._ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").display()

# COMMAND ----------

# MAGIC %md ## Deliveries (LIPS)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {c}.silver.deliveries (
  delivery_id             STRING NOT NULL,
  item_no                 STRING NOT NULL,
  sales_order_id          STRING,
  sales_order_item_no     STRING,
  planned_delivery_date   DATE,
  actual_goods_issue_date DATE,
  delivered_qty           DECIMAL(13,3),
  _ingested_at            TIMESTAMP
) COMMENT 'Delivery items from SAP LIPS (simplified, SCD type 1)'
""")

spark.sql(f"""
MERGE INTO {c}.silver.deliveries AS t
USING (
  SELECT VBELN                            AS delivery_id,
         POSNR                            AS item_no,
         VGBEL                            AS sales_order_id,
         VGPOS                            AS sales_order_item_no,
         {sap_date('LFDAT')}              AS planned_delivery_date,
         {sap_date('WADAT_IST')}          AS actual_goods_issue_date,
         try_cast(LFIMG AS DECIMAL(13,3)) AS delivered_qty,
         _ingested_at
  FROM {c}.bronze.lips
  WHERE VBELN IS NOT NULL AND POSNR IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY VBELN, POSNR ORDER BY _ingested_at DESC) = 1
) AS s
ON t.delivery_id = s.delivery_id AND t.item_no = s.item_no
WHEN MATCHED AND s._ingested_at > t._ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").display()
