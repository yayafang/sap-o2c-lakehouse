# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Source simulator: SAP-style extracts
# MAGIC
# MAGIC Stands in for the source system. Reads the TPC-H sample data that ships with every
# MAGIC Databricks workspace (`samples.tpch`) and writes one month of data as CSV files in a
# MAGIC simplified SAP table layout into the landing volume.
# MAGIC
# MAGIC | SAP table | Meaning | TPC-H source |
# MAGIC |---|---|---|
# MAGIC | KNA1 | Customer master | customer + nation |
# MAGIC | VBAK | Sales document header | orders |
# MAGIC | VBAP | Sales document item | lineitem |
# MAGIC | LIPS | Delivery item (simplified, carries LFDAT / WADAT_IST which sit on LIKP in real SAP) | lineitem |
# MAGIC
# MAGIC Typical SAP quirks are kept on purpose so the silver layer has real work to do:
# MAGIC dates as `YYYYMMDD` strings, keys with leading zeros, cryptic column names, status codes.
# MAGIC
# MAGIC With `include_changes = true` the run also re-sends 200 orders of the previous month
# MAGIC with a price correction and a newer change date (AEDAT), to exercise the MERGE logic.

# COMMAND ----------

# =============================================================================
# 1. PARAMETERS
# -----------------------------------------------------------------------------
# Decides WHICH month we pretend SAP is exporting and WHERE the files will go.
# This cell only prepares Python variables. No data is read or written yet.
#
# Widgets (input boxes at the top of the notebook):
#   catalog         = Unity Catalog catalog to use (created in notebook 00)
#   extract_month   = the month to export, format YYYY-MM
#   include_changes = "true" also re-sends 200 orders of the previous month with
#                     a corrected price, to test the MERGE in notebook 03.
#                     Leave it on "false" for the first run.
#
# Example with the default values:
#   month      = "1995-01"
#   prev_month = "1994-12"
#   landing    = "/Volumes/o2c/landing/sap_extracts"
# =============================================================================

from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F

# Create the input boxes: (name, default value)
dbutils.widgets.text("catalog", "o2c")
dbutils.widgets.text("extract_month", "1995-01")
dbutils.widgets.dropdown("include_changes", "false", ["true", "false"])

# Read the current values. Widgets always return text, so "true" is compared
# with == to get a real True / False
catalog = dbutils.widgets.get("catalog")
month = dbutils.widgets.get("extract_month")
include_changes = dbutils.widgets.get("include_changes") == "true"

# Time of this run. run_ts becomes part of the folder name, so every run gets
# its own folder and never overwrites an older extract
now = datetime.now(timezone.utc)
run_ts = now.strftime("%Y%m%d%H%M%S")
# Today in SAP date format (YYYYMMDD), used as change date for corrected orders
today_sap = now.strftime("%Y%m%d")
# First day of the month minus one day = a day in the previous month
prev_month = (datetime.strptime(f"{month}-01", "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m")
# Path of the external volume from notebook 00 (files are stored in Azure)
landing = f"/Volumes/{catalog}/landing/sap_extracts"

# Check the values before any file is written
print(f"Extract month {month}, run {run_ts}, changes for {prev_month}: {include_changes}")

# COMMAND ----------

# =============================================================================
# 2. HELPER FUNCTIONS
# -----------------------------------------------------------------------------
# Three small tools that make normal data look like SAP data. This cell only
# DEFINES them. Nothing runs until a later cell calls them.
#
#   sap_key   adds leading zeros    1           -> 0000000001
#   sap_date  changes date format   1995-01-05  -> 19950105
#   to_vbak   turns TPC-H orders into the SAP table VBAK (sales order header)
#
# F.col("x") means "the column named x", so each step describes a whole column,
# not a single value.
# =============================================================================

def sap_key(col, length):
    """SAP keys are character fields with leading zeros (ALPHA conversion)."""
    return F.lpad(F.col(col).cast("string"), length, "0")


def sap_date(col):
    """SAP stores dates as text without dashes: YYYYMMDD."""
    return F.date_format(F.col(col), "yyyyMMdd")


def to_vbak(orders_df, changed_on=None):
    """Rename and reformat order columns to VBAK. changed_on is only set for corrections."""
    # Translate the TPC-H status letter into the SAP overall status (GBSTK)
    status = (
        F.when(F.col("o_orderstatus") == "F", "C")   # completely processed
        .when(F.col("o_orderstatus") == "P", "B")    # partially processed
        .otherwise("A")                              # not yet processed
    )
    return orders_df.select(
        sap_key("o_orderkey", 10).alias("VBELN"),
        sap_date("o_orderdate").alias("ERDAT"),
        F.lit("TA").alias("AUART"),
        sap_key("o_custkey", 10).alias("KUNNR"),
        F.col("o_totalprice").cast("decimal(15,2)").cast("string").alias("NETWR"),
        F.lit("EUR").alias("WAERK"),
        status.alias("GBSTK"),
        (F.lit(changed_on) if changed_on else sap_date("o_orderdate")).alias("AEDAT"),
    )

# COMMAND ----------

orders = spark.table("samples.tpch.orders").where(F.date_format("o_orderdate", "yyyy-MM") == month)
lineitems = spark.table("samples.tpch.lineitem").join(
    orders.select(F.col("o_orderkey").alias("l_orderkey")), "l_orderkey"
)

kna1 = (
    spark.table("samples.tpch.customer")
    .join(spark.table("samples.tpch.nation"), F.col("c_nationkey") == F.col("n_nationkey"))
    .join(orders.select(F.col("o_custkey").alias("c_custkey")).distinct(), "c_custkey")
    .select(
        sap_key("c_custkey", 10).alias("KUNNR"),
        F.col("c_name").alias("NAME1"),
        F.col("n_name").alias("LAND1"),        # simplified: country name instead of ISO code
        F.col("c_mktsegment").alias("BRSCH"),  # industry key
    )
)

vbak = to_vbak(orders)

if include_changes:
    corrections = (
        spark.table("samples.tpch.orders")
        .where(F.date_format("o_orderdate", "yyyy-MM") == prev_month)
        .orderBy("o_orderkey")
        .limit(200)
        .withColumn("o_totalprice", F.round(F.col("o_totalprice") * 1.05, 2))
        .withColumn("o_orderstatus", F.lit("F"))
    )
    vbak = vbak.unionByName(to_vbak(corrections, changed_on=today_sap))

item_no = F.lpad((F.col("l_linenumber") * 10).cast("string"), 6, "0")

vbap = lineitems.select(
    sap_key("l_orderkey", 10).alias("VBELN"),
    item_no.alias("POSNR"),
    sap_key("l_partkey", 18).alias("MATNR"),
    F.col("l_quantity").cast("decimal(13,3)").cast("string").alias("KWMENG"),
    (F.col("l_extendedprice") * (1 - F.col("l_discount"))).cast("decimal(15,2)").cast("string").alias("NETWR"),
    F.lit("EUR").alias("WAERK"),
)

lips = lineitems.select(
    F.concat(F.lit("8"), sap_key("l_orderkey", 9)).alias("VBELN"),  # delivery number
    item_no.alias("POSNR"),
    sap_key("l_orderkey", 10).alias("VGBEL"),                        # reference sales order
    item_no.alias("VGPOS"),                                          # reference sales order item
    sap_date("l_commitdate").alias("LFDAT"),                         # planned delivery date
    sap_date("l_shipdate").alias("WADAT_IST"),                       # actual goods issue date
    F.col("l_quantity").cast("decimal(13,3)").cast("string").alias("LFIMG"),
)

# COMMAND ----------

def write_extract(df, table):
    path = f"{landing}/{table}/{month}_{run_ts}"
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)
    print(f"{table.upper():5} {df.count():>8} rows -> {path}")


for name, df in {"kna1": kna1, "vbak": vbak, "vbap": vbap, "lips": lips}.items():
    write_extract(df, name)
