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

# 1. PARAMETERS: which month to export, and where the files go.
# Nothing is read or written yet.

from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F

# Input boxes: (name, default value)
dbutils.widgets.text("catalog", "o2c")
dbutils.widgets.text("extract_month", "1995-01")
dbutils.widgets.dropdown("include_changes", "false", ["true", "false"])

catalog = dbutils.widgets.get("catalog")
month = dbutils.widgets.get("extract_month")
include_changes = dbutils.widgets.get("include_changes") == "true"

# Time of this run, used as folder name so runs never overwrite each other
now = datetime.now(timezone.utc)
run_ts = now.strftime("%Y%m%d%H%M%S")
today_sap = now.strftime("%Y%m%d")
prev_month = (datetime.strptime(f"{month}-01", "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m")
landing = f"/Volumes/{catalog}/landing/sap_extracts"

print(f"Extract month {month}, run {run_ts}, changes for {prev_month}: {include_changes}")

# COMMAND ----------

# 2. HELPER FUNCTIONS: only defined here, used in the next cells.
#   sap_key   1          -> 0000000001
#   sap_date  1995-01-05 -> 19950105
#   to_vbak   orders     -> SAP table VBAK (order header)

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
        sap_key("o_orderkey", 10).alias("VBELN"),                         # 訂單編號
        sap_date("o_orderdate").alias("ERDAT"),                           # 建立日期
        F.lit("TA").alias("AUART"),                                       # 訂單類型 (TA = 一般訂單)
        sap_key("o_custkey", 10).alias("KUNNR"),                          # 客戶編號
        F.col("o_totalprice").cast("decimal(15,2)").cast("string").alias("NETWR"),  # 淨額
        F.lit("EUR").alias("WAERK"),                                      # 幣別
        status.alias("GBSTK"),                                            # 處理狀態 (A/B/C)
        (F.lit(changed_on) if changed_on else sap_date("o_orderdate")).alias("AEDAT"),  # 修改日期
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 的筆記：四張 SAP 表是怎麼做出來的
# MAGIC
# MAGIC **套路都一樣：** 從範例資料挑出要的 → 處理一下 → 改成 SAP 的欄位名字。
# MAGIC
# MAGIC | SAP 表 | 一列代表什麼 | 從哪裡來 |
# MAGIC |---|---|---|
# MAGIC | `kna1` | 一個客戶 | customer + nation |
# MAGIC | `vbak` | 一張訂單 | orders |
# MAGIC | `vbap` | 訂單裡的一個品項 | lineitem |
# MAGIC | `lips` | 一個品項的出貨 | lineitem |
# MAGIC
# MAGIC **Q：`orders` 那行沒有寫 1995，怎麼知道是哪個月？**
# MAGIC 看最後面的 `month`，它來自最上面的輸入格 `extract_month`（1995-01）。日期的年月跟它一樣的訂單才留下。
# MAGIC
# MAGIC **Q：`lineitems` 是什麼？**
# MAGIC 訂單裡買了哪些東西。一張訂單可以有很多列：
# MAGIC
# MAGIC | l_orderkey（訂單號） | 料號 | 數量 |
# MAGIC |---|---|---|
# MAGIC | 1 | 77 | 5 |
# MAGIC | 1 | 78 | 1 |
# MAGIC | 2 | 79 | 2 |
# MAGIC
# MAGIC **Q：`lineitems` 的 join 在做什麼？**
# MAGIC 篩選。例如一月只有訂單 1 和 2，品項就只留下屬於 1 或 2 的。
# MAGIC `l_orderkey` 指向訂單表，這種欄位叫**外鍵（foreign key）**。
# MAGIC
# MAGIC **Q：`kna1` 為什麼有兩個 join？**
# MAGIC 1. 接 `nation`：客戶表只有國家號碼，要查出名字（例如 1 → GERMANY）。不是在篩選國籍。
# MAGIC 2. 接 `orders` 的客戶號：只留這個月有下單的客戶。`distinct()` 去掉重複，下了三張單也只留一次。
# MAGIC
# MAGIC **Q：`vbak = to_vbak(orders)` 是什麼？**
# MAGIC 把訂單丟進第 2 格做好的工具，變成 SAP 的訂單表頭。
# MAGIC
# MAGIC **Q：`if include_changes` 呢？**
# MAGIC 現在是 `false`，會跳過。選 `true` 才會重送上個月 200 張訂單，價格加 5%，修改日期換成今天。
# MAGIC
# MAGIC **Q：`item_no` 是一張表嗎？**
# MAGIC 不是，是一條規則：1 → 000010，2 → 000020。`vbap` 和 `lips` 都會用到。
# MAGIC
# MAGIC **Q：`vbap` 的淨額怎麼算？**
# MAGIC 原價 ×（1 − 折扣）。例如 100 ×（1 − 0.1）= 90。
# MAGIC
# MAGIC **Q：`lips` 的編號怎麼看？**
# MAGIC `VBELN` 是出貨單號：8 + 訂單號，例如 8000000001。`VGBEL` 是它對應的訂單號。
# MAGIC
# MAGIC **Q：為什麼跑完沒有輸出？**
# MAGIC Spark 先記下要怎麼做，到第 4 格寫檔案時才真的計算。

# COMMAND ----------

# 3. BUILD THE FOUR SAP TABLES from the TPC-H sample data (one month).

orders = spark.table("samples.tpch.orders").where(F.date_format("o_orderdate", "yyyy-MM") == month)
lineitems = spark.table("samples.tpch.lineitem").join(
    orders.select(F.col("o_orderkey").alias("l_orderkey")), "l_orderkey"
)

kna1 = (
    spark.table("samples.tpch.customer")
    .join(spark.table("samples.tpch.nation"), F.col("c_nationkey") == F.col("n_nationkey"))
    .join(orders.select(F.col("o_custkey").alias("c_custkey")).distinct(), "c_custkey")
    .select(
        sap_key("c_custkey", 10).alias("KUNNR"),                          # 客戶編號
        F.col("c_name").alias("NAME1"),                                   # 客戶名稱
        F.col("n_name").alias("LAND1"),                                   # 國家
        F.col("c_mktsegment").alias("BRSCH"),                             # 產業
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
    sap_key("l_orderkey", 10).alias("VBELN"),                             # 訂單編號
    item_no.alias("POSNR"),                                               # 品項編號
    sap_key("l_partkey", 18).alias("MATNR"),                              # 物料編號
    F.col("l_quantity").cast("decimal(13,3)").cast("string").alias("KWMENG"),  # 訂購數量
    (F.col("l_extendedprice") * (1 - F.col("l_discount"))).cast("decimal(15,2)").cast("string").alias("NETWR"),  # 淨額
    F.lit("EUR").alias("WAERK"),                                          # 幣別
)

lips = lineitems.select(
    F.concat(F.lit("8"), sap_key("l_orderkey", 9)).alias("VBELN"),        # 出貨單編號
    item_no.alias("POSNR"),                                               # 出貨品項
    sap_key("l_orderkey", 10).alias("VGBEL"),                             # 對應的訂單編號
    item_no.alias("VGPOS"),                                               # 對應的訂單品項
    sap_date("l_commitdate").alias("LFDAT"),                              # 預計出貨日
    sap_date("l_shipdate").alias("WADAT_IST"),                            # 實際出貨日
    F.col("l_quantity").cast("decimal(13,3)").cast("string").alias("LFIMG"),  # 出貨數量
)

# COMMAND ----------

# 4. WRITE THE CSV FILES into the landing volume, one folder per table and run.

def write_extract(df, table):
    path = f"{landing}/{table}/{month}_{run_ts}"
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)
    print(f"{table.upper():5} {df.count():>8} rows -> {path}")


for name, df in {"kna1": kna1, "vbak": vbak, "vbap": vbap, "lips": lips}.items():
    write_extract(df, name)

# 輸出範例（用 3 張假訂單在本機測試的結果，還沒有在 Databricks 上執行，
# 真正的筆數會多很多）：
#
# KNA1         2 rows -> /Volumes/o2c/landing/sap_extracts/kna1/1995-01_<執行時間>
# VBAK         2 rows -> /Volumes/o2c/landing/sap_extracts/vbak/1995-01_<執行時間>
# VBAP         3 rows -> /Volumes/o2c/landing/sap_extracts/vbap/1995-01_<執行時間>
# LIPS         3 rows -> /Volumes/o2c/landing/sap_extracts/lips/1995-01_<執行時間>
#
# VBAK 的 CSV 內容：
# VBELN,ERDAT,AUART,KUNNR,NETWR,WAERK,GBSTK,AEDAT
# 0000000001,19950105,TA,0000000010,100.50,EUR,A,19950105
# 0000000002,19950131,TA,0000000011,200.00,EUR,C,19950131
