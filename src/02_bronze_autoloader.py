# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Bronze: load the CSV files into tables
# MAGIC
# MAGIC 把 `01` 產生的 CSV 讀進 Delta 資料表，**內容完全不改**，全部存成文字。
# MAGIC
# MAGIC | CSV 檔（landing） | 資料表（bronze） |
# MAGIC |---|---|
# MAGIC | `kna1` 客戶 | `o2c.bronze.kna1` |
# MAGIC | `vbak` 訂單 | `o2c.bronze.vbak` |
# MAGIC | `vbap` 訂單品項 | `o2c.bronze.vbap` |
# MAGIC | `lips` 出貨品項 | `o2c.bronze.lips` |
# MAGIC
# MAGIC **Auto Loader 是什麼？** 自動讀新檔案的工具。它有一本「簽收簿」（checkpoint），記下哪些檔案讀過了，所以重跑不會重複讀。
# MAGIC
# MAGIC **為什麼全部存成文字？** 這樣遇到奇怪的值也不會讀取失敗。日期和數字等到 silver 再轉換。

# COMMAND ----------

# 1. PARAMETERS: where to read from, and which tables to load.

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "o2c")
catalog = dbutils.widgets.get("catalog")

landing = f"/Volumes/{catalog}/landing/sap_extracts"      # CSV 檔的位置
checkpoints = f"/Volumes/{catalog}/landing/checkpoints"   # 簽收簿的位置
tables = ["kna1", "vbak", "vbap", "lips"]

# COMMAND ----------

# 2. LOAD each folder of CSV files into one bronze table.

def ingest(table):
    # 讀取：設定要怎麼讀 CSV
    stream = (
        spark.readStream.format("cloudFiles")                               # cloudFiles = Auto Loader
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{checkpoints}/{table}/_schema")  # 記住有哪些欄位
        .option("cloudFiles.inferColumnTypes", "false")                     # 不猜型別，全部當文字
        .option("header", "true")                                           # 第一列是欄位名稱
        .option("pathGlobFilter", "*.csv")                                  # 只讀 .csv
        .load(f"{landing}/{table}/")
        .withColumn("_ingested_at", F.current_timestamp())                  # 多加一欄：讀進來的時間
        .withColumn("_source_file", F.col("_metadata.file_path"))           # 多加一欄：來自哪個檔案
    )
    # 寫入：存成 bronze 資料表
    query = (
        stream.writeStream
        .option("checkpointLocation", f"{checkpoints}/{table}/_checkpoint")  # 簽收簿
        .option("mergeSchema", "true")                                      # 來源多了新欄位也能存
        .trigger(availableNow=True)                                         # 讀完現有的新檔案就停止
        .toTable(f"{catalog}.bronze.{table}")
    )
    query.awaitTermination()                                                # 等它寫完
    total = spark.table(f"{catalog}.bronze.{table}").count()
    print(f"bronze.{table}: {total} rows in total")


for t in tables:
    ingest(t)
