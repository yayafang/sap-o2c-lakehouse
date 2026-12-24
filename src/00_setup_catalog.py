# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup: catalog, schemas, volumes
# MAGIC
# MAGIC Creates the Unity Catalog objects for the lakehouse.
# MAGIC
# MAGIC **Where the data lives**
# MAGIC - `landing` container in ADLS Gen2: raw SAP-style CSV extracts, exposed as an *external volume*
# MAGIC - `lakehouse` container in ADLS Gen2: managed storage location of the catalog, so every
# MAGIC   bronze / silver / gold Delta table is physically stored there
# MAGIC - Access goes through an *Access Connector for Azure Databricks* (managed identity),
# MAGIC   registered in Unity Catalog as a *storage credential*. No storage keys in code.
# MAGIC
# MAGIC Prerequisite (one time, in Catalog Explorer): create the storage credential from the
# MAGIC Access Connector resource ID. See README, phase 0.

# COMMAND ----------

dbutils.widgets.text("catalog", "o2c")
dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("storage_credential", "o2c_access_connector")
dbutils.widgets.dropdown("use_external_storage", "true", ["true", "false"])

catalog = dbutils.widgets.get("catalog")
storage_account = dbutils.widgets.get("storage_account").strip()
storage_credential = dbutils.widgets.get("storage_credential").strip()
use_external = dbutils.widgets.get("use_external_storage") == "true"

if use_external and not storage_account:
    raise ValueError("Set the storage_account widget, or set use_external_storage to false")

landing_url = f"abfss://landing@{storage_account}.dfs.core.windows.net/"
lakehouse_url = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/"

# COMMAND ----------

# MAGIC %md ## External locations and catalog

# COMMAND ----------

if use_external:
    spark.sql(f"""
        CREATE EXTERNAL LOCATION IF NOT EXISTS o2c_landing
        URL '{landing_url}'
        WITH (STORAGE CREDENTIAL `{storage_credential}`)
        COMMENT 'Landing zone for raw SAP-style extracts'
    """)
    spark.sql(f"""
        CREATE EXTERNAL LOCATION IF NOT EXISTS o2c_lakehouse
        URL '{lakehouse_url}'
        WITH (STORAGE CREDENTIAL `{storage_credential}`)
        COMMENT 'Managed storage for the o2c catalog'
    """)
    spark.sql(f"""
        CREATE CATALOG IF NOT EXISTS {catalog}
        MANAGED LOCATION '{lakehouse_url}{catalog}'
        COMMENT 'SAP-style order-to-cash lakehouse'
    """)
else:
    # Fallback: data goes to the workspace default managed storage.
    # If CREATE CATALOG fails here, set the catalog widget to your workspace catalog instead.
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'SAP-style order-to-cash lakehouse'")

# COMMAND ----------

# MAGIC %md ## Schemas (medallion layers) and volumes

# COMMAND ----------

schemas = {
    "landing": "Raw files from the source system (volumes only)",
    "bronze": "Raw extracts as Delta tables, all columns as strings, plus ingestion metadata",
    "silver": "Cleaned, typed, deduplicated tables with business column names",
    "gold": "Star schema and KPI tables for reporting",
}
for schema, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")

if use_external:
    spark.sql(f"""
        CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.landing.sap_extracts
        LOCATION '{landing_url}sap_extracts'
        COMMENT 'CSV extracts in SAP table layout (KNA1, VBAK, VBAP, LIPS)'
    """)
else:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.sap_extracts")

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {catalog}.landing.checkpoints
    COMMENT 'Auto Loader schema and checkpoint locations'
""")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
display(spark.sql(f"SHOW VOLUMES IN {catalog}.landing"))
