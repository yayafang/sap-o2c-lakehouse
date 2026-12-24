# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup: catalog, schemas, volumes
# MAGIC Creates the Unity Catalog objects. Data physically lives in ADLS Gen2:
# MAGIC - `landing` container → raw SAP-style CSV files (external volume)
# MAGIC - `lakehouse` container → all bronze/silver/gold Delta tables (catalog managed location)

# COMMAND ----------

# MAGIC %md
# MAGIC # 00_setup_catalog
# MAGIC
# MAGIC One-time setup for the SAP order-to-cash lakehouse. Run this notebook **once, before all other notebooks**.
# MAGIC
# MAGIC **What it does**
# MAGIC 1. **Parameters:** prepares names and storage addresses (nothing is created yet)
# MAGIC 2. **External locations:** registers the `landing` and `lakehouse` containers in Unity Catalog
# MAGIC 3. **Catalog:** creates the `o2c` catalog, whose tables are stored in the `lakehouse` container
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **How the pieces fit together (analogy)**
# MAGIC
# MAGIC | Piece | What it is | Analogy |
# MAGIC |---|---|---|
# MAGIC | Notebook (this file) | Instructions we write | The recipe |
# MAGIC | Cluster / SQL warehouse | The computer that runs the instructions | The cook |
# MAGIC | ADLS storage (`landing`, `lakehouse`) | Where the actual data files are stored | The storeroom |
# MAGIC | Unity Catalog | Registry of what exists, where it is stored and who may access it | The inventory list and the doorman |
# MAGIC | `CREATE ...` / `GRANT ...` statements | Requests to add entries or rules | A letter to the doorman |
# MAGIC
# MAGIC - The recipe (notebook) is handed to a cook (cluster), and the cakes (table files) go into the storeroom (ADLS).
# MAGIC - The doorman (Unity Catalog) keeps the inventory list and checks **every** read and write, for every notebook, cluster and user.
# MAGIC - This notebook writes the letter **once**. The doorman keeps the rules permanently, even if the notebook is deleted.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Two permission layers**
# MAGIC - **Azure:** the Access Connector (managed identity) may reach the storage account → the master key
# MAGIC - **Unity Catalog:** which paths that key may be used for, and which users may use them → the doorman's rules
# MAGIC
# MAGIC **Prerequisites:** storage account and containers exist in Azure; the Access Connector has a storage role on the account; the storage credential `o2c_access_connector` exists in Unity Catalog.

# COMMAND ----------

# =============================================================================
# 1. PARAMETERS
# -----------------------------------------------------------------------------
# Widgets add input boxes at the top of the notebook. The values are only
# NAMES (no secrets). They can be changed in the UI or passed in as job
# parameters, so the same notebook can run against dev and prod.
#
# This cell only prepares Python variables. Nothing is created in Azure or
# Unity Catalog here.
# =============================================================================

# Name of the Unity Catalog catalog we will create later (not created yet)
dbutils.widgets.text("catalog", "o2c")

# Name of the Azure ADLS Gen2 storage account (already created in Azure)
dbutils.widgets.text("storage_account", "sto2clakehousehf")

# Name of the Unity Catalog storage credential that points to the
# Azure Access Connector (its managed identity has access to the storage)
dbutils.widgets.text("storage_credential", "o2c_access_connector")

# Read the current widget values into Python variables
catalog = dbutils.widgets.get("catalog")
storage_account = dbutils.widgets.get("storage_account")
storage_credential = dbutils.widgets.get("storage_credential")

# -----------------------------------------------------------------------------
# Build the addresses of the two containers that already exist in Azure.
# Format: abfss://<container>@<storage_account>.dfs.core.windows.net/
#   - abfss                 = secure protocol for ADLS Gen2
#   - dfs.core.windows.net  = Data Lake endpoint of the storage account
# We only write the addresses down here so we can register them in
# Unity Catalog in the next cell.
# -----------------------------------------------------------------------------

# landing   = raw source files (SAP-style extracts) arrive here
landing_url = f"abfss://landing@{storage_account}.dfs.core.windows.net/"

# lakehouse = storage for the managed tables of the o2c catalog
lakehouse_url = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/"

# Print the addresses to check for typos before anything is created
print(landing_url)
print(lakehouse_url)

# COMMAND ----------

# =============================================================================
# 2. EXTERNAL LOCATIONS
# -----------------------------------------------------------------------------
# Azure already allows the Access Connector to reach the storage account.
# Unity Catalog still blocks every read/write to a storage path unless that
# path is registered as an EXTERNAL LOCATION (storage path + credential) and
# the user has been granted permission on it.
#
# External locations live at metastore level (above catalogs), not inside
# a catalog. In the UI: Catalog -> External data -> External locations.
#
# They are saved permanently in Unity Catalog. After this runs once, any
# notebook on any cluster can use these paths (if the user has permission).
#
# How the code works:
#   - spark.sql(...) runs a SQL statement from Python. Each call sends ONE
#     instruction to Unity Catalog, which checks it and saves the result.
#   - f"""...""" is a multi-line Python f-string: {landing_url},
#     {lakehouse_url} and {storage_credential} are replaced with the values
#     from Cell 1 BEFORE the SQL is sent.
#   - 'single quotes' = a text value (the URL)
#     `backticks`     = the name of an object in Unity Catalog (the credential)
#
# Prerequisites:
#   - the storage credential `o2c_access_connector` exists in Unity Catalog
#   - the Access Connector has a storage role (e.g. Storage Blob Data
#     Contributor) on the storage account in Azure
#   - you have the CREATE EXTERNAL LOCATION privilege
#
# IF NOT EXISTS makes the cell safe to rerun. Note: it does NOT update an
# existing location if its URL or credential is different.
# =============================================================================

# Instruction 1 -> Unity Catalog
# Landing zone: lets us read raw source files from the landing container
spark.sql(f"""
    CREATE EXTERNAL LOCATION IF NOT EXISTS o2c_landing
    URL '{landing_url}'
    WITH (STORAGE CREDENTIAL `{storage_credential}`)
    COMMENT 'Landing zone for raw SAP-style extracts'
""")

# Instruction 2 -> Unity Catalog
# Lakehouse zone: required before we can create the o2c catalog with
# MANAGED LOCATION = lakehouse_url (Unity Catalog only accepts a managed
# location that is covered by an external location)
spark.sql(f"""
    CREATE EXTERNAL LOCATION IF NOT EXISTS o2c_lakehouse
    URL '{lakehouse_url}'
    WITH (STORAGE CREDENTIAL `{storage_credential}`)
    COMMENT 'Managed storage for the o2c catalog'
""")

# COMMAND ----------

# =============================================================================
# 3. CATALOG
# -----------------------------------------------------------------------------
# Creates the Unity Catalog catalog (name from the `catalog` widget, "o2c").
# A catalog is the top level for organizing data: catalog -> schema -> table.
#
# What a catalog is:
#   - An ENTRY in Unity Catalog (the inventory list), not a folder and not
#     the data itself. It stores names, addresses and rules.
#   - It gives the data readable names (o2c.bronze.orders instead of an
#     abfss:// path), organizes it into schemas and tables, and is the place
#     where permissions are attached.
#
# MANAGED LOCATION = where the files of all MANAGED tables in this catalog
# are stored (the shelf in the storeroom):
#   lakehouse_url            -> abfss://lakehouse@sto2clakehousehf.dfs.core.windows.net/
#   lakehouse_url + catalog  -> abfss://lakehouse@sto2clakehousehf.dfs.core.windows.net/o2c
#   = a subfolder "o2c" inside the lakehouse container.
#
# What appears where:
#   - Databricks: catalog `o2c` appears in the Catalog tab right after this
#     cell runs (as an entry, not as a folder).
#   - Azure: the subfolder lakehouse/o2c/ is only created when the first
#     managed table writes data. Unity Catalog then creates its own structure
#     (__unitystorage/catalogs/<ID>/tables/<ID>/) with ID names. Do not edit
#     or delete these files by hand.
#   - The real table files (Parquet + _delta_log) are only stored in Azure.
#
# Requires Cell 2: Unity Catalog only accepts a managed location that is
# covered by an external location (here: o2c_lakehouse covers the whole
# lakehouse container, so it also covers the o2c subfolder).
#
# Permissions (two layers, both inherited downwards):
#   - Azure: the Access Connector's storage role covers the whole account,
#     including the o2c subfolder. Users get no Azure permissions.
#   - Unity Catalog: access to the data is granted on the catalog / schema /
#     table names (e.g. GRANT USE CATALOG, GRANT SELECT). A grant on the
#     catalog flows down to its schemas and tables. Users read managed tables
#     by name, not by folder path.
#   - The creator of the catalog becomes its owner.
#
# How the code works:
#   - spark.sql(...) sends ONE instruction to Unity Catalog.
#   - The f-string fills in {catalog} and {lakehouse_url} from Cell 1 first.
#   - `backticks` around the catalog name keep it valid even if the name
#     contains special characters (e.g. a hyphen).
#
# IF NOT EXISTS makes the cell safe to rerun. Note: it does NOT change the
# managed location of a catalog that already exists.
# =============================================================================

# Instruction 3 -> Unity Catalog
spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS `{catalog}`
    MANAGED LOCATION '{lakehouse_url}{catalog}'
    COMMENT 'SAP-style order-to-cash lakehouse'
""")

# Print the managed location to compare with lakehouse_url from Cell 1
print("lakehouse_url    :", lakehouse_url)
print("managed location :", f"{lakehouse_url}{catalog}")

# Check the result: shows owner, comment and storage location of the catalog
display(spark.sql(f"DESCRIBE CATALOG EXTENDED `{catalog}`"))

# COMMAND ----------

# =============================================================================
# 4. SCHEMAS
# -----------------------------------------------------------------------------
# Creates the schemas inside the catalog: catalog -> SCHEMA -> table.
# A schema is a sub-section of the catalog's entry in Unity Catalog (the
# inventory list). It groups tables/volumes and is a place to attach rules.
#
# Catalogs (as shown in the Databricks Catalog tab)
# └── o2c
#       ├── landing            ← created by this cell
#       ├── bronze             ← created by this cell
#       ├── silver             ← created by this cell
#       ├── gold               ← created by this cell
#       ├── default            (auto-created)
#       └── information_schema (auto-created)
#
# -----------------------------------------------------------------------------
# IMPORTANT: A SCHEMA IS NOT A FOLDER
# -----------------------------------------------------------------------------
# 1. A schema is a named group (a heading in the inventory list) inside
#    Unity Catalog. It only LOOKS like a folder because the Catalog tab shows
#    it as a tree. Tables of different schemas are stored side by side.
#
# 2. The schema name does NOT appear anywhere in the Azure path. Unity Catalog
#    stores every managed table under an ID instead of a name:
#
#    lakehouse/o2c/__unitystorage/catalogs/<catalog ID>/tables/
#    ├── <ID of bronze.orders>/     (Parquet files + _delta_log)
#    └── <ID of silver.orders>/     (Parquet files + _delta_log)
#
#    Both tables sit next to each other under tables/. There is no folder
#    called "bronze" or "silver".
#
# 3. Only Unity Catalog knows which ID belongs to bronze.orders and which to
#    silver.orders. We do NOT manage these folders ourselves:
#      - we never look for tables in the Azure container
#      - we always access tables by NAME, e.g. SELECT * FROM o2c.bronze.orders
#      - Unity Catalog looks up the ID and finds the files for us
#      - never edit or delete files in __unitystorage/ by hand; use SQL
#        (e.g. DROP TABLE) and Unity Catalog cleans up the files
#
# -----------------------------------------------------------------------------
# Medallion architecture (data moves through quality stages):
#   landing = delivery dock     raw source files, stored as VOLUMES (files,
#                               not tables)
#   bronze  = unpacked boxes    raw data as Delta tables, all columns as
#                               strings so loading never fails on bad values
#   silver  = cleaned & sorted  typed, deduplicated, business column names
#                               (e.g. SAP VBELN -> sales_order_id)
#   gold    = ready to serve    star schema (fact + dimension tables) and
#                               KPI tables for reporting
#
# Storage: no MANAGED LOCATION is given, so every schema inherits the
# catalog's managed location (lakehouse/o2c/). Nothing is created in Azure
# until a table writes data.
#
# Permissions: the creator owns the schemas. Grants on the catalog flow down
# to these schemas; grants can also be given per schema (e.g. analysts may
# only read gold).
#
# How the code works:
#   - `schemas` is a Python dictionary: key = schema name, value = comment.
#     To add a schema later, just add one line here.
#   - The loop sends ONE spark.sql instruction per schema (4 in total).
#     e.g. the first round sends:
#     CREATE SCHEMA IF NOT EXISTS o2c.landing COMMENT 'Raw files from the source system (volumes only)'
#   - {catalog}.{schema} = schema inside the catalog, e.g. o2c.bronze
#   - Comments go inside 'single quotes', so they must not contain an
#     apostrophe.
#
# IF NOT EXISTS makes the cell safe to rerun.
# =============================================================================

schemas = {
    "landing": "Raw files from the source system (volumes only)",
    "bronze": "Raw extracts as Delta tables, all columns as strings",
    "silver": "Cleaned, typed, deduplicated tables with business names",
    "gold": "Star schema and KPI tables for reporting",
}

for schema, comment in schemas.items():
    # Instruction 4a-4d -> Unity Catalog, e.g. CREATE SCHEMA o2c.bronze
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}` COMMENT '{comment}'")
    print(f"schema {catalog}.{schema} ready")
    # CREATE SCHEMA IF NOT EXISTS o2c.landing COMMENT 'Raw files from the source system (volumes only)'

# Check the result: lists all schemas in the catalog
display(spark.sql(f"SHOW SCHEMAS IN `{catalog}`"))

# COMMAND ----------

# =============================================================================
# 5. VOLUMES
# -----------------------------------------------------------------------------
# A VOLUME is the Unity Catalog object for FILES (CSV, JSON, images...),
# while a TABLE is for rows and columns. It gives a group of files a name in
# the inventory list and a place to attach rules (READ VOLUME, WRITE VOLUME).
#
# Catalogs
# └── o2c
#       └── landing                (schema, Cell 4)
#             ├── sap_extracts     ← EXTERNAL volume
#             └── checkpoints      ← MANAGED volume
#
# Every volume gets a simple path for code, checked by Unity Catalog:
#   /Volumes/<catalog>/<schema>/<volume>/
#   e.g. /Volumes/o2c/landing/sap_extracts/
#
# -----------------------------------------------------------------------------
# EXTERNAL vs MANAGED
# -----------------------------------------------------------------------------
#                     sap_extracts (EXTERNAL)       checkpoints (MANAGED)
# Who picks folder    we do (LOCATION)              Unity Catalog
# Container           landing                       lakehouse (catalog's location)
# Folder in Azure     readable: sap_extracts/       ID: __unitystorage/.../volumes/<ID>/
# Who writes files    outside sources (SAP export,  only Databricks (Auto Loader)
#                     upload in Azure portal)
# Needs ext. location yes, o2c_landing (Cell 2)     no
# DROP VOLUME         removes entry only,           removes entry AND files
#                     files stay in Azure
#
# Note: checkpoints belongs to the landing SCHEMA, but its files are stored in
# the lakehouse CONTAINER (the landing schema inherits the catalog's managed
# location). Again: a schema is not a folder.
# =============================================================================

# -----------------------------------------------------------------------------
# 5a. EXTERNAL VOLUME: sap_extracts = the delivery dock
# -----------------------------------------------------------------------------
# Points to a folder WE choose in the landing container:
#   landing_url                -> abfss://landing@sto2clakehousehf.dfs.core.windows.net/
#   landing_url + sap_extracts -> abfss://landing@sto2clakehousehf.dfs.core.windows.net/sap_extracts
# Allowed because the path is covered by the external location o2c_landing.
#
# Files keep readable names because they are dropped here from OUTSIDE
# Databricks. SAP tables in this extract (order-to-cash flow):
#   KNA1 = customer master, VBAK = sales order header,
#   VBAP = sales order items, LIPS = delivery items
# -----------------------------------------------------------------------------

# Instruction 5a -> Unity Catalog
spark.sql(f"""
    CREATE EXTERNAL VOLUME IF NOT EXISTS `{catalog}`.landing.sap_extracts
    LOCATION '{landing_url}sap_extracts'
    COMMENT 'CSV extracts in SAP table layout (KNA1, VBAK, VBAP, LIPS)'
""")

# -----------------------------------------------------------------------------
# 5b. MANAGED VOLUME: checkpoints = the delivery logbook
# -----------------------------------------------------------------------------
# No EXTERNAL, no LOCATION -> Unity Catalog stores the files under an ID in
# the catalog's managed location (lakehouse/o2c/__unitystorage/...).
#
# Used later by Auto Loader (loads new CSV files into bronze tables):
#   - checkpoint      = which files were already loaded (each file once only)
#   - schema location = the column structure detected from the CSVs
# Only Databricks writes here, so we never need to find it in Azure.
# -----------------------------------------------------------------------------

# Instruction 5b -> Unity Catalog
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS `{catalog}`.landing.checkpoints
    COMMENT 'Auto Loader schema and checkpoint locations'
""")

# Check the result: lists both volumes with their type (EXTERNAL / MANAGED)
display(spark.sql(f"SHOW VOLUMES IN `{catalog}`.landing"))
print(f"/Volumes/{catalog}/landing/sap_extracts/")
print(f"/Volumes/{catalog}/landing/checkpoints/")

# COMMAND ----------

# -----------------------------------------------------------------------------
# STRUCTURE BEFORE THIS CELL (after Cells 1-4)
# -----------------------------------------------------------------------------
# Databricks (Catalog tab = the inventory list)
#
# Unity Catalog
# │
# ├── Storage credentials
# │     └── o2c_access_connector       (created before, points to the Azure Access Connector)
# │
# ├── External locations               (Cell 2)
# │     ├── o2c_landing   → landing container
# │     └── o2c_lakehouse → lakehouse container
# │
# └── Catalogs
#       └── o2c                        (Cell 3, shelf = lakehouse/o2c)
#             ├── landing              (Cell 4, empty)
#             ├── bronze               (Cell 4, empty)
#             ├── silver               (Cell 4, empty)
#             ├── gold                 (Cell 4, empty)
#             ├── default              (auto-created)
#             └── information_schema   (auto-created)
#
# Azure (storage = the storeroom)
#
# sto2clakehousehf (storage account)
# ├── landing     (container, empty)
# └── lakehouse   (container, empty)
#
# Azure is still EMPTY. Cells 2-4 only wrote entries into the inventory list;
# not even the o2c folder exists yet.
# So far: the key (credential), permission for two doors (external
# locations), one section (catalog o2c), four empty headings (schemas).
#
# -----------------------------------------------------------------------------
# STRUCTURE AFTER THIS CELL
# -----------------------------------------------------------------------------
# Databricks (Catalog tab = the inventory list)
#
# Unity Catalog
# │
# ├── Storage credentials
# │     └── o2c_access_connector
# │
# ├── External locations
# │     ├── o2c_landing   → landing container
# │     └── o2c_lakehouse → lakehouse container
# │
# └── Catalogs
#       └── o2c                        (shelf = lakehouse/o2c)
#             ├── landing
#             │     ├── sap_extracts   ← NEW: EXTERNAL volume → landing/sap_extracts
#             │     └── checkpoints    ← NEW: MANAGED volume  → Unity Catalog picks the place
#             ├── bronze               (empty)
#             ├── silver               (empty)
#             ├── gold                 (empty)
#             ├── default
#             └── information_schema
#
# Azure (storage = the storeroom)
#
# sto2clakehousehf
# ├── landing
# │     └── sap_extracts/            ← NEW: we chose this name; SAP CSV files go here
# │                                         (may only be visible after the first upload)
# └── lakehouse
#       └── o2c/__unitystorage/.../volumes/<ID>/   ← NEW: checkpoints, only appears
#                                                      when Auto Loader first writes to it
#
# Both volumes belong to the landing SCHEMA in Databricks, but in Azure they
# end up in DIFFERENT CONTAINERS:
#   - sap_extracts → landing container, readable name (we chose it with LOCATION)
#   - checkpoints  → lakehouse container, ID name (Unity Catalog chose it)
# -----------------------------------------------------------------------------

# COMMAND ----------

# =============================================================================
# 6. CHECK THE RESULT
# -----------------------------------------------------------------------------
# Read-only: nothing is created or changed. We ask Unity Catalog (the
# doorman) to read out parts of the inventory list to confirm Cells 4 and 5.
#
# How the code works:
#   - SHOW ... asks Unity Catalog for a list of objects
#   - spark.sql(...) sends the question and returns the answer as a table
#     (DataFrame)
#   - display(...) shows that table in the notebook (print() would not show
#     the rows)
#
# Unity Catalog only lists objects the current user is allowed to see.
# =============================================================================

# Expected: bronze, default, gold, information_schema, landing, silver
display(spark.sql(f"SHOW SCHEMAS IN `{catalog}`"))

# Expected: checkpoints, sap_extracts (names only, no type)
display(spark.sql(f"SHOW VOLUMES IN `{catalog}`.landing"))

# DESCRIBE VOLUME shows the type and the storage location of each volume:
#   sap_extracts -> volume_type EXTERNAL, readable path landing/sap_extracts
#   checkpoints  -> volume_type MANAGED,  ID path lakehouse/o2c/__unitystorage/...
display(spark.sql(f"DESCRIBE VOLUME `{catalog}`.landing.sap_extracts"))
display(spark.sql(f"DESCRIBE VOLUME `{catalog}`.landing.checkpoints"))