# SAP-style Order-to-Cash Lakehouse on Azure Databricks

A medallion lakehouse on **Azure Databricks** and **ADLS Gen2** that ingests SAP-style sales extracts
(KNA1, VBAK, VBAP, LIPS), turns them into a clean star schema and reports revenue and on-time delivery.
The whole thing is deployed as code with **Databricks Asset Bundles**, **Terraform** and **GitHub Actions**.

```mermaid
flowchart LR
    SRC["&nbsp;&nbsp;&nbsp;Source simulator&nbsp;&nbsp;&nbsp;<br/>&nbsp;&nbsp;&nbsp;TPC-H → SAP layout&nbsp;&nbsp;&nbsp;"] -->|CSV| LND
    subgraph ADLS["ADLS Gen2 (managed identity)"]
        LND["&nbsp;&nbsp;&nbsp;landing&nbsp;&nbsp;&nbsp;<br/>&nbsp;&nbsp;&nbsp;external volume&nbsp;&nbsp;&nbsp;"]
        subgraph LH["Unity Catalog managed location"]
            BR["&nbsp;&nbsp;&nbsp;bronze&nbsp;&nbsp;&nbsp;<br/>&nbsp;&nbsp;&nbsp;raw strings&nbsp;&nbsp;&nbsp;"]
            SV["&nbsp;&nbsp;&nbsp;silver&nbsp;&nbsp;&nbsp;<br/>&nbsp;&nbsp;&nbsp;typed, MERGE&nbsp;&nbsp;&nbsp;"]
            GD["&nbsp;&nbsp;&nbsp;gold&nbsp;&nbsp;&nbsp;<br/>&nbsp;&nbsp;&nbsp;star schema&nbsp;&nbsp;&nbsp;"]
        end
    end
    LND -->|Auto Loader| BR --> SV --> GD --> BI["&nbsp;&nbsp;&nbsp;Dashboard&nbsp;&nbsp;&nbsp;<br/>&nbsp;&nbsp;&nbsp;AI/BI, Power BI&nbsp;&nbsp;&nbsp;"]
```

## What it shows

| Area | Implementation |
|---|---|
| Ingestion | Auto Loader (`cloudFiles`) with checkpoints, `availableNow` trigger, `_ingested_at` and `_source_file` lineage |
| Transformation | PySpark and Spark SQL, SAP field names → business names, `YYYYMMDD` → `DATE`, leading-zero keys |
| Incremental loads | `MERGE INTO` upserts (SCD type 1), idempotent reruns, late corrections handled via change date |
| Data model | `dim_customer`, `dim_date`, `fact_sales_item` (grain = order item), `kpi_monthly_sales` |
| Data quality | Check task that fails the job on null keys, orphans, duplicate grain or row-count drift |
| Governance and storage | Unity Catalog (catalog → schemas → tables and volumes), managed location on ADLS Gen2, storage credential via Access Connector |
| Orchestration | Lakeflow Job with four dependent tasks, shared single-node job cluster, retries, daily schedule (Europe/Berlin) |
| DevOps | Asset Bundle (`databricks.yml`), GitHub Actions deploy, Terraform for storage and identity |

## SAP mapping (simplified)

| SAP table | Field | Silver column |
|---|---|---|
| KNA1 customer master | KUNNR, NAME1, LAND1, BRSCH | customer_id, customer_name, country, industry |
| VBAK sales order header | VBELN, ERDAT, AUART, KUNNR, NETWR, WAERK, GBSTK, AEDAT | sales_order_id, order_date, order_type, customer_id, net_value, currency, overall_status, changed_on |
| VBAP sales order item | VBELN, POSNR, MATNR, KWMENG, NETWR | sales_order_id, item_no, material_id, order_qty, net_value |
| LIPS delivery item | VBELN, POSNR, VGBEL, VGPOS, LFDAT, WADAT_IST, LFIMG | delivery_id, item_no, sales_order_id, sales_order_item_no, planned_delivery_date, actual_goods_issue_date, delivered_qty |

The data comes from the TPC-H sample dataset that ships with Databricks, reshaped into SAP layout.
LFDAT and WADAT_IST live on the delivery header (LIKP) in a real system and are carried on the item here for simplicity.

## Repository layout

```
databricks.yml                 Asset Bundle definition (variables, dev target)
resources/jobs.yml             o2c_pipeline (scheduled) and sap_extract_simulator (manual)
src/00_setup_catalog.py        external locations, catalog, schemas, volumes
src/01_generate_sap_extract.py source simulator, one month per run, optional corrections
src/02_bronze_autoloader.py    Auto Loader ingestion into bronze
src/03_silver_merge.py         cleaning and MERGE into silver
src/04_gold_model.py           star schema and KPI tables
src/05_quality_checks.py       data quality gate
src/06_explore_delta.py        DESCRIBE DETAIL, history, time travel (interactive)
infra/terraform/               ADLS Gen2, containers, Access Connector, role assignment
.github/workflows/deploy.yml   validate and deploy the bundle (manual trigger)
```

## Setup

### 1. Azure

1. Workspace: Azure Databricks, Premium or Trial tier, same region as the storage account.
2. Storage and identity, with Terraform:
   ```bash
   cd infra/terraform
   terraform init
   terraform apply -var="subscription_id=<id>" -var="storage_account_name=<unique name>"
   ```
   Or in the portal: a StorageV2 account with hierarchical namespace, containers `landing` and `lakehouse`,
   an *Access Connector for Azure Databricks*, and the role *Storage Blob Data Contributor* for the connector on the storage account.
3. In the workspace, go to **Catalog → External data → Credentials → Create credential**, choose
   *Azure Managed Identity* and paste the Access Connector resource ID (Terraform output `access_connector_id`).
   Name it `o2c_access_connector`.

### 2. Workspace

1. **Settings → Linked accounts**, connect GitHub, then **Workspace → Create → Git folder** with this repo.
2. Create an all-purpose cluster for development: single node, `Standard_DS3_v2`, latest LTS runtime,
   dedicated (single user) access mode, auto-termination 30 minutes.

### 3. First run (interactive)

| Step | Notebook | Widgets |
|---|---|---|
| 1 | `00_setup_catalog` | `storage_account` = your account name |
| 2 | `01_generate_sap_extract` | `extract_month` = `1995-01` |
| 3 | `02_bronze_autoloader` | |
| 4 | `03_silver_merge` | |
| 5 | `04_gold_model` | |
| 6 | `05_quality_checks` | |

Then simulate the next day: run `01_generate_sap_extract` with `extract_month` = `1995-02` and
`include_changes` = `true`, run 02 to 05 again and open `06_explore_delta` to see the corrected
orders in the MERGE history and in time travel.

### 4. Deploy the jobs as code

```bash
databricks auth login --host https://adb-<id>.azuredatabricks.net
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run sap_extract_simulator --params extract_month=1995-03
databricks bundle run o2c_pipeline
```

For GitHub Actions, add the repository secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.

## Design decisions

- **Bronze keeps everything as strings.** The source is never reinterpreted on the way in, so a type
  problem can always be replayed from bronze instead of re-extracting from SAP.
- **MERGE with a change-date guard.** An older record can never overwrite a newer one, and running the same
  load twice is a no-op.
- **One single-node job cluster shared by all tasks.** It starts once per run, costs job-compute rates
  instead of all-purpose rates and terminates when the run ends.
- **Gold is rebuilt each run.** At this volume a full rebuild is simpler and always consistent; incremental MERGE or
  materialized views would be the next step at scale.
- **No keys or secrets in code.** Storage access goes through the Access Connector's managed identity, registered once as a Unity Catalog storage credential.

## Production next steps

- dev / test / prod targets in the bundle, deployed by a service principal with workload identity federation
- VNet injection, secure cluster connectivity and private endpoints for storage
- Key Vault-backed secret scope for source-system credentials
- Cluster policies, tags and budgets, cost monitoring with `system.billing.usage`
- SCD type 2 for customer master, dbt or Lakeflow Declarative Pipelines with expectations for the transformation layer
- Real SAP extraction (delta/CDC via a connector) instead of the simulator
