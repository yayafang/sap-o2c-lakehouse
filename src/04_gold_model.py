# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Gold: star schema and KPIs
# MAGIC
# MAGIC - `dim_customer`, `dim_date`
# MAGIC - `fact_sales_item`: grain = one sales order item, joined with its delivery
# MAGIC - `kpi_monthly_sales`: revenue, order count and on-time delivery rate per month and country
# MAGIC
# MAGIC Gold is rebuilt in full on every run (`CREATE OR REPLACE`). At this size that is simpler and
# MAGIC always consistent. Delta keeps the old versions, so time travel still works. For large volumes
# MAGIC this would move to incremental MERGE or materialized views.

# COMMAND ----------

dbutils.widgets.text("catalog", "o2c")
c = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {c}.gold.dim_customer
COMMENT 'Customer dimension'
AS SELECT customer_id, customer_name, country, industry
FROM {c}.silver.customers
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {c}.gold.dim_date
COMMENT 'Calendar dimension covering all order and delivery dates'
AS
SELECT d                       AS date,
       year(d)                 AS year,
       quarter(d)              AS quarter,
       month(d)                AS month,
       date_format(d, 'yyyy-MM') AS year_month,
       dayofweek(d)            AS day_of_week
FROM (
  SELECT explode(sequence(min(order_date), date_add(max(order_date), 180), INTERVAL 1 DAY)) AS d
  FROM {c}.silver.sales_orders
)
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {c}.gold.fact_sales_item
COMMENT 'Sales order items with delivery performance, grain = sales order item'
AS
SELECT i.sales_order_id,
       i.item_no,
       o.order_date,
       o.customer_id,
       i.material_id,
       i.order_qty,
       i.net_value,
       i.currency,
       o.overall_status,
       d.planned_delivery_date,
       d.actual_goods_issue_date,
       datediff(d.actual_goods_issue_date, d.planned_delivery_date) AS days_late,
       CASE WHEN d.actual_goods_issue_date IS NULL THEN NULL
            WHEN d.actual_goods_issue_date <= d.planned_delivery_date THEN true
            ELSE false END AS on_time
FROM {c}.silver.sales_order_items i
JOIN {c}.silver.sales_orders o
  ON o.sales_order_id = i.sales_order_id
LEFT JOIN {c}.silver.deliveries d
  ON d.sales_order_id = i.sales_order_id AND d.sales_order_item_no = i.item_no
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {c}.gold.kpi_monthly_sales
COMMENT 'Monthly revenue, orders and on-time delivery rate by country'
AS
SELECT dt.year_month,
       cu.country,
       count(DISTINCT f.sales_order_id)  AS orders,
       sum(f.net_value)                  AS net_revenue,
       round(avg(CASE WHEN f.on_time THEN 1.0
                      WHEN NOT f.on_time THEN 0.0 END), 4) AS on_time_rate
FROM {c}.gold.fact_sales_item f
JOIN {c}.gold.dim_customer cu ON cu.customer_id = f.customer_id
JOIN {c}.gold.dim_date dt     ON dt.date = f.order_date
GROUP BY ALL
""")

display(spark.sql(f"SELECT * FROM {c}.gold.kpi_monthly_sales ORDER BY year_month, net_revenue DESC"))
