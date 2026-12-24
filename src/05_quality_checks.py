# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Data quality checks
# MAGIC
# MAGIC Runs as the last task of the job. Every check counts violating rows. If any count is above
# MAGIC zero the notebook raises an exception, the task fails and the job sends its failure notification.

# COMMAND ----------

dbutils.widgets.text("catalog", "o2c")
c = dbutils.widgets.get("catalog")

checks = {
    "silver.sales_orders: order_date not parseable":
        f"SELECT count(*) FROM {c}.silver.sales_orders WHERE order_date IS NULL",
    "silver.sales_orders: net_value missing or negative":
        f"SELECT count(*) FROM {c}.silver.sales_orders WHERE net_value IS NULL OR net_value < 0",
    "silver.sales_orders: unknown customer":
        f"""SELECT count(*) FROM {c}.silver.sales_orders o
            LEFT ANTI JOIN {c}.silver.customers cu ON cu.customer_id = o.customer_id""",
    "silver.sales_order_items: item without order header":
        f"""SELECT count(*) FROM {c}.silver.sales_order_items i
            LEFT ANTI JOIN {c}.silver.sales_orders o ON o.sales_order_id = i.sales_order_id""",
    "gold.fact_sales_item: duplicate grain":
        f"""SELECT count(*) FROM (
              SELECT sales_order_id, item_no FROM {c}.gold.fact_sales_item
              GROUP BY sales_order_id, item_no HAVING count(*) > 1)""",
    "gold.fact_sales_item: row count differs from silver items":
        f"""SELECT abs((SELECT count(*) FROM {c}.gold.fact_sales_item)
                     - (SELECT count(*) FROM {c}.silver.sales_order_items))""",
}

# COMMAND ----------

failed = []
for name, query in checks.items():
    violations = spark.sql(query).first()[0]
    print(f"{'OK  ' if violations == 0 else 'FAIL'} {name}: {violations}")
    if violations:
        failed.append(name)

if failed:
    raise Exception(f"{len(failed)} data quality check(s) failed: {failed}")
