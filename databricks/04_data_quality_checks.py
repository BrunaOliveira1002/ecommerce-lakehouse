# Databricks notebook source
# MAGIC %md
# MAGIC # Qualidade de dados
# MAGIC Confere regras de qualidade nas camadas Silver e Gold, grava o resultado em `quality.check_results`
# MAGIC e interrompe o pipeline se alguma regra de gravidade **error** falhar.

# COMMAND ----------

from datetime import datetime, timezone

from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

CATALOG = "workspace"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.quality")

B = f"{CATALOG}.bronze"
S = f"{CATALOG}.silver"
G = f"{CATALOG}.gold"

# Cada regra é uma consulta que conta quantas linhas QUEBRAM a regra. Zero = regra cumprida.
CHECKS = [
    # Erros: deixariam as análises erradas. Param o pipeline.
    ("orders_unique_order_id", "error", f"SELECT count(*) - count(DISTINCT order_id) FROM {S}.orders"),
    ("customers_unique_customer_id", "error", f"SELECT count(*) - count(DISTINCT customer_id) FROM {S}.customers"),
    ("products_unique_product_id", "error", f"SELECT count(*) - count(DISTINCT product_id) FROM {S}.products"),
    ("items_have_existing_order", "error", f"SELECT count(*) FROM {S}.order_items i LEFT ANTI JOIN {S}.orders o ON i.order_id = o.order_id"),
    ("items_have_existing_product", "error", f"SELECT count(*) FROM {S}.order_items i LEFT ANTI JOIN {S}.products p ON i.product_id = p.product_id"),
    ("items_have_existing_seller", "error", f"SELECT count(*) FROM {S}.order_items i LEFT ANTI JOIN {S}.sellers s ON i.seller_id = s.seller_id"),
    ("sales_price_positive", "error", f"SELECT count_if(price <= 0) FROM {G}.fact_sales"),
    ("reviews_score_between_1_and_5", "error", f"SELECT count_if(review_score NOT BETWEEN 1 AND 5) FROM {S}.order_reviews"),
    # Avisos: inconsistências conhecidas da origem. São registradas, mas não param o pipeline.
    ("delivered_orders_have_delivery_date", "warning", f"SELECT count_if(order_status = 'delivered' AND order_delivered_customer_date IS NULL) FROM {S}.orders"),
    ("shipped_orders_have_items", "warning", f"SELECT count(*) FROM {S}.orders o LEFT ANTI JOIN {S}.order_items i ON o.order_id = i.order_id WHERE o.order_status = 'shipped'"),
    ("carrier_date_after_purchase", "warning", f"SELECT count_if(order_delivered_carrier_date < order_purchase_timestamp) FROM {S}.orders"),
    ("payments_value_positive", "warning", f"SELECT count_if(payment_value <= 0) FROM {S}.order_payments"),
    ("products_have_category", "warning", f"SELECT count_if(product_category_name = 'unknown') FROM {S}.products"),
    ("customers_have_coordinates", "warning", f"SELECT count_if(customer_lat IS NULL) FROM {G}.dim_customers"),
    ("bronze_ingested_in_last_2_days", "warning", f"SELECT CAST(datediff(current_date(), max(_ingestion_date)) > 2 AS INT) FROM {B}.postgres_orders"),
]

# COMMAND ----------

run_at = datetime.now(timezone.utc)
results = []
for check_name, severity, query in CHECKS:
    failed_rows = int(spark.sql(query).first()[0] or 0)
    if failed_rows == 0:
        status = "passed"
    elif severity == "error":
        status = "failed"
    else:
        status = "warning"
    results.append((run_at, check_name, severity, failed_rows, status))

schema = StructType([
    StructField("run_at", TimestampType()),
    StructField("check_name", StringType()),
    StructField("severity", StringType()),
    StructField("failed_rows", IntegerType()),
    StructField("status", StringType()),
])
results_df = spark.createDataFrame(results, schema)
results_df.write.format("delta").mode("append").saveAsTable(f"{CATALOG}.quality.check_results")
display(results_df.orderBy("status", "check_name"))

# COMMAND ----------

failed_checks = [name for _, name, _, _, status in results if status == "failed"]
if failed_checks:
    raise Exception(f"Regras de qualidade com ERRO: {', '.join(failed_checks)}")
print("Nenhum erro de qualidade. Os avisos foram registrados em quality.check_results.")
