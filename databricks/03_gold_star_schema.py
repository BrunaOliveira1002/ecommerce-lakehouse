# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: modelo estrela para análise
# MAGIC Lê as tabelas da Silver e grava um modelo estrela no schema `gold`:
# MAGIC uma tabela fato (`fact_sales`) e quatro dimensões (clientes, produtos, vendedores e datas).

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"


def read_silver(table):
    return spark.table(f"{CATALOG}.silver.{table}")


def write_gold(df, table):
    target = f"{CATALOG}.gold.{table}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"{target}: {spark.table(target).count():,} linhas")


geolocation = read_silver("geolocation")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensões: clientes, vendedores e produtos

# COMMAND ----------

dim_customers = (
    read_silver("customers")
    .join(geolocation, F.col("customer_zip_code_prefix") == F.col("geolocation_zip_code_prefix"), "left")
    .select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        F.col("geolocation_lat").alias("customer_lat"),
        F.col("geolocation_lng").alias("customer_lng"),
    )
)
write_gold(dim_customers, "dim_customers")

dim_sellers = (
    read_silver("sellers")
    .join(geolocation, F.col("seller_zip_code_prefix") == F.col("geolocation_zip_code_prefix"), "left")
    .select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
        F.col("geolocation_lat").alias("seller_lat"),
        F.col("geolocation_lng").alias("seller_lng"),
    )
)
write_gold(dim_sellers, "dim_sellers")

dim_products = read_silver("products").select(
    "product_id",
    "product_category_name",
    "product_category_name_english",
    "product_photos_qty",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm",
)
write_gold(dim_products, "dim_products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensão de datas: um dia por linha, do primeiro pedido até a última entrega prevista

# COMMAND ----------

orders = read_silver("orders")
bounds = orders.agg(
    F.min(F.to_date("order_purchase_timestamp")).alias("start_date"),
    F.max(F.to_date("order_estimated_delivery_date")).alias("end_date"),
).first()

dim_date = (
    spark.sql(
        f"SELECT explode(sequence(DATE'{bounds.start_date}', DATE'{bounds.end_date}', INTERVAL 1 DAY)) AS date"
    )
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("month", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day_of_week", F.date_format("date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
)
write_gold(dim_date, "dim_date")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fato: uma linha por item vendido

# COMMAND ----------

# Um pedido pode ter mais de uma avaliação: usamos a média das notas do pedido.
review_by_order = (
    read_silver("order_reviews")
    .groupBy("order_id")
    .agg(F.avg("review_score").alias("review_score"))
)

fact_sales = (
    read_silver("order_items")
    .join(orders, on="order_id", how="inner")
    .join(review_by_order, on="order_id", how="left")
    .select(
        "order_id",
        "order_item_id",
        "customer_id",
        "product_id",
        "seller_id",
        F.to_date("order_purchase_timestamp").alias("purchase_date"),
        "order_purchase_timestamp",
        "order_status",
        "price",
        "freight_value",
        (F.col("price") + F.col("freight_value")).alias("total_value"),
        F.datediff("order_delivered_customer_date", "order_purchase_timestamp").alias("delivery_days"),
        (
            F.to_date("order_delivered_customer_date") <= F.to_date("order_estimated_delivery_date")
        ).alias("is_delivered_on_time"),
        "review_score",
    )
)
write_gold(fact_sales, "fact_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Primeira pergunta de negócio: quais categorias faturam mais?

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            p.product_category_name_english AS category,
            COUNT(*)                        AS items_sold,
            ROUND(SUM(f.price), 2)          AS revenue
        FROM {CATALOG}.gold.fact_sales f
        JOIN {CATALOG}.gold.dim_products p ON f.product_id = p.product_id
        WHERE f.order_status <> 'canceled'
        GROUP BY p.product_category_name_english
        ORDER BY revenue DESC
        LIMIT 10
    """)
)
