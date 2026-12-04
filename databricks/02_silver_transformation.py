# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: dados limpos e confiáveis
# MAGIC Lê a data mais recente da Bronze, corrige os problemas encontrados no Módulo 3 e grava tabelas Delta no schema `silver`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"


def read_bronze(table):
    """Lê a data de ingestão mais recente de uma tabela Bronze, sem as colunas de controle."""
    df = spark.table(f"{CATALOG}.bronze.{table}")
    latest_date = df.agg(F.max("_ingestion_date")).first()[0]
    return (
        df.filter(F.col("_ingestion_date") == latest_date)
        .drop("_ingestion_date", "_source_system", "_ingested_at")
    )


def trim_strings(df):
    """Remove espaços sobrando no começo e no fim de todas as colunas de texto."""
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.col(name)))
    return df


def write_silver(df, table):
    target = f"{CATALOG}.silver.{table}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"{target}: {spark.table(target).count():,} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabelas que só precisam de limpeza básica

# COMMAND ----------

PRIMARY_KEYS = {
    "postgres_customers": ("customers", ["customer_id"]),
    "postgres_orders": ("orders", ["order_id"]),
    "postgres_order_items": ("order_items", ["order_id", "order_item_id"]),
    "postgres_order_payments": ("order_payments", ["order_id", "payment_sequential"]),
    "mysql_sellers": ("sellers", ["seller_id"]),
}

for bronze_table, (silver_table, keys) in PRIMARY_KEYS.items():
    df = trim_strings(read_bronze(bronze_table)).dropDuplicates(keys)
    write_silver(df, silver_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Produtos: corrigir nomes de colunas e trazer a categoria em inglês

# COMMAND ----------

missing_translations = spark.createDataFrame(
    [
        ("pc_gamer", "pc_gamer"),
        ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_and_food_preparers"),
    ],
    ["product_category_name", "product_category_name_english"],
)

translations = (
    trim_strings(read_bronze("mysql_product_category_name_translation"))
    .unionByName(missing_translations)
    .dropDuplicates(["product_category_name"])
)

products = (
    trim_strings(read_bronze("mysql_products"))
    .withColumnRenamed("product_name_lenght", "product_name_length")
    .withColumnRenamed("product_description_lenght", "product_description_length")
    .dropDuplicates(["product_id"])
    .join(translations, on="product_category_name", how="left")
    .fillna({"product_category_name": "unknown", "product_category_name_english": "unknown"})
)
write_silver(products, "products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Geolocalização: uma linha por CEP, só com coordenadas dentro do Brasil

# COMMAND ----------

geolocation = (
    trim_strings(read_bronze("postgres_geolocation"))
    .filter(F.col("geolocation_lat").between(-34, 6) & F.col("geolocation_lng").between(-74, -34))
    .groupBy("geolocation_zip_code_prefix")
    .agg(
        F.avg("geolocation_lat").alias("geolocation_lat"),
        F.avg("geolocation_lng").alias("geolocation_lng"),
        F.mode("geolocation_city").alias("geolocation_city"),
        F.mode("geolocation_state").alias("geolocation_state"),
    )
)
write_silver(geolocation, "geolocation")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Avaliações: converter as datas de texto para data e hora

# COMMAND ----------

order_reviews = (
    trim_strings(read_bronze("mongo_order_reviews"))
    .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
    .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
    .dropDuplicates(["review_id", "order_id"])
)
write_silver(order_reviews, "order_reviews")
