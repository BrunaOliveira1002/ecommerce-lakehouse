# Databricks notebook source
# MAGIC %md
# MAGIC # SCD2: histórico de endereços dos vendedores
# MAGIC Compara as "fotos" diárias da Bronze e grava em `gold.dim_sellers_history`
# MAGIC uma linha para cada versão do endereço de cada vendedor.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = "workspace"
TRACKED_COLUMNS = ["seller_zip_code_prefix", "seller_city", "seller_state"]

# Uma "impressão digital" das colunas acompanhadas. Se ela mudar, o endereço mudou.
row_hash = F.sha2(
    F.concat_ws("||", *[F.coalesce(F.trim(F.col(c)), F.lit("<null>")) for c in TRACKED_COLUMNS]),
    256,
)

snapshots = (
    spark.table(f"{CATALOG}.bronze.mysql_sellers")
    .select("seller_id", *TRACKED_COLUMNS, "_ingestion_date")
    .withColumn("row_hash", row_hash)
)

# COMMAND ----------

by_seller = Window.partitionBy("seller_id").orderBy("_ingestion_date")

# 1) Fica só a primeira foto de cada vendedor e as fotos em que o endereço mudou.
changes = (
    snapshots
    .withColumn("previous_hash", F.lag("row_hash").over(by_seller))
    .filter(F.col("previous_hash").isNull() | (F.col("row_hash") != F.col("previous_hash")))
)

# 2) Cada versão vale até o dia anterior à próxima versão.
sellers_history = (
    changes
    .withColumn("valid_from", F.col("_ingestion_date"))
    .withColumn("valid_to", F.date_sub(F.lead("_ingestion_date").over(by_seller), 1))
    .withColumn("is_current", F.col("valid_to").isNull())
    .select("seller_id", *TRACKED_COLUMNS, "valid_from", "valid_to", "is_current")
)

target = f"{CATALOG}.gold.dim_sellers_history"
sellers_history.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
print(f"{target}: {spark.table(target).count():,} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vendedores que mudaram de endereço

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT *
        FROM {target}
        WHERE seller_id IN (
            SELECT seller_id FROM {target} GROUP BY seller_id HAVING count(*) > 1
        )
        ORDER BY seller_id, valid_from
    """)
)
