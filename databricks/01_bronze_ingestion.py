# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: ingestão dos dados crus do S3
# MAGIC Copia os arquivos Parquet do S3 para um Volume e grava tabelas Delta no schema `bronze`.

# COMMAND ----------

import os

import boto3
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

CATALOG = "workspace"
BUCKET = "ecommerce-lakehouse-raw-73914"
REGION = "us-east-2"
VOLUME_PATH = f"/Volumes/{CATALOG}/bronze/landing"

dbutils.widgets.text("ingestion_date", "", "Data de ingestão (vazio = mais recente)")

# COMMAND ----------

for schema in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.landing")

# COMMAND ----------

s3 = boto3.client(
    "s3",
    region_name=REGION,
    aws_access_key_id=dbutils.secrets.get("aws", "access-key-id"),
    aws_secret_access_key=dbutils.secrets.get("aws", "secret-access-key"),
)

all_keys = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="raw/"):
    all_keys += [obj["Key"] for obj in page.get("Contents", [])]

available_dates = sorted({key.split("ingestion_date=")[1].split("/")[0] for key in all_keys})
ingestion_date = dbutils.widgets.get("ingestion_date") or available_dates[-1]
keys = [key for key in all_keys if f"ingestion_date={ingestion_date}/" in key]

for key in keys:
    local_path = f"{VOLUME_PATH}/{key}"
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    with open(local_path, "wb") as file:
        file.write(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
print(f"Data de ingestão: {ingestion_date} | {len(keys)} arquivos copiados para o Volume")

# COMMAND ----------

def load_to_bronze(source_system, table, path):
    df = (
        spark.read.parquet(path)
        .withColumn("_ingestion_date", F.lit(ingestion_date).cast("date"))
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    # Dinheiro sempre com o mesmo tipo do banco de origem: NUMERIC(10,2).
    for field in df.schema.fields:
        if isinstance(field.dataType, DecimalType):
            df = df.withColumn(field.name, F.col(field.name).cast(DecimalType(10, 2)))

    target = f"{CATALOG}.bronze.{source_system}_{table}"
    if spark.catalog.tableExists(target):
        spark.sql(f"DELETE FROM {target} WHERE _ingestion_date = '{ingestion_date}'")
    df.write.format("delta").mode("append").saveAsTable(target)
    print(f"{target}: {df.count():,} linhas")


for key in keys:
    _, source_system, table, _, _ = key.split("/")
    load_to_bronze(source_system, table, f"{VOLUME_PATH}/{key}")

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG}.bronze"))
