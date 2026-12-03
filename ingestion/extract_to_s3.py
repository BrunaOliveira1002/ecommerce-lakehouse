"""Extrai as tabelas dos bancos de origem e salva no S3 (camada raw) em Parquet."""

import io
import os
from datetime import date
from pathlib import Path

import boto3
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

PROJECT_ROOT = Path(__file__).resolve().parents[1]

POSTGRES_TABLES = ["customers", "orders", "order_items", "order_payments", "geolocation"]
MYSQL_TABLES = ["products", "sellers", "product_category_name_translation"]
MONGO_COLLECTIONS = ["order_reviews"]


def get_postgres_engine():
    return create_engine(URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        database=os.environ["POSTGRES_DB"],
    ))


def get_mysql_engine():
    return create_engine(URL.create(
        drivername="mysql+pymysql",
        username=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        host=os.environ["MYSQL_HOST"],
        port=int(os.environ["MYSQL_PORT"]),
        database=os.environ["MYSQL_DATABASE"],
    ))


def get_mongo_database():
    client = MongoClient(
        host=os.environ["MONGO_HOST"],
        port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_USER"],
        password=os.environ["MONGO_PASSWORD"],
    )
    return client[os.environ["MONGO_DATABASE"]]


def upload_parquet(df, source, table, ingestion_date):
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)

    bucket = os.environ["S3_BUCKET_NAME"]
    key = f"raw/{source}/{table}/ingestion_date={ingestion_date}/{table}.parquet"

    s3 = boto3.client("s3", region_name=os.environ["AWS_REGION"])
    s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
    print(f"{source}.{table}: {len(df):,} linhas -> s3://{bucket}/{key}")


def main():
    load_dotenv(PROJECT_ROOT / ".env")
    ingestion_date = date.today().isoformat()

    postgres_engine = get_postgres_engine()
    for table in POSTGRES_TABLES:
        df = pd.read_sql(f"SELECT * FROM {table}", postgres_engine, coerce_float=False)
        upload_parquet(df, "postgres", table, ingestion_date)

    mysql_engine = get_mysql_engine()
    for table in MYSQL_TABLES:
        df = pd.read_sql(f"SELECT * FROM {table}", mysql_engine)
        upload_parquet(df, "mysql", table, ingestion_date)

    mongo_db = get_mongo_database()
    for collection in MONGO_COLLECTIONS:
        documents = mongo_db[collection].find({}, {"_id": 0})
        df = pd.DataFrame(list(documents))
        upload_parquet(df, "mongo", collection, ingestion_date)


if __name__ == "__main__":
    main()
