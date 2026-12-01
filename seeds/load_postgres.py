"""Carrega os CSVs do Olist no PostgreSQL (sistema de vendas e logística)."""

import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
CREATE_TABLES_SQL = PROJECT_ROOT / "sql" / "postgres" / "create_tables.sql"

# A ordem importa: tabelas "pai" antes das "filhas" (chaves estrangeiras).
TABLES = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
}


def get_engine():
    load_dotenv(PROJECT_ROOT / ".env")
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        database=os.environ["POSTGRES_DB"],
    )
    return create_engine(url)


def create_tables(engine):
    sql = CREATE_TABLES_SQL.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)


def truncate_tables(engine):
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE {', '.join(TABLES)}"))


def load_table(engine, table, csv_file):
    df = pd.read_csv(RAW_DATA_DIR / csv_file, dtype=str)
    df.to_sql(
        table, engine, if_exists="append", index=False,
        chunksize=10_000, method="multi",
    )
    print(f"{table}: {len(df):,} linhas carregadas")


def main():
    engine = get_engine()
    create_tables(engine)
    truncate_tables(engine)
    for table, csv_file in TABLES.items():
        load_table(engine, table, csv_file)


if __name__ == "__main__":
    main()
