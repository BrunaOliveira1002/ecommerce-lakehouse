"""Carrega os CSVs do Olist no MySQL (sistema de catálogo)."""

import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
CREATE_TABLES_SQL = PROJECT_ROOT / "sql" / "mysql" / "create_tables.sql"

TABLES = {
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}


def get_engine():
    load_dotenv(PROJECT_ROOT / ".env")
    url = URL.create(
        drivername="mysql+pymysql",
        username=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        host=os.environ["MYSQL_HOST"],
        port=int(os.environ["MYSQL_PORT"]),
        database=os.environ["MYSQL_DATABASE"],
    )
    return create_engine(url)


def create_tables(engine):
    sql = CREATE_TABLES_SQL.read_text(encoding="utf-8")
    # O MySQL só executa um comando por vez: separamos pelo ";".
    statements = [s for s in sql.split(";") if s.strip()]
    with engine.begin() as conn:
        for statement in statements:
            conn.exec_driver_sql(statement)


def truncate_tables(engine):
    with engine.begin() as conn:
        for table in TABLES:
            conn.execute(text(f"TRUNCATE TABLE {table}"))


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
