"""Carrega as avaliações do Olist no MongoDB (sistema de atendimento)."""

import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REVIEWS_CSV = PROJECT_ROOT / "data" / "raw" / "olist_order_reviews_dataset.csv"
COLLECTION = "order_reviews"


def get_database():
    load_dotenv(PROJECT_ROOT / ".env")
    client = MongoClient(
        host=os.environ["MONGO_HOST"],
        port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_USER"],
        password=os.environ["MONGO_PASSWORD"],
    )
    return client[os.environ["MONGO_DATABASE"]]


def load_reviews(db):
    df = pd.read_csv(REVIEWS_CSV, dtype=str)
    df["review_score"] = df["review_score"].astype(int)
    documents = [
        {key: value for key, value in row.items() if pd.notna(value)}
        for row in df.to_dict(orient="records")
    ]
    db[COLLECTION].drop()
    db[COLLECTION].insert_many(documents)
    print(f"{COLLECTION}: {len(documents):,} documentos carregados")


def main():
    db = get_database()
    load_reviews(db)


if __name__ == "__main__":
    main()
