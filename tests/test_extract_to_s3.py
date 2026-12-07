from ingestion.extract_to_s3 import build_s3_key


def test_build_s3_key_follows_raw_layout():
    key = build_s3_key("postgres", "orders", "2026-12-07")

    assert key == "raw/postgres/orders/ingestion_date=2026-12-07/orders.parquet"
