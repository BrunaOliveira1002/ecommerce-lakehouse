"""DAG diária: extrai os bancos de origem e salva no S3 (camada raw)."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SOURCES = ["postgres", "mysql", "mongo"]
EXTRACT_COMMAND = (
    "python /opt/airflow/ingestion/extract_to_s3.py "
    "--source {{ params.source }} --date {{ ds }}"
)

with DAG(
    dag_id="extract_sources_to_s3",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["ingestion", "s3"],
) as dag:
    for source in SOURCES:
        BashOperator(
            task_id=f"extract_{source}",
            bash_command=EXTRACT_COMMAND,
            params={"source": source},
        )
