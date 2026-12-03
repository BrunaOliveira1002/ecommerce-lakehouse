# Imagem do Airflow com a biblioteca do MongoDB.
FROM apache/airflow:3.1.7
RUN pip install --no-cache-dir pymongo==4.10.1
