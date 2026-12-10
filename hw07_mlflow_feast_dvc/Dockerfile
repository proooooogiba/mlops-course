FROM ghcr.io/mlflow/mlflow:v3.15.1

RUN pip install --no-cache-dir psycopg2-binary boto3 cryptography
COPY docker/create_buckets.py /opt/olistguard/create_buckets.py
