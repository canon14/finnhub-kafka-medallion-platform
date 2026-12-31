FROM apache/airflow:2.10.4

# Export DAG needs S3 client + Parquet writer. psycopg talks to the landing DB.
# Snowflake connector loads MinIO Parquet through PUT/COPY and medallion SQL.
USER airflow
RUN pip install --no-cache-dir \
    "boto3>=1.35,<2" \
    "pyarrow>=18,<22" \
    "psycopg[binary]>=3.2,<4" \
    "snowflake-connector-python>=3.12,<4"
