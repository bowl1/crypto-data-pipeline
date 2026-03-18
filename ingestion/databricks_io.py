"""
Databricks I/O helper.
After writing raw Parquet to S3, convert the shared raw prefix to a Delta Table so dbt can
read it via {{ source('raw', 'raw_ohlcv') }} with full Delta Lake benefits:
  - ACID transactions (safe concurrent writes)
  - Time travel (query previous versions)
  - Schema enforcement (rejects malformed rows)
  - Faster queries (Delta statistics + data skipping)

Raw data stays in S3 — Delta just adds a _delta_log/ transaction log on top.
No data is moved or duplicated.
"""

import os
from databricks import sql as dbsql


def _get_connection():
    """Connect to Databricks SQL Warehouse using env vars."""
    return dbsql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )


def register_external_table(bucket: str, prefix: str) -> None:
    """
    Convert raw S3 Parquet files to a Delta Table and register it in Databricks.
    This is idempotent — safe to call after every ingestion run.

    Steps:
    1. CREATE DATABASE IF NOT EXISTS raw
    2. CONVERT TO DELTA — converts the Parquet files to Delta format in place
       (adds a _delta_log/ directory to the S3 prefix, no data moved)
    3. CREATE TABLE IF NOT EXISTS raw.raw_ohlcv pointing at the Delta location
       so dbt can reference it as a source
    """
    s3_location = f"s3://{bucket}/{prefix}/raw/ohlcv"

    create_db_sql = "CREATE DATABASE IF NOT EXISTS raw"

    # Convert Parquet files to Delta format (adds _delta_log/, keeps original files)
    # Idempotent: if already Delta, this is a no-op
    convert_sql = f"""
        CONVERT TO DELTA parquet.`{s3_location}`
        PARTITIONED BY (source STRING, symbol_std STRING, interval STRING, dt STRING)
    """

    # Register the Delta table so dbt can reference it as {{ source('raw', 'raw_ohlcv') }}
    register_sql = f"""
        CREATE TABLE IF NOT EXISTS raw.raw_ohlcv
        USING DELTA
        LOCATION '{s3_location}'
    """

    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(create_db_sql)
            cur.execute(convert_sql)
            cur.execute(register_sql)

    print(f"[databricks_io] Delta Table raw.raw_ohlcv registered at {s3_location}")
