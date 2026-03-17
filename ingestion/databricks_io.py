"""
Databricks I/O helper.
After writing raw Parquet to S3, register it as a Databricks external table
so dbt can read it via {{ source('raw', 'raw_ohlcv') }}.

The external table points directly at the S3 prefix — no data is copied.
Databricks reads the Parquet files in place, which means:
  - Raw data lives in S3 (cheap, durable)
  - Databricks adds a queryable layer on top (no duplication)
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
    Create (or replace) a Databricks external table pointing at the raw S3 prefix.
    This is idempotent — safe to call after every ingestion run.

    The table covers ALL sources and symbols under the raw/ohlcv/ prefix.
    Databricks uses the Hive partition columns (source, symbol, interval, dt)
    to prune reads efficiently.
    """
    s3_location = f"s3://{bucket}/{prefix}/raw/ohlcv"

    create_db_sql = "CREATE DATABASE IF NOT EXISTS raw"

    create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS raw.raw_ohlcv (
            source          STRING    NOT NULL,
            symbol_std      STRING    NOT NULL,
            interval        STRING    NOT NULL,
            open_time_utc   TIMESTAMP NOT NULL,
            open            DOUBLE    NOT NULL,
            high            DOUBLE    NOT NULL,
            low             DOUBLE    NOT NULL,
            close           DOUBLE    NOT NULL,
            volume          DOUBLE    NOT NULL,
            ingested_at     TIMESTAMP NOT NULL
        )
        USING PARQUET
        PARTITIONED BY (source, symbol_std, interval, dt STRING)
        LOCATION '{s3_location}'
    """

    # Tell Databricks to scan S3 and register any new partitions added since last run
    repair_sql = "MSCK REPAIR TABLE raw.raw_ohlcv"

    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(create_db_sql)
            cur.execute(create_table_sql)
            cur.execute(repair_sql)

    print(f"[databricks_io] External table raw.raw_ohlcv registered at {s3_location}")
