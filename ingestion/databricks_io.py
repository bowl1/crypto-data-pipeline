"""
Databricks integration: registers the S3 raw Parquet files as an external table
so dbt can read them without copying data into Databricks.

How it works:
  - After ingestion writes Parquet files to S3 (via s3_io.py), this module
    creates a USING PARQUET external table pointing at that S3 location.
  - dbt then reads from this external table exactly like it would any other table.
  - The table is idempotent (CREATE TABLE IF NOT EXISTS), so it's safe to call
    every run.
"""

import os
from databricks import sql


def get_connection():
    """Open a Databricks SQL connection using env vars."""
    return sql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )


def register_external_table(bucket: str, prefix: str) -> None:
    """
    Register raw.raw_ohlcv as an external table in Databricks pointing to S3.
    Called once after ingestion writes to S3 — safe to call multiple times.

    The external table covers ALL partitions under raw/ohlcv/ so new dates
    are automatically visible to dbt without any schema changes.
    """
    s3_location = f"s3://{bucket}/{prefix}/raw/ohlcv/"

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS raw.raw_ohlcv (
                    source        STRING,
                    symbol_std    STRING,
                    interval      STRING,
                    open_time_utc TIMESTAMP,
                    open          DOUBLE,
                    high          DOUBLE,
                    low           DOUBLE,
                    close         DOUBLE,
                    volume        DOUBLE,
                    ingested_at   TIMESTAMP
                )
                USING PARQUET
                LOCATION '{s3_location}'
            """)

    print(f"[databricks_io] External table raw.raw_ohlcv registered at {s3_location}")
