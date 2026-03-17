"""
PostgreSQL I/O for the raw layer.
After writing to S3, we also load data into postgres so dbt can read it.

Table: raw.raw_ohlcv
- Same schema as the parquet files
- Uses INSERT ... ON CONFLICT DO UPDATE (upsert) so re-runs are safe
"""

import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


def get_connection(config: dict = None):
    """
    Create a postgres connection.
    Reads credentials from environment variables (set in .env or docker-compose).
    """
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "crypto_de"),
        user=os.environ.get("POSTGRES_USER", "crypto"),
        password=os.environ.get("POSTGRES_PASSWORD", "crypto"),
    )


def ensure_table_exists(conn):
    """
    Create the raw.raw_ohlcv table if it doesn't exist yet.
    Called by the setup_tables DAG task which runs before any parallel
    extractors start - so there is no race condition to worry about.
    """
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS raw.raw_ohlcv (
                source          VARCHAR(50)  NOT NULL,
                symbol_std      VARCHAR(20)  NOT NULL,
                interval        VARCHAR(10)  NOT NULL,
                open_time_utc   TIMESTAMP    NOT NULL,
                open            DOUBLE PRECISION NOT NULL,
                high            DOUBLE PRECISION NOT NULL,
                low             DOUBLE PRECISION NOT NULL,
                close           DOUBLE PRECISION NOT NULL,
                volume          DOUBLE PRECISION NOT NULL,
                ingested_at     TIMESTAMP    NOT NULL,

                -- Composite primary key: one row per candle per source
                PRIMARY KEY (source, symbol_std, interval, open_time_utc)
            );
        """)
    conn.commit()
    print("[pg_io] Table raw.raw_ohlcv is ready")


def upsert_raw(df: pd.DataFrame, conn):
    """
    Insert rows from DataFrame into raw.raw_ohlcv.
    On conflict (same source+symbol+interval+timestamp), update with fresh values.
    This makes the load step idempotent - safe to re-run.
    """
    if df.empty:
        print("[pg_io] No rows to upsert, skipping")
        return

    # Convert DataFrame rows to list of tuples (order must match the INSERT columns)
    columns = ["source", "symbol_std", "interval", "open_time_utc",
               "open", "high", "low", "close", "volume", "ingested_at"]
    rows = [tuple(row) for row in df[columns].itertuples(index=False)]

    insert_sql = """
        INSERT INTO raw.raw_ohlcv
            (source, symbol_std, interval, open_time_utc,
             open, high, low, close, volume, ingested_at)
        VALUES %s
        ON CONFLICT (source, symbol_std, interval, open_time_utc)
        DO UPDATE SET
            open        = EXCLUDED.open,
            high        = EXCLUDED.high,
            low         = EXCLUDED.low,
            close       = EXCLUDED.close,
            volume      = EXCLUDED.volume,
            ingested_at = EXCLUDED.ingested_at;
    """

    with conn.cursor() as cur:
        # execute_values is faster than inserting one row at a time
        execute_values(cur, insert_sql, rows)
    conn.commit()

    print(f"[pg_io] Upserted {len(rows)} rows into raw.raw_ohlcv")
