"""
Main extraction script. Orchestrates the full ingestion pipeline:
1. Load config + state
2. For each source+symbol, fetch data from API
3. Normalize and write to S3/local
4. Update state checkpoint

Run directly: python extract_ohlcv.py
Or with a specific config: python extract_ohlcv.py --config path/to/config.yaml
"""

import argparse
import os
import sys
from datetime import datetime, timedelta, timezone

import yaml

# Add project root to path so we can import from ingestion/
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestion.sources import BinanceClient, CoinbaseClient
from ingestion.normalize import load_symbol_mapping, normalize_raw, deduplicate
from ingestion.state import load_state, save_state, get_last_success, update_last_success
from ingestion.s3_io import write_raw
from ingestion.pg_io import get_connection, ensure_table_exists, upsert_raw


def load_config(path: str) -> dict:
    with open(path, "r") as f:
        return yaml.safe_load(f)


def get_client(source: str):
    """Return the right API client based on source name."""
    if source == "binance":
        return BinanceClient()
    elif source == "coinbase":
        return CoinbaseClient()
    else:
        raise ValueError(f"Unknown source: {source}")


def process_symbol(entry: dict, config: dict, state: dict, pg_conn) -> dict:
    """
    Fetch, normalize, write to S3, and load into postgres for a single source+symbol.
    Returns updated state.
    """
    source = entry["source"]
    source_symbol = entry["source_symbol"]
    symbol_std = entry["symbol_std"]
    interval = config["interval"]
    lookback_hours = config["lookback_hours"]

    # Determine start time: last success minus overlap window, or 7 days ago for first run
    last_success = get_last_success(state, source, symbol_std)
    if last_success:
        # Go back by lookback_hours to catch any late-arriving candles
        start_dt = last_success - timedelta(hours=lookback_hours)
    else:
        # First run: fetch 7 days of history
        start_dt = datetime.now(tz=timezone.utc) - timedelta(days=7)

    end_dt = datetime.now(tz=timezone.utc)

    print(f"\n[extract] Processing {source} / {source_symbol} ({symbol_std})")
    print(f"[extract] Time range: {start_dt.isoformat()} -> {end_dt.isoformat()}")

    # Fetch data from the API
    client = get_client(source)
    try:
        records = client.get_ohlcv(source_symbol, start_dt, end_dt)
    except Exception as e:
        print(f"[extract] ERROR fetching {source} {source_symbol}: {e}")
        # Don't update state on failure so we retry next run
        return state

    if not records:
        print(f"[extract] No data returned for {source} {source_symbol}")
        return state

    # Normalize into standard schema
    df = normalize_raw(records, source, symbol_std, interval)
    df = deduplicate(df)

    # Step 1: Write to S3 (one parquet file per day, Hive partitioning)
    df["dt"] = df["open_time_utc"].dt.date.astype(str)
    bucket = config["s3"]["bucket"]
    prefix = config["s3"]["prefix"]

    for dt_str, day_df in df.groupby("dt"):
        day_df = day_df.drop(columns=["dt"])
        write_raw(day_df, bucket, prefix, source, symbol_std, interval, dt_str)

    # Step 2: Load into postgres so dbt can read it
    # Drop the temporary dt column before upserting
    df_pg = df.drop(columns=["dt"])
    upsert_raw(df_pg, pg_conn)

    # Update state to latest candle time
    max_time = df["open_time_utc"].max()
    state = update_last_success(state, source, symbol_std, max_time)

    print(f"[extract] Done: {len(df)} rows for {source}/{symbol_std}")
    return state


def main():
    parser = argparse.ArgumentParser(description="Extract OHLCV data from crypto exchanges")
    parser.add_argument("--config", default="config.yaml", help="Path to config file")
    args = parser.parse_args()

    # Load config
    config_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), args.config)
    print(f"[extract] Loading config from {config_path}")
    config = load_config(config_path)

    # Load state file (tracks last successful run per source+symbol)
    state_file = config["state_file"]
    state = load_state(state_file)

    # Open a single postgres connection for the whole run (more efficient)
    print("[extract] Connecting to postgres...")
    pg_conn = get_connection()
    ensure_table_exists(pg_conn)

    # Process each source+symbol defined in config
    for entry in config["symbols"]:
        state = process_symbol(entry, config, state, pg_conn)

    pg_conn.close()

    # Save updated state so next run knows where to start
    save_state(state_file, state)
    print("\n[extract] All done!")


if __name__ == "__main__":
    main()
