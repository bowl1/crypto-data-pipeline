"""
Normalize raw API responses into a consistent DataFrame schema.
This is the "schema mapping" layer - every source gets the same columns.
"""

import pandas as pd
from datetime import datetime, timezone


def load_symbol_mapping(config: dict) -> dict:
    """
    Build a lookup dict: (source, source_symbol) -> symbol_std
    Makes it easy to find the standardized symbol for any raw API symbol.

    Example: ('binance', 'BTCUSDT') -> 'BTCUSD'
    """
    mapping = {}
    for entry in config["symbols"]:
        key = (entry["source"], entry["source_symbol"])
        mapping[key] = entry["symbol_std"]
    return mapping


def normalize_raw(records: list, source: str, symbol_std: str, interval: str = "1h") -> pd.DataFrame:
    """
    Convert a list of raw dicts (from API client) into a clean DataFrame.
    Adds metadata columns: source, symbol_std, interval, ingested_at.
    All records from different sources end up with the same schema.
    """
    if not records:
        # Return an empty DataFrame with the right columns so downstream code doesn't break
        return pd.DataFrame(columns=[
            "source", "symbol_std", "interval",
            "open_time_utc", "open", "high", "low", "close", "volume", "ingested_at"
        ])

    df = pd.DataFrame(records)

    # Add metadata columns
    df["source"] = source
    df["symbol_std"] = symbol_std
    df["interval"] = interval
    # ingested_at records when we pulled the data, useful for auditing
    df["ingested_at"] = datetime.now(tz=timezone.utc)

    # Ensure correct types - price/volume as float64
    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Ensure open_time_utc is timezone-aware datetime
    df["open_time_utc"] = pd.to_datetime(df["open_time_utc"], utc=True)

    # Keep only the columns we care about, in order
    df = df[[
        "source", "symbol_std", "interval",
        "open_time_utc", "open", "high", "low", "close", "volume", "ingested_at"
    ]]

    return df


def deduplicate(df: pd.DataFrame) -> pd.DataFrame:
    """
    Remove duplicate candles.
    A candle is uniquely identified by (source, symbol_std, interval, open_time_utc).
    We keep the last occurrence in case of re-ingestion with updated data.
    """
    before = len(df)
    df = df.drop_duplicates(
        subset=["source", "symbol_std", "interval", "open_time_utc"],
        keep="last"
    ).reset_index(drop=True)
    after = len(df)

    if before != after:
        print(f"[normalize] Removed {before - after} duplicate rows")

    return df
