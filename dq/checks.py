"""
Data Quality checks for the OHLCV pipeline.
Each check returns a dict with: check_name, source, symbol_std, status, value, message.
Status is 'PASS' or 'FAIL'.

These checks are run AFTER dbt transforms so we're checking the processed data.
"""

import pandas as pd
from datetime import datetime, timezone


def check_freshness(df: pd.DataFrame, max_lag_minutes: int = 90) -> list:
    """
    Check: is the most recent candle recent enough?
    Fails if the latest candle is older than max_lag_minutes.

    Why this matters: stale data means the pipeline might be broken.
    """
    results = []

    # Check freshness per source+symbol combination
    for (source, symbol_std), group in df.groupby(["source", "symbol_std"]):
        latest = group["open_time_utc"].max()

        # Make sure we have timezone info for comparison
        if hasattr(latest, "tzinfo") and latest.tzinfo is None:
            latest = latest.replace(tzinfo=timezone.utc)

        now = datetime.now(tz=timezone.utc)
        lag_minutes = (now - latest).total_seconds() / 60

        status = "PASS" if lag_minutes <= max_lag_minutes else "FAIL"
        results.append({
            "check_name": "freshness",
            "source": source,
            "symbol_std": symbol_std,
            "status": status,
            "value": round(lag_minutes, 1),
            "message": f"Latest candle is {round(lag_minutes, 1)} minutes old (max allowed: {max_lag_minutes})",
        })

    return results


def check_completeness(df: pd.DataFrame, expected_per_day: int = 24, max_missing: int = 2) -> list:
    """
    Check: do we have the expected number of candles per day?
    For 1h candles, we expect 24 per day.
    Fails if any day is missing more than max_missing candles.

    The first and last days of the fetch window are always partial days
    (fetch starts/ends mid-day), so we skip them to avoid false alarms.

    Why this matters: gaps in OHLCV data make time-series analysis unreliable.
    """
    results = []

    # Add date column if not present
    if "dt" not in df.columns:
        df = df.copy()
        df["dt"] = df["open_time_utc"].dt.date

    # Skip first and last day - they are always partial (fetch window starts/ends mid-day)
    min_date = df["dt"].min()
    max_date = df["dt"].max()
    df = df[(df["dt"] > min_date) & (df["dt"] < max_date)]

    if df.empty:
        return []

    # Count candles per day per source+symbol
    counts = (
        df.groupby(["source", "symbol_std", "dt"])
        .size()
        .reset_index(name="actual_candles")
    )

    for _, row in counts.iterrows():
        missing = expected_per_day - row["actual_candles"]
        status = "PASS" if missing <= max_missing else "FAIL"

        results.append({
            "check_name": "completeness",
            "source": row["source"],
            "symbol_std": row["symbol_std"],
            "status": status,
            "value": missing,
            "message": (
                f"Date {row['dt']}: {row['actual_candles']} candles found, "
                f"expected {expected_per_day}, missing {missing}"
            ),
        })

    return results


def check_duplicates(df: pd.DataFrame) -> list:
    """
    Check: are there any duplicate candles?
    A duplicate is defined as the same (source, symbol_std, interval, open_time_utc).

    Why this matters: duplicates inflate volume counts and mess up calculations.
    """
    results = []

    # Add date column if not present
    if "dt" not in df.columns:
        df = df.copy()
        df["dt"] = df["open_time_utc"].dt.date

    for (source, symbol_std, dt), group in df.groupby(["source", "symbol_std", "dt"]):
        total = len(group)
        unique = group["open_time_utc"].nunique()
        dup_count = total - unique

        status = "PASS" if dup_count == 0 else "FAIL"
        results.append({
            "check_name": "duplicates",
            "source": source,
            "symbol_std": symbol_std,
            "status": status,
            "value": dup_count,
            "message": f"Date {dt}: {dup_count} duplicate candles found",
        })

    return results


def check_cross_source_diff(joined_df: pd.DataFrame, threshold_pct: float = 0.5) -> list:
    """
    Check: are Binance and Coinbase prices too different?
    Uses the mart_ohlcv_joined table which already has flag_large_diff.

    Why this matters: large consistent diffs suggest a data ingestion bug.
    """
    results = []

    # Only check rows where both sources are present
    both_present = joined_df[joined_df["missing_source"] == "none"]

    if both_present.empty:
        return [{
            "check_name": "cross_source_diff",
            "source": "all",
            "symbol_std": "all",
            "status": "PASS",
            "value": 0,
            "message": "No rows with both sources to compare",
        }]

    for symbol_std, group in both_present.groupby("symbol_std"):
        total = len(group)
        large_diff = group["flag_large_diff"].sum()
        pct_flagged = large_diff / total * 100 if total > 0 else 0

        # Warn if more than 5% of candles have large diffs (occasional spikes are OK)
        status = "PASS" if pct_flagged <= 5 else "FAIL"
        results.append({
            "check_name": "cross_source_diff",
            "source": "all",
            "symbol_std": symbol_std,
            "status": status,
            "value": int(large_diff),
            "message": (
                f"{large_diff}/{total} candles ({pct_flagged:.1f}%) "
                f"have price diff > {threshold_pct}% between Binance and Coinbase"
            ),
        })

    return results


def run_all_checks(stg_df: pd.DataFrame, joined_df: pd.DataFrame, config: dict = None) -> list:
    """
    Run all DQ checks and return a combined list of results.
    Pass in config dict to use thresholds from config.yaml.
    """
    if config is None:
        config = {}

    dq_config = config.get("dq", {})
    max_lag = dq_config.get("max_freshness_lag_minutes", 90)
    expected = dq_config.get("expected_candles_per_day", 24)
    max_missing = dq_config.get("max_missing_candles", 2)
    diff_threshold = dq_config.get("large_diff_threshold_pct", 0.5)

    print("[dq] Running freshness checks...")
    freshness = check_freshness(stg_df, max_lag_minutes=max_lag)

    print("[dq] Running completeness checks...")
    completeness = check_completeness(stg_df, expected_per_day=expected, max_missing=max_missing)

    print("[dq] Running duplicate checks...")
    duplicates = check_duplicates(stg_df)

    print("[dq] Running cross-source diff checks...")
    cross_diff = check_cross_source_diff(joined_df, threshold_pct=diff_threshold)

    all_results = freshness + completeness + duplicates + cross_diff

    # Summary
    total = len(all_results)
    failed = sum(1 for r in all_results if r["status"] == "FAIL")
    print(f"[dq] Checks complete: {total - failed}/{total} passed, {failed} failed")

    return all_results
