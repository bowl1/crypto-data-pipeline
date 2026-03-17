"""
Simple checkpoint system using a JSON file.
Tracks the last successful run time per source+symbol.
This lets us do incremental loads instead of re-fetching everything.
"""

import json
import os
from datetime import datetime, timezone


def load_state(path: str) -> dict:
    """
    Load the state file. Returns empty dict if file doesn't exist yet.
    State format: { "binance_BTCUSD": "2024-01-01T00:00:00+00:00", ... }
    """
    if not os.path.exists(path):
        print(f"[state] No state file found at {path}, starting fresh")
        return {}

    with open(path, "r") as f:
        state = json.load(f)

    print(f"[state] Loaded state from {path}: {len(state)} entries")
    return state


def save_state(path: str, state: dict) -> None:
    """
    Save state back to the JSON file.
    Creates parent directories if they don't exist.
    """
    # Make sure the directory exists
    os.makedirs(os.path.dirname(path), exist_ok=True)

    with open(path, "w") as f:
        json.dump(state, f, indent=2, default=str)

    print(f"[state] Saved state to {path}")


def _make_key(source: str, symbol_std: str) -> str:
    """
    Build the dict key. Using underscore separator keeps it readable.
    Example: 'binance_BTCUSD'
    """
    return f"{source}_{symbol_std}"


def get_last_success(state: dict, source: str, symbol_std: str):
    """
    Get the last successful run datetime for a source+symbol pair.
    Returns a timezone-aware datetime, or None if never run before.
    """
    key = _make_key(source, symbol_std)
    value = state.get(key)

    if value is None:
        return None

    # Parse the ISO string back to datetime
    dt = datetime.fromisoformat(value)

    # Make sure it's timezone-aware (it should always be UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    return dt


def update_last_success(state: dict, source: str, symbol_std: str, dt: datetime) -> dict:
    """
    Update the last success time for a source+symbol.
    Returns the updated state dict (we modify in place but also return it).
    """
    key = _make_key(source, symbol_std)
    state[key] = dt.isoformat()
    print(f"[state] Updated {key} -> {dt.isoformat()}")
    return state
