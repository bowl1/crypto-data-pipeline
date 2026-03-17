"""
Read/write Parquet files to S3 (or local filesystem for development).
For local dev, use bucket starting with "local://" e.g. "local:///tmp/crypto_de".
For real S3, use a normal bucket name like "crypto-de-portfolio".
"""

import os
import pandas as pd


def _is_local(bucket: str) -> bool:
    """Check if we're using local filesystem instead of S3."""
    return bucket.startswith("local://")


def _local_path(bucket: str, prefix: str, source: str, symbol_std: str, interval: str, dt: str) -> str:
    """Build local filesystem path matching the S3 key structure."""
    # Strip the "local://" prefix to get the base directory
    base_dir = bucket.replace("local://", "")
    return os.path.join(
        base_dir, prefix, "raw", "ohlcv",
        f"source={source}", f"symbol={symbol_std}",
        f"interval={interval}", f"dt={dt}",
        "part-0.parquet"
    )


def _s3_path(bucket: str, prefix: str, source: str, symbol_std: str, interval: str, dt: str) -> str:
    """Build the S3 path using Hive partitioning convention."""
    return (
        f"s3://{bucket}/{prefix}/raw/ohlcv"
        f"/source={source}/symbol={symbol_std}"
        f"/interval={interval}/dt={dt}/part-0.parquet"
    )


def write_raw(df: pd.DataFrame, bucket: str, prefix: str,
              source: str, symbol_std: str, interval: str, dt: str) -> None:
    """
    Write a DataFrame as Parquet to S3 or local filesystem.
    dt should be a date string like '2024-01-15'.
    Uses Hive-style partitioning for efficient partition pruning.
    """
    if _is_local(bucket):
        path = _local_path(bucket, prefix, source, symbol_std, interval, dt)
        # Create the directory tree if it doesn't exist
        os.makedirs(os.path.dirname(path), exist_ok=True)
        df.to_parquet(path, index=False)
        print(f"[s3_io] Wrote {len(df)} rows to LOCAL: {path}")
    else:
        path = _s3_path(bucket, prefix, source, symbol_std, interval, dt)
        # s3fs is installed and pandas uses it automatically for s3:// paths
        # AWS credentials must be configured via env vars or ~/.aws/credentials
        df.to_parquet(path, index=False, storage_options={"anon": False})
        print(f"[s3_io] Wrote {len(df)} rows to S3: {path}")


def read_raw(bucket: str, prefix: str, source: str,
             symbol_std: str, interval: str, dt_list: list) -> pd.DataFrame:
    """
    Read Parquet files for a list of dates and concatenate into one DataFrame.
    dt_list is a list of date strings like ['2024-01-14', '2024-01-15'].
    """
    frames = []
    for dt in dt_list:
        if _is_local(bucket):
            path = _local_path(bucket, prefix, source, symbol_std, interval, dt)
            if not os.path.exists(path):
                print(f"[s3_io] File not found, skipping: {path}")
                continue
            df = pd.read_parquet(path)
        else:
            path = _s3_path(bucket, prefix, source, symbol_std, interval, dt)
            try:
                df = pd.read_parquet(path, storage_options={"anon": False})
            except Exception as e:
                print(f"[s3_io] Could not read {path}: {e}")
                continue

        frames.append(df)

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True)


def write_parquet(df: pd.DataFrame, s3_path: str) -> None:
    """
    Generic write to any s3:// or local path.
    Useful for writing DQ reports or other one-off files.
    """
    if s3_path.startswith("s3://"):
        df.to_parquet(s3_path, index=False, storage_options={"anon": False})
    else:
        os.makedirs(os.path.dirname(s3_path), exist_ok=True)
        df.to_parquet(s3_path, index=False)
    print(f"[s3_io] Wrote {len(df)} rows to {s3_path}")
