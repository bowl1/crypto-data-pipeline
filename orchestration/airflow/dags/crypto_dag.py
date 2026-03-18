"""
Airflow DAG for the crypto data engineering pipeline.
Runs daily to fetch OHLCV data, transform with dbt (Databricks), and run quality checks.

Pipeline order:
  extract_binance  ──┐
                     ├──> register_raw_table ──> run_dbt_models ──> run_dbt_tests ──> run_dq_checks ──> publish_report
  extract_coinbase ──┘

Each extractor writes raw Parquet to S3.
After both finish, a single task registers or refreshes the shared Databricks raw Delta table.
dbt runs on Databricks SQL Warehouse (--target databricks).
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Add project root to Python path so we can import our modules
PROJECT_ROOT = os.environ.get("CRYPTO_DE_ROOT", "/opt/airflow/crypto_de")
sys.path.insert(0, PROJECT_ROOT)


# ── Default arguments applied to all tasks ────────────────────────────────────
default_args = {
    "owner": "data-eng",
    "depends_on_past": False,       # don't wait for yesterday's run
    "start_date": datetime(2024, 1, 1),
    "retries": 2,                   # retry failed tasks twice before giving up
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,      # set to True + add email config for alerts
}


# ── Task functions ─────────────────────────────────────────────────────────────

def extract_binance(**context):
    """
    Fetch OHLCV data from Binance for all configured symbols.
    Runs extract_ohlcv.py but filtered to binance-only entries.
    """
    import yaml
    from ingestion.sources import BinanceClient
    from ingestion.normalize import normalize_raw, deduplicate
    from ingestion.state import load_state, save_state, get_last_success, update_last_success
    from ingestion.s3_io import write_raw
    from datetime import datetime, timedelta, timezone

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    state_file = os.path.join(PROJECT_ROOT, config["state_file"])
    state = load_state(state_file)
    client = BinanceClient()

    for entry in config["symbols"]:
        if entry["source"] != "binance":
            continue

        source_symbol = entry["source_symbol"]
        symbol_std = entry["symbol_std"]
        interval = config["interval"]
        lookback_hours = config["lookback_hours"]

        last_success = get_last_success(state, "binance", symbol_std)
        if last_success:
            start_dt = last_success - timedelta(hours=lookback_hours)
        else:
            start_dt = datetime.now(tz=timezone.utc) - timedelta(days=7)

        end_dt = datetime.now(tz=timezone.utc)

        print(f"[airflow] Binance: fetching {source_symbol} ({symbol_std})")
        records = client.get_ohlcv(source_symbol, start_dt, end_dt)

        df = normalize_raw(records, "binance", symbol_std, interval)
        df = deduplicate(df)
        df["dt"] = df["open_time_utc"].dt.date.astype(str)

        for dt_str, day_df in df.groupby("dt"):
            day_df = day_df.drop(columns=["dt"])
            write_raw(
                day_df,
                config["s3"]["bucket"],
                config["s3"]["prefix"],
                "binance", symbol_std, interval, dt_str
            )

        max_time = df["open_time_utc"].max()
        state = update_last_success(state, "binance", symbol_std, max_time)

    save_state(state_file, state)
    print("[airflow] Binance extraction complete")


def extract_coinbase(**context):
    """
    Fetch OHLCV data from Coinbase for all configured symbols.
    Same logic as extract_binance but for coinbase entries.
    """
    import yaml
    from ingestion.sources import CoinbaseClient
    from ingestion.normalize import normalize_raw, deduplicate
    from ingestion.state import load_state, save_state, get_last_success, update_last_success
    from ingestion.s3_io import write_raw
    from datetime import datetime, timedelta, timezone

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    state_file = os.path.join(PROJECT_ROOT, config["state_file"])
    state = load_state(state_file)
    client = CoinbaseClient()

    for entry in config["symbols"]:
        if entry["source"] != "coinbase":
            continue

        source_symbol = entry["source_symbol"]
        symbol_std = entry["symbol_std"]
        interval = config["interval"]
        lookback_hours = config["lookback_hours"]

        last_success = get_last_success(state, "coinbase", symbol_std)
        if last_success:
            start_dt = last_success - timedelta(hours=lookback_hours)
        else:
            start_dt = datetime.now(tz=timezone.utc) - timedelta(days=7)

        end_dt = datetime.now(tz=timezone.utc)

        print(f"[airflow] Coinbase: fetching {source_symbol} ({symbol_std})")
        records = client.get_ohlcv(source_symbol, start_dt, end_dt)

        df = normalize_raw(records, "coinbase", symbol_std, interval)
        df = deduplicate(df)
        df["dt"] = df["open_time_utc"].dt.date.astype(str)

        for dt_str, day_df in df.groupby("dt"):
            day_df = day_df.drop(columns=["dt"])
            write_raw(
                day_df,
                config["s3"]["bucket"],
                config["s3"]["prefix"],
                "coinbase", symbol_std, interval, dt_str
            )

        max_time = df["open_time_utc"].max()
        state = update_last_success(state, "coinbase", symbol_std, max_time)

    save_state(state_file, state)
    print("[airflow] Coinbase extraction complete")


def register_raw_table(**context):
    """
    Register or refresh the Databricks raw Delta table after both extractors finish.
    This avoids concurrent Delta conversion/registration against the same S3 prefix.
    """
    import yaml
    from ingestion.databricks_io import register_external_table

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    register_external_table(config["s3"]["bucket"], config["s3"]["prefix"])
    print("[airflow] Databricks raw Delta table registered")


def run_dq_checks(**context):
    """
    Run data quality checks on the transformed data.
    Reads from the dbt output tables in Databricks SQL Warehouse.
    """
    import yaml
    import pandas as pd
    from dq.checks import run_all_checks

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    # Connect to Databricks SQL Warehouse to read dbt output tables
    from databricks import sql as dbsql
    with dbsql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    ) as conn:
        stg_df    = pd.read_sql("SELECT * FROM crypto_de.stg_ohlcv", conn)
        joined_df = pd.read_sql("SELECT * FROM crypto_de.mart_ohlcv_joined", conn)

    results = run_all_checks(stg_df, joined_df, config=config)

    # Push results to XCom so publish_report can use them
    context["ti"].xcom_push(key="dq_results", value=results)
    print(f"[airflow] DQ checks complete: {len(results)} checks run")


def publish_report(**context):
    """
    Generate and save the DQ report.
    Reads check results from XCom (passed from run_dq_checks).
    """
    import yaml
    from dq.report import generate_report, save_dq_metrics
    from datetime import datetime

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    # Pull results from the previous task
    results = context["ti"].xcom_pull(task_ids="run_dq_checks", key="dq_results")

    if not results:
        print("[airflow] No DQ results found, skipping report")
        return

    # Write Markdown report locally
    today = datetime.utcnow().strftime("%Y-%m-%d")
    report_path = os.path.join(PROJECT_ROOT, f"reports/dq_report_{today}.md")
    generate_report(results, report_path)

    # Save Parquet metrics to S3 or local
    bucket = config["s3"]["bucket"]
    prefix = config["s3"]["prefix"]
    metrics_path = (
        f"s3://{bucket}/{prefix}/dq/metrics/dt={today}/metrics.parquet"
        if not bucket.startswith("local://")
        else f"{bucket.replace('local://', '')}/{prefix}/dq/metrics/dt={today}/metrics.parquet"
    )
    save_dq_metrics(results, metrics_path)

    print(f"[airflow] Report published: {report_path}")


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="crypto_ohlcv_pipeline",
    description="Daily crypto OHLCV ingestion, transformation, and DQ pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,          # don't backfill missed runs when first deployed
    tags=["crypto", "data-engineering"],
) as dag:

    # Task 1a: Extract Binance data (runs in parallel with coinbase)
    task_extract_binance = PythonOperator(
        task_id="extract_binance_ohlcv",
        python_callable=extract_binance,
    )

    # Task 1b: Extract Coinbase data (runs in parallel with binance)
    task_extract_coinbase = PythonOperator(
        task_id="extract_coinbase_ohlcv",
        python_callable=extract_coinbase,
    )

    # Task 2: Register the shared raw Delta table after both extractions finish
    task_register_raw = PythonOperator(
        task_id="register_raw_table",
        python_callable=register_raw_table,
    )

    # Task 3: Run dbt models (depends on BOTH extractions + raw registration)
    # Uses BashOperator because dbt has its own CLI; easier than wrapping in Python
    task_dbt_run = BashOperator(
        task_id="run_dbt_models",
        bash_command=f"cd {PROJECT_ROOT}/dbt && dbt run --profiles-dir . --target databricks",
    )

    # Task 4: Run dbt tests (schema + data tests defined in schema.yml)
    task_dbt_test = BashOperator(
        task_id="run_dbt_tests",
        bash_command=(
            f"cd {PROJECT_ROOT}/dbt && "
            "dbt test --profiles-dir . --target databricks"
        ),
    )

    # Task 5: Run custom DQ checks (Python-level checks beyond dbt tests)
    task_dq_checks = PythonOperator(
        task_id="run_dq_checks",
        python_callable=run_dq_checks,
    )

    # Task 6: Publish DQ report
    task_publish = PythonOperator(
        task_id="publish_report",
        python_callable=publish_report,
    )

    # ── Dependencies ────────────────────────────────────────────────────────────
    # extract_binance  ──┐
    #                    ├──> register_raw_table ──> dbt_run ──> dbt_test ──> dq_checks ──> publish
    # extract_coinbase ──┘

    [task_extract_binance, task_extract_coinbase] >> task_register_raw
    task_register_raw >> task_dbt_run
    task_dbt_run >> task_dbt_test >> task_dq_checks >> task_publish
