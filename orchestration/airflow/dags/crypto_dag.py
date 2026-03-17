"""
Airflow DAG for the crypto data engineering pipeline.
Runs daily to fetch OHLCV data, transform with dbt, and run quality checks.

Pipeline order:
  setup_tables ──> extract_binance  ──┐
                                      ├──> run_dbt_models ──> run_dbt_tests ──> run_dq_checks ──> publish_report
                   extract_coinbase ──┘

setup_tables runs first to create raw.raw_ohlcv before the parallel extractors start.
This eliminates the race condition where both extractors try to CREATE TABLE simultaneously.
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

def setup_tables(**context):
    """
    Create raw.raw_ohlcv table before the parallel extractors run.
    By running this as a dedicated upstream task, we guarantee the table
    exists before binance and coinbase tasks start - no race condition.
    """
    from ingestion.pg_io import get_connection, ensure_table_exists
    pg_conn = get_connection()
    ensure_table_exists(pg_conn)
    pg_conn.close()
    print("[airflow] Table setup complete")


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
    from ingestion.pg_io import get_connection, upsert_raw
    from datetime import datetime, timedelta, timezone

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    state_file = os.path.join(PROJECT_ROOT, config["state_file"])
    state = load_state(state_file)
    client = BinanceClient()

    pg_conn = get_connection()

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

        # Load into postgres so dbt can read it
        upsert_raw(df.drop(columns=["dt"]), pg_conn)

        max_time = df["open_time_utc"].max()
        state = update_last_success(state, "binance", symbol_std, max_time)

    pg_conn.close()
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
    from ingestion.pg_io import get_connection, upsert_raw
    from datetime import datetime, timedelta, timezone

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    state_file = os.path.join(PROJECT_ROOT, config["state_file"])
    state = load_state(state_file)
    client = CoinbaseClient()

    pg_conn = get_connection()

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

        # Load into postgres so dbt can read it
        upsert_raw(df.drop(columns=["dt"]), pg_conn)

        max_time = df["open_time_utc"].max()
        state = update_last_success(state, "coinbase", symbol_std, max_time)

    pg_conn.close()
    save_state(state_file, state)
    print("[airflow] Coinbase extraction complete")


def run_dq_checks(**context):
    """
    Run data quality checks on the transformed data.
    Reads from the dbt output tables in postgres.
    """
    import yaml
    import pandas as pd
    from sqlalchemy import create_engine
    from dq.checks import run_all_checks

    config_path = os.path.join(PROJECT_ROOT, "config.yaml")
    with open(config_path) as f:
        config = yaml.safe_load(f)

    # Connect to postgres using SQLAlchemy (pandas read_sql needs it)
    pg_host = os.environ.get("POSTGRES_HOST", "postgres")
    pg_user = os.environ.get("POSTGRES_USER", "crypto")
    pg_pass = os.environ.get("POSTGRES_PASSWORD", "crypto")
    pg_db   = os.environ.get("POSTGRES_DB", "crypto_de")
    engine = create_engine(f"postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}/{pg_db}")

    # Read the dbt output tables (dbt writes to the 'staging' and 'marts' schemas)
    stg_df    = pd.read_sql("SELECT * FROM staging.stg_ohlcv", engine)
    joined_df = pd.read_sql("SELECT * FROM marts.mart_ohlcv_joined", engine)
    engine.dispose()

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

    # Task 0: Create table before parallel tasks start (eliminates race condition)
    task_setup = PythonOperator(
        task_id="setup_tables",
        python_callable=setup_tables,
    )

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

    # Task 2: Run dbt models (depends on BOTH extractions finishing)
    # Uses BashOperator because dbt has its own CLI; easier than wrapping in Python
    task_dbt_run = BashOperator(
        task_id="run_dbt_models",
        bash_command=f"cd {PROJECT_ROOT}/dbt && dbt run --profiles-dir .",
    )

    # Task 3: Run dbt tests (schema + data tests defined in schema.yml)
    task_dbt_test = BashOperator(
        task_id="run_dbt_tests",
        bash_command=(
            f"cd {PROJECT_ROOT}/dbt && "
            "dbt test --profiles-dir ."
        ),
    )

    # Task 4: Run custom DQ checks (Python-level checks beyond dbt tests)
    task_dq_checks = PythonOperator(
        task_id="run_dq_checks",
        python_callable=run_dq_checks,
    )

    # Task 5: Publish DQ report
    task_publish = PythonOperator(
        task_id="publish_report",
        python_callable=publish_report,
    )

    # ── Dependencies ────────────────────────────────────────────────────────────
    # setup_tables ──> extract_binance  ──┐
    #                                     ├──> dbt_run ──> dbt_test ──> dq_checks ──> publish
    #                  extract_coinbase ──┘

    task_setup >> [task_extract_binance, task_extract_coinbase] >> task_dbt_run
    task_dbt_run >> task_dbt_test >> task_dq_checks >> task_publish
