# BTC + ETH Multi-Source Market Data Lakehouse

> **Branch: `feature/databricks`** — transformation layer runs on Databricks SQL + Delta Tables.
> See `master` branch for the PostgreSQL version.

A production-style data engineering pipeline that ingests hourly OHLCV candlestick data from **Binance** and **Coinbase**, stores it in **AWS S3** as Parquet, transforms it with **dbt on Databricks**, and runs automated data quality checks — all orchestrated by **Airflow**.

The focus is producing trusted, queryable, multi-source market data with full observability.

**Assets**: BTC/USD and ETH/USD — ingested from both Binance (`BTCUSDT`, `ETHUSDT`) and Coinbase (`BTC-USD`, `ETH-USD`) and normalised to a common `symbol_std`.

**Frequency**: 1h OHLCV candles, pipeline runs daily. On first run it fetches 7 days of history; on subsequent runs it fetches from the last checkpoint with a 48-hour overlap to catch any late-arriving candles.

**Outputs**:
| Output | Where |
|--------|-------|
| Raw Parquet per source | S3 `raw/ohlcv/source=.../symbol=.../dt=.../` |
| Joined candles (Binance vs Coinbase diff) | Databricks Delta Table `crypto_de.mart_ohlcv_joined` |
| Canonical price with confidence score | Databricks Delta Table `crypto_de.mart_ohlcv_canonical` |
| Daily data health report | `reports/dq_report_YYYY-MM-DD.md` + S3 `dq/` |

## 🌐 Data Flow

```
Binance API  ──┐
               ├──> S3 raw Parquet ──> CONVERT TO DELTA ──> raw.raw_ohlcv (external Delta)
Coinbase API ──┘                                                     │
                                                                     ▼
                                                          stg_ohlcv (Silver Delta table)
                                                                     │
                                              ┌──────────────────────┼────────────────────┐
                                              ▼                      ▼                    ▼
                                    mart_ohlcv_joined    mart_ohlcv_canonical   mart_data_health_daily
                                    (Gold Delta, MERGE)  (Gold Delta, MERGE)    (Gold Delta, MERGE)
                                                                     │
                                                                     ▼
                                                           DQ checks ──> report
```

```
DAG order:
extract_binance  ──┐
                   ├──> dbt_run ──> dbt_test ──> dq_checks ──> publish_report
extract_coinbase ──┘
```

### Lakehouse Layers

| Layer | Table | Format | Description |
|-------|-------|--------|-------------|
| **Raw** | `raw.raw_ohlcv` | External Delta | S3 Parquet converted to Delta in place — no data moved |
| **Silver** | `stg_ohlcv` | Managed Delta | Cleaned, typed, deduplicated — full rebuild each run |
| **Gold** | `mart_ohlcv_joined` | Managed Delta | Incremental MERGE — only new candles processed |
| **Gold** | `mart_ohlcv_canonical` | Managed Delta | Incremental MERGE — trusted price with confidence score |
| **Gold** | `mart_data_health_daily` | Managed Delta | Incremental MERGE — daily health metrics per source |

Raw uses `CONVERT TO DELTA` which adds a `_delta_log/` transaction log to the existing S3 Parquet files — no data duplication, full Delta benefits (time travel, ACID, schema enforcement).

## ⚙️ Tech Stack

- **Ingestion**: Python, Binance REST API, Coinbase REST API
- **Storage**: AWS S3 (Parquet, Hive partitioning)
- **Warehouse**: Databricks SQL Warehouse + Delta Tables
- **Transformation**: dbt-databricks (staging + marts)
- **Orchestration**: Apache Airflow (LocalExecutor)
- **Data Quality**: dbt tests + custom Python DQ checks
- **Containerisation**: Docker Compose (Airflow only)

## 🏗️ Architecture Overview

### Project Structure

```
crypto_de/
├── config.yaml                          # symbols, intervals, S3 config, DQ thresholds
├── requirements.txt
├── ingestion/
│   ├── sources.py                       # Binance + Coinbase REST API clients
│   ├── extract_ohlcv.py                 # main extraction entrypoint
│   ├── normalize.py                     # schema mapping and deduplication
│   ├── s3_io.py                         # Parquet read/write to S3
│   ├── databricks_io.py                 # register S3 as Databricks external table
│   └── state.py                         # JSON checkpoint for incremental loads
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                     # dev (postgres) + databricks targets
│   └── models/
│       ├── staging/stg_ohlcv.sql        # reads external table, deduplicates
│       └── marts/
│           ├── mart_ohlcv_joined.sql    # Binance vs Coinbase side-by-side
│           ├── mart_ohlcv_canonical.sql # single trusted price per candle
│           └── mart_data_health_daily.sql
├── dq/
│   ├── checks.py                        # freshness, completeness, duplicate, diff checks
│   └── report.py                        # Markdown + Parquet report generation
├── orchestration/airflow/dags/
│   └── crypto_dag.py                    # Airflow DAG
└── docker-compose.yml                   # Airflow + Postgres (Airflow metadata only)
```

### S3 Partition Structure

```
s3://<bucket>/crypto/
├── raw/ohlcv/source=binance/symbol=BTCUSD/interval=1h/dt=YYYY-MM-DD/part-0.parquet
├── raw/ohlcv/source=coinbase/symbol=BTCUSD/interval=1h/dt=YYYY-MM-DD/part-0.parquet
└── dq/dt=YYYY-MM-DD/dq_metrics.parquet
```

dbt mart outputs live in Databricks Delta Tables (not S3 Parquet files).

## 📊 Data Model

### Staging
- **stg_ohlcv** — reads from `raw.raw_ohlcv` Databricks external table, cleans types, deduplicates

### Marts
| Table | Description |
|-------|-------------|
| `mart_ohlcv_joined` | Binance and Coinbase prices side by side with diff metrics |
| `mart_ohlcv_canonical` | Single best-quality price per candle with confidence score |
| `mart_data_health_daily` | Daily DQ metrics: missing candles, freshness, diff counts |

### Canonical Price Strategy
| Condition | Method | Confidence |
|-----------|--------|------------|
| Both sources, diff ≤ 0.5% | `avg(binance, coinbase)` | high |
| Both sources, diff > 0.5% | Coinbase (more regulated) + flagged | medium |
| Single source only | That source's price | low |

## ✨ Key Engineering Features

- **Full Delta lakehouse layering** — raw (external Delta) → Silver (managed Delta) → Gold (incremental Delta MERGE). Every layer has ACID transactions, time travel, and schema enforcement
- **Incremental Gold layer** — mart models use `{% if is_incremental() %}` with a 48h lookback window. Delta MERGE updates existing rows and inserts new ones atomically — no full rebuild each run
- **CONVERT TO DELTA** — raw S3 Parquet is converted to Delta format in place via `databricks_io.py`. Adds a `_delta_log/` transaction log without moving or duplicating data
- **Incremental ingestion** — `state.py` checkpoints the last successful run per source+symbol so only new candles are fetched from the APIs
- **Hive partitioning** — S3 paths follow `source=.../symbol=.../dt=...` for efficient partition pruning; Databricks uses these to skip irrelevant files
- **Schema normalisation** — Binance (list-of-lists) and Coinbase (different column order) are both mapped to the same schema in `normalize.py` before any data touches storage
- **Separation of concerns** — ingestion (Python + S3), transformation (dbt on Databricks), and DQ are three fully independent layers

## 🔍 Data Quality Checks

| Check | Description | Threshold |
|-------|-------------|-----------|
| Freshness | Latest candle age | < 90 min |
| Completeness | Candles per day (excludes boundary dates) | ≥ 22 / 24 |
| Duplicates | Duplicate candle rows | 0 |
| Cross-source diff | % of candles with Binance vs Coinbase diff > 0.5% | < 5% |

Reports are written to `reports/dq_report_YYYY-MM-DD.md` and `s3://.../dq/dt=.../dq_metrics.parquet`.

## 🚀 How to Run

### Prerequisites
- Docker + Docker Compose
- AWS account with an S3 bucket + IAM access key
- Databricks workspace (free trial at databricks.com) with a SQL Warehouse
- S3 access configured in Databricks (Settings → AWS credentials)

### Setup

1. **Clone and configure**
```bash
git clone -b feature/databricks https://github.com/your-username/crypto_de.git
cd crypto_de
cp .env.example .env
# Fill in AWS keys, Databricks host/http_path/token, and S3 bucket in config.yaml
```

2. **Start Airflow**
```bash
docker-compose up -d
# Open http://localhost:8080 (user: airflow / password: airflow)
```

3. **Trigger the DAG**
- Find `crypto_ohlcv_pipeline` → toggle ON → click ▶️ Trigger

### Run dbt manually against Databricks
```bash
cd dbt
pip install dbt-databricks
dbt run --profiles-dir . --target databricks
dbt test --profiles-dir . --target databricks
```

### Verify data in Databricks
After a successful run, open Databricks UI → **Data** tab → `crypto_de` schema:
- `stg_ohlcv`
- `mart_ohlcv_joined`
- `mart_ohlcv_canonical`
- `mart_data_health_daily`

## Screenshot
![airflow](images/airflow.png)
![screenshot](images/sceenshot.png)
