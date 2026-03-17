# BTC + ETH Multi-Source Market Data Lakehouse

A production-style data engineering pipeline that ingests hourly OHLCV candlestick data from **Binance** and **Coinbase**, stores it in **AWS S3** as Parquet, transforms it with **dbt + PostgreSQL**, and runs automated data quality checks, all orchestrated by **Airflow**.

The focus is producing trusted, queryable, multi-source market data with full observability.

**Assets**: BTC/USD and ETH/USD — ingested from both Binance (`BTCUSDT`, `ETHUSDT`) and Coinbase (`BTC-USD`, `ETH-USD`) and normalised to a common `symbol_std`.

**Frequency**: 1h OHLCV candles, pipeline runs daily. On first run it fetches 7 days of history; on subsequent runs it fetches from the last checkpoint with a 48-hour overlap to catch any late-arriving candles.

**Outputs**:
| Output | Where |
|--------|-------|
| Raw Parquet per source | S3 `raw/ohlcv/source=.../symbol=.../dt=.../` |
| Joined candles (Binance vs Coinbase diff) | PostgreSQL `marts.mart_ohlcv_joined` |
| Canonical price with confidence score | PostgreSQL `marts.mart_ohlcv_canonical` |
| Daily data health report | `reports/dq_report_YYYY-MM-DD.md` + S3 `dq/` |

## Data Flow

```
Binance API  ──┐
               ├──> AWS S3 (raw Parquet) ──> PostgreSQL (raw) ──> dbt ──> DQ checks ──> report
Coinbase API ──┘
```

```
DAG order:
setup_tables ──> extract_binance  ──┐
                                    ├──> dbt_run ──> dbt_test ──> dq_checks ──> publish_report
                 extract_coinbase ──┘
```

## ⚙️ Tech Stack

- **Ingestion**: Python, Binance REST API, Coinbase REST API
- **Storage**: AWS S3 (Parquet, Hive partitioning)
- **Database**: PostgreSQL
- **Transformation**: dbt (staging + marts)
- **Orchestration**: Apache Airflow (LocalExecutor)
- **Data Quality**: dbt tests + custom Python DQ checks
- **Containerisation**: Docker Compose


## Architecture Overview

### Project Structure

```
crypto_de/
├── config.yaml                          # symbols, intervals, S3 config, DQ thresholds
├── requirements.txt
├── ingestion/
│   ├── sources.py                       # Binance + Coinbase REST API clients
│   ├── extract_ohlcv.py                 # main extraction entrypoint
│   ├── normalize.py                     # schema mapping and deduplication
│   ├── s3_io.py                         # Parquet read/write (S3 or local)
│   ├── pg_io.py                         # PostgreSQL read/write
│   └── state.py                         # JSON checkpoint for incremental loads
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                     # PostgreSQL connection config
│   └── models/
│       ├── staging/stg_ohlcv.sql        # union all sources, deduplicate
│       └── marts/
│           ├── mart_ohlcv_joined.sql    # Binance vs Coinbase side-by-side
│           ├── mart_ohlcv_canonical.sql # single trusted price per candle
│           └── mart_data_health_daily.sql
├── dq/
│   ├── checks.py                        # freshness, completeness, duplicate, diff checks
│   └── report.py                        # Markdown + Parquet report generation
├── orchestration/airflow/dags/
│   └── crypto_dag.py                    # Airflow DAG wiring it all together
├── docker/
│   └── init-db.sql                      # creates crypto_de DB + schemas on first start
└── docker-compose.yml                   # Airflow + Postgres for local dev
```

### S3 Partition Structure

```
s3://<bucket>/crypto/
├── raw/ohlcv/source=binance/symbol=BTCUSD/interval=1h/dt=YYYY-MM-DD/part-0.parquet
├── raw/ohlcv/source=coinbase/symbol=BTCUSD/interval=1h/dt=YYYY-MM-DD/part-0.parquet
├── stg/ohlcv/interval=1h/dt=YYYY-MM-DD/part-0.parquet
├── mart/ohlcv_joined/interval=1h/dt=YYYY-MM-DD/part-0.parquet
├── mart/ohlcv_canonical/interval=1h/dt=YYYY-MM-DD/part-0.parquet
└── dq/dt=YYYY-MM-DD/dq_metrics.parquet
```


## 📊 Data Model

### Staging
- **stg_ohlcv** — cleaned, deduplicated OHLCV candles unioned from all sources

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

- **Incremental loads** — `state.py` checkpoints the last successful run per source+symbol, so only new data is fetched each run
- **Idempotency** — S3 writes overwrite by date partition; PostgreSQL uses `ON CONFLICT DO UPDATE`, so re-running any day is always safe
- **Hive partitioning** — S3 paths follow `source=.../symbol=.../dt=...` convention for efficient partition pruning
- **Race condition handling** — `setup_tables` DAG task runs before parallel extractors, guaranteeing the table exists before Binance and Coinbase tasks start
- **Schema normalisation** — Binance returns list-of-lists; Coinbase returns different column order. Both are mapped to the same schema in `normalize.py`
- **Separation of concerns** — ingestion, transformation (dbt), and DQ are three fully independent layers


## 🔍 Data Quality Checks

| Check | Description | Threshold |
|-------|-------------|-----------|
| Freshness | Latest candle age | < 90 min |
| Completeness | Candles per day (excludes boundary dates) | ≥ 22 / 24 |
| Duplicates | Duplicate candle rows | 0 |
| Cross-source diff | % of candles with Binance vs Coinbase diff > 0.5% | < 5% |

Reports are written to `reports/dq_report_YYYY-MM-DD.md` and `s3://.../dq/dt=.../dq_metrics.parquet`.


## How to Run

**Start all services**
```bash
docker-compose up -d
```

**Open Airflow UI**
```
http://localhost:8080
Username: airflow
Password: airflow
```
## Screenshot
![airflow](images/airflow.png)
![screenshot](images/sceenshot.png)