-- stg_ohlcv: staging model that reads from the Databricks external table.
-- raw.raw_ohlcv is an external table registered over S3 Parquet files
-- by the ingestion step (extract_ohlcv.py → databricks_io.py).
-- We clean types, filter bad rows, and deduplicate here.

with raw as (

    select * from {{ source('raw', 'raw_ohlcv') }}

),

cleaned as (

    select
        CAST(source        AS STRING)    as source,
        CAST(symbol_std    AS STRING)    as symbol_std,
        CAST(interval      AS STRING)    as interval,
        CAST(open_time_utc AS TIMESTAMP) as open_time_utc,
        CAST(open          AS DOUBLE)    as open,
        CAST(high          AS DOUBLE)    as high,
        CAST(low           AS DOUBLE)    as low,
        CAST(close         AS DOUBLE)    as close,
        CAST(volume        AS DOUBLE)    as volume,
        CAST(ingested_at   AS TIMESTAMP) as ingested_at,

        -- Add a date column for easy daily aggregations and partitioning
        CAST(open_time_utc AS DATE)      as dt

    from raw
    -- Basic sanity filter: prices must be positive
    where close > 0
      and open > 0
      and volume >= 0

),

deduplicated as (

    select *
    from (
        select
            *,
            -- If the same candle was ingested twice, keep only the latest ingestion
            row_number() over (
                partition by source, symbol_std, interval, open_time_utc
                order by ingested_at desc
            ) as rn
        from cleaned
    ) ranked
    where rn = 1

)

select
    source,
    symbol_std,
    interval,
    open_time_utc,
    open,
    high,
    low,
    close,
    volume,
    ingested_at,
    dt
from deduplicated
