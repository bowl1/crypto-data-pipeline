-- stg_ohlcv: staging model that reads from the raw postgres table.
-- raw.raw_ohlcv is populated by the ingestion step (extract_ohlcv.py → pg_io.py).
-- We clean types, filter bad rows, and deduplicate here.

with raw as (

    select * from {{ source('raw', 'raw_ohlcv') }}

),

cleaned as (

    select
        source::varchar           as source,
        symbol_std::varchar       as symbol_std,
        interval::varchar         as interval,
        open_time_utc::timestamp  as open_time_utc,
        open::double precision    as open,
        high::double precision    as high,
        low::double precision     as low,
        close::double precision   as close,
        volume::double precision  as volume,
        ingested_at::timestamp    as ingested_at,

        -- Add a date column for easy daily aggregations and partitioning
        open_time_utc::date       as dt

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
