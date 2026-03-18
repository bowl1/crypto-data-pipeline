-- mart_data_health_daily: Daily summary of data quality metrics per source+symbol.
-- This is the "health dashboard" table - run this to see if the pipeline is working.
-- Alert if missing_candles > 2 or freshness_lag_hours > 2.
--
-- Materialization: incremental Delta table, keyed on (dt, symbol_std, source).
-- This model is merge-backed and idempotent, but it still recomputes health metrics
-- from the current staging dataset on each run rather than filtering to only new days.

{{
    config(
        unique_key=['dt', 'symbol_std', 'source']
    )
}}

with candle_counts as (

    -- Count actual candles per day per source+symbol
    select
        dt,
        symbol_std,
        source,
        count(*) as actual_candles,

        -- Count duplicates: rows with the same timestamp appearing more than once
        -- (After dedup in staging this should always be 0, but we verify)
        count(*) - count(distinct open_time_utc) as duplicate_count,

        -- Latest candle in this day's batch
        max(open_time_utc) as latest_candle_utc

    from {{ ref('stg_ohlcv') }}
    group by dt, symbol_std, source

),

with_expected as (

    select
        dt,
        symbol_std,
        source,
        actual_candles,
        duplicate_count,
        latest_candle_utc,

        -- We expect 24 candles per day for 1h interval
        24 as expected_candles,
        24 - actual_candles as missing_candles,

        -- Freshness: how many hours since the last candle in this day's batch
        -- Spark SQL: timestampdiff returns integer hours between two timestamps
        timestampdiff(HOUR, latest_candle_utc, current_timestamp()) as freshness_lag_hours

    from candle_counts

),

-- Get cross-source diff counts from the joined mart
large_diff_counts as (

    select
        dt,
        symbol_std,
        count(*) as large_diff_count

    from {{ ref('mart_ohlcv_joined') }}
    where flag_large_diff = true
    group by dt, symbol_std

)

select
    c.dt,
    c.symbol_std,
    c.source,
    c.expected_candles,
    c.actual_candles,
    c.missing_candles,
    c.duplicate_count,
    c.freshness_lag_hours,
    c.latest_candle_utc,

    -- Cross-source diff count (only meaningful where both sources are present)
    coalesce(d.large_diff_count, 0) as large_diff_count,

    -- Simple pass/fail status for quick monitoring
    case
        when c.missing_candles > 2       then 'WARN'
        when c.freshness_lag_hours > 2   then 'WARN'
        when c.duplicate_count > 0       then 'WARN'
        else 'OK'
    end as health_status

from with_expected c
left join large_diff_counts d
    on  c.dt = d.dt
    and c.symbol_std = d.symbol_std

order by c.dt desc, c.symbol_std, c.source
