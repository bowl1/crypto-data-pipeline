-- mart_ohlcv_joined: Side-by-side comparison of Binance vs Coinbase prices.
-- This is the key table for detecting price discrepancies between exchanges.
-- Use it to spot data quality issues or genuine arbitrage opportunities.
--
-- Materialization: incremental Delta table with MERGE strategy.
-- On each run, only candles newer than (max_open_time - 48h) are processed.
-- Delta MERGE deduplicates on (symbol_std, interval, open_time_utc) atomically.
-- The 48h lookback matches the pipeline's overlap window for late-arriving candles.

{{
    config(
        unique_key=['symbol_std', 'interval', 'open_time_utc']
    )
}}

with binance as (

    select
        symbol_std,
        interval,
        open_time_utc,
        dt,
        open    as open_binance,
        high    as high_binance,
        low     as low_binance,
        close   as close_binance,
        volume  as vol_binance
    from {{ ref('stg_ohlcv') }}
    where source = 'binance'
    {% if is_incremental() %}
    -- Only process new candles; 48h lookback catches late arrivals
    and open_time_utc > (
        select timestampadd(HOUR, -48, max(open_time_utc)) from {{ this }}
    )
    {% endif %}

),

coinbase as (

    select
        symbol_std,
        interval,
        open_time_utc,
        dt,
        open    as open_coinbase,
        high    as high_coinbase,
        low     as low_coinbase,
        close   as close_coinbase,
        volume  as vol_coinbase
    from {{ ref('stg_ohlcv') }}
    where source = 'coinbase'
    {% if is_incremental() %}
    and open_time_utc > (
        select timestampadd(HOUR, -48, max(open_time_utc)) from {{ this }}
    )
    {% endif %}

),

joined as (

    -- Full outer join so we keep candles that exist in only one source
    -- This is intentional: missing candles on one side is a data quality signal
    select
        coalesce(b.symbol_std,      c.symbol_std)      as symbol_std,
        coalesce(b.interval,        c.interval)        as interval,
        coalesce(b.open_time_utc,   c.open_time_utc)   as open_time_utc,
        coalesce(b.dt,              c.dt)              as dt,

        b.open_binance,
        b.high_binance,
        b.low_binance,
        b.close_binance,
        b.vol_binance,

        c.open_coinbase,
        c.high_coinbase,
        c.low_coinbase,
        c.close_coinbase,
        c.vol_coinbase

    from binance b
    full outer join coinbase c
        on  b.symbol_std    = c.symbol_std
        and b.interval      = c.interval
        and b.open_time_utc = c.open_time_utc

)

select
    symbol_std,
    interval,
    open_time_utc,
    dt,

    close_binance,
    close_coinbase,
    vol_binance,
    vol_coinbase,

    abs(close_binance - close_coinbase) as abs_diff_close,

    case
        when close_binance is not null and close_binance != 0
        then abs(close_binance - close_coinbase) / close_binance * 100
        else null
    end as pct_diff_close,

    case
        when close_binance is null  and close_coinbase is null  then 'both'
        when close_binance is null  and close_coinbase is not null then 'binance'
        when close_binance is not null and close_coinbase is null  then 'coinbase'
        else 'none'
    end as missing_source,

    case
        when close_binance is not null
         and close_coinbase is not null
         and abs(close_binance - close_coinbase) / close_binance * 100 > 0.5
        then true
        else false
    end as flag_large_diff

from joined
