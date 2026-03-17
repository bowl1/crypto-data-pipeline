-- mart_ohlcv_canonical: A single "best" price for each candle, blending both sources.
-- Downstream users (dashboards, models) should use this table instead of raw source data.
--
-- Logic:
--   high confidence  -> both sources agree (diff < 0.5%): take average
--   medium confidence -> both sources present but disagree: trust Coinbase (regulated US exchange)
--   low confidence   -> only one source available: use whatever we have

with joined as (

    select * from {{ ref('mart_ohlcv_joined') }}

)

select
    symbol_std,
    interval,
    open_time_utc,
    dt,

    -- Canonical close price: best estimate given data quality
    case
        -- Both sources present and prices agree within threshold: average them
        when missing_source = 'none' and not flag_large_diff
        then (close_binance + close_coinbase) / 2.0

        -- Both sources present but prices diverge: prefer Coinbase (more regulated)
        when missing_source = 'none' and flag_large_diff
        then close_coinbase

        -- Only Binance data available
        when missing_source = 'coinbase'
        then close_binance

        -- Only Coinbase data available
        when missing_source = 'binance'
        then close_coinbase

        -- No data at all (shouldn't happen but be safe)
        else null
    end as canonical_close,

    -- Keep individual source prices for reference
    close_binance,
    close_coinbase,

    -- How much we trust this canonical price
    case
        when missing_source = 'none' and not flag_large_diff  then 'high'
        when missing_source = 'none' and flag_large_diff       then 'medium'
        else 'low'
    end as confidence,

    -- Which method was used to compute the canonical price
    case
        when missing_source = 'none' and not flag_large_diff  then 'avg'
        when missing_source = 'none' and flag_large_diff       then 'single_trusted'
        else 'single_source'
    end as method,

    -- Pass through diff metrics for debugging
    abs_diff_close,
    pct_diff_close,
    missing_source,
    flag_large_diff

from joined
