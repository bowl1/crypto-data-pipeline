"""
API clients for Binance and Coinbase.
Each client has one method: get_ohlcv(symbol, start_dt, end_dt) -> list of dicts.
Keeping it simple: just requests, no SDK dependencies.
"""

import requests
from datetime import datetime, timezone, timedelta


class BinanceClient:
    BASE_URL = "https://api.binance.com/api/v3/klines"

    def get_ohlcv(self, symbol: str, start_dt: datetime, end_dt: datetime) -> list:
        """
        Fetch OHLCV candles from Binance.
        Binance returns up to 1000 candles per request, so one call is usually enough for our use case.
        Returns a list of dicts with standardized keys.
        """
        # Binance expects millisecond timestamps
        start_ms = int(start_dt.timestamp() * 1000)
        end_ms = int(end_dt.timestamp() * 1000)

        params = {
            "symbol": symbol,
            "interval": "1h",
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": 1000,
        }

        print(f"[Binance] Fetching {symbol} from {start_dt} to {end_dt}")
        response = requests.get(self.BASE_URL, params=params, timeout=30)
        response.raise_for_status()
        raw = response.json()

        # Binance returns a list of lists. Each inner list is:
        # [open_time_ms, open, high, low, close, volume, close_time, ...]
        records = []
        for row in raw:
            open_time_utc = datetime.fromtimestamp(row[0] / 1000, tz=timezone.utc)
            records.append({
                "open_time_utc": open_time_utc,
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[5]),
            })

        print(f"[Binance] Got {len(records)} candles for {symbol}")
        return records


class CoinbaseClient:
    BASE_URL = "https://api.exchange.coinbase.com/products/{product_id}/candles"

    def get_ohlcv(self, symbol: str, start_dt: datetime, end_dt: datetime) -> list:
        """
        Fetch OHLCV candles from Coinbase.
        Coinbase only returns max 300 candles per request, so we paginate
        by moving the window forward 300 hours at a time.
        Returns a list of dicts with standardized keys.
        """
        url = self.BASE_URL.format(product_id=symbol)
        granularity = 3600  # 1 hour in seconds
        max_candles_per_request = 300

        all_records = []
        window_start = start_dt

        while window_start < end_dt:
            # Move window at most 300 hours forward
            window_end = min(
                window_start + timedelta(hours=max_candles_per_request),
                end_dt
            )

            params = {
                "granularity": granularity,
                "start": window_start.isoformat(),
                "end": window_end.isoformat(),
            }

            print(f"[Coinbase] Fetching {symbol} from {window_start} to {window_end}")
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            raw = response.json()

            # Coinbase returns: [time_unix, low, high, open, close, volume]
            # Note the order is different from Binance!
            for row in raw:
                open_time_utc = datetime.fromtimestamp(row[0], tz=timezone.utc)
                all_records.append({
                    "open_time_utc": open_time_utc,
                    "open": float(row[3]),
                    "high": float(row[2]),
                    "low": float(row[1]),
                    "close": float(row[4]),
                    "volume": float(row[5]),
                })

            # Advance the window for the next page
            window_start = window_end

        print(f"[Coinbase] Got {len(all_records)} candles for {symbol}")
        return all_records
