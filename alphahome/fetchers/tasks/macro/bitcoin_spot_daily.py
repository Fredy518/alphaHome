"""Completed BTC/USD spot candles. Dates identify UTC calendar days."""
import asyncio
from datetime import date, datetime, timedelta, timezone
from math import isfinite

import pandas as pd
import requests

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from .allocation_markets import DATE, NUMBER
from .global_allocation_daily import DailyWindowTask


DAY = timedelta(days=1)
COLUMNS = ["date", "open", "high", "low", "close", "volume"]


def completed_window(start, end, now):
    start = pd.Timestamp(start).date()
    end = min(pd.Timestamp(end).date(), now.astimezone(timezone.utc).date() - DAY)
    return start, end


def candle_frame(rows, start, end):
    """Validate source candles and ensure every requested calendar date is present."""
    records = []
    for timestamp, open_, high, low, close, volume in rows:
        if not isinstance(timestamp, int) or timestamp % 86400:
            raise ValueError(f"Invalid UTC daily candle timestamp: {timestamp!r}")
        day = datetime.fromtimestamp(timestamp, timezone.utc).date()
        if not start <= day <= end:
            continue
        open_, high, low, close, volume = map(float, (open_, high, low, close, volume))
        if (not all(map(isfinite, (open_, high, low, close, volume)))
                or not (0 < low <= open_ <= high and low <= close <= high) or volume < 0):
            raise ValueError(f"Invalid BTC/USD OHLCV on {day}")
        records.append((day, open_, high, low, close, volume))
    frame = pd.DataFrame(records, columns=COLUMNS)
    if frame.date.duplicated().any() or len(frame) != (end-start).days + 1:
        raise ValueError(f"Incomplete or duplicate BTC/USD candles for {start} through {end} ({len(frame)} rows)")
    return frame.sort_values("date", ignore_index=True)


class BitcoinSpotDaily(DailyWindowTask):
    default_start_date = "20150720"
    default_concurrent_limit = 2
    schema_def = {"date": DATE, **{name: NUMBER for name in COLUMNS[1:]}}

    async def get_batch_list(self, **kwargs):
        start, end = completed_window(kwargs["start_date"], kwargs["end_date"], datetime.now(timezone.utc))
        if end < start:
            return []
        return [{"start": start, "end": end}]


@task_register()
class CoinbaseBitcoinDaily(BitcoinSpotDaily):
    name = "coinbase_btc_usd_daily"
    table_name = "btc_usd_daily"
    data_source = "coinbase"
    description = "Coinbase Exchange BTC-USD 美元现货 UTC 自然日 OHLCV"

    async def get_batch_list(self, **kwargs):
        windows = await super().get_batch_list(**kwargs)
        batches = []
        for window in windows:
            start = max(window["start"], date(2015, 7, 20))
            while start <= window["end"]:
                end = min(start + timedelta(days=279), window["end"])
                batches.append({"start": start, "end": end})
                start = end + DAY
        return batches

    async def fetch_batch(self, params, stop_event=None):
        start, end = params["start"], params["end"]
        response = await asyncio.to_thread(
            requests.get, "https://api.exchange.coinbase.com/products/BTC-USD/candles",
            params={"granularity": 86400, "start": f"{start}T00:00:00Z", "end": f"{end+DAY}T00:00:00Z"},
            timeout=(8, 30),
        )
        response.raise_for_status()
        rows = ((t, op, hi, lo, cl, vol) for t, lo, hi, op, cl, vol in response.json())
        return candle_frame(rows, start, end)


@task_register()
class KrakenBitcoinDaily(BitcoinSpotDaily):
    name = "kraken_xbt_usd_daily"
    table_name = "xbt_usd_daily"
    data_source = "kraken"
    description = "Kraken XBT/USD 美元现货 UTC 日线，独立校验 Coinbase"

    async def fetch_batch(self, params, stop_event=None):
        response = await asyncio.to_thread(
            requests.get, "https://api.kraken.com/0/public/OHLC",
            params={"pair": "XBTUSD", "interval": 1440}, timeout=(8, 30),
        )
        response.raise_for_status()
        payload = response.json()
        if payload["error"]:
            raise ValueError(f"Kraken OHLC error: {payload['error']}")
        # Kraken always appends an uncommitted candle, including on historical requests.
        closed = payload["result"]["XXBTZUSD"][:-1]
        if not closed:
            raise ValueError("Kraken returned no committed XBT/USD candles")
        earliest = datetime.fromtimestamp(closed[0][0], timezone.utc).date()
        if self.update_type == UpdateTypes.MANUAL and params["start"] < earliest:
            raise ValueError(f"Kraken OHLC history currently starts on {earliest}")
        start = max(params["start"], earliest)
        end = params["end"]
        if end < start:
            raise ValueError(f"No closed Kraken XBT/USD candles in requested window through {end}")
        rows = ((t, op, hi, lo, cl, vol) for t, op, hi, lo, cl, _vwap, vol, _count in closed)
        return candle_frame(rows, start, end)
