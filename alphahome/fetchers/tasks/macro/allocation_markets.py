"""Daily, independently watermarked datasets for global portfolio research."""
import asyncio
from datetime import datetime, timedelta
from io import BytesIO
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.yahoo.yahoo_api import YahooAPI
from alphahome.fetchers.sources.yahoo.etf_quality import FIRST_TRADE, verified_series
from .global_allocation_daily import DailyWindowTask, observations


ETF_SYMBOLS = tuple("""ACWI AGG BIL BND BNDW BNDX BWX DBC EEM EFA EMB EWJ EWY FXI GLD GSG HYG
IAGG IAU IEF IGOV IWM LQD MCHI PDBC QQQ SGOV SHY SPY TIP TLT USO UUP VEA VGK VNQ VNQI
VOO VT VTI VWO WIP""".split()) + tuple(FIRST_TRADE)

# Use explicit period boundaries on Yahoo; 'range=max' can be sampled at monthly frequency.
DATE = {"type": "DATE", "constraints": "NOT NULL"}
CODE = {"type": "VARCHAR(48)", "constraints": "NOT NULL"}
NUMBER = {"type": "DOUBLE PRECISION", "constraints": "NOT NULL"}
OPTIONAL_NUMBER = {"type": "DOUBLE PRECISION"}


class KeyedSeriesTask(DailyWindowTask):
    primary_keys = ["series_id", "date"]
    default_start_date = "19600101"
    default_concurrent_limit = 3
    default_stream_batches = True
    default_stream_update_types = (UpdateTypes.SMART, UpdateTypes.FULL, UpdateTypes.MANUAL)
    default_stream_save_batch_size = 1
    schema_def = {"series_id": CODE, "date": DATE, "value": NUMBER}

    async def get_latest_date_for_task(self):
        # Per-series watermarks below also bootstrap newly configured symbols.
        return None

    async def get_batch_list(self, **kwargs):
        latest = {}
        if self.update_type == UpdateTypes.SMART:
            rows = await self.db.fetch(f"SELECT series_id, max(date) AS last FROM {self.get_full_table_name()} GROUP BY series_id")
            latest = {row["series_id"]: row["last"] for row in rows}
        base = pd.Timestamp(kwargs["start_date"]).date()
        end = pd.Timestamp(kwargs["end_date"]).date()
        batches = []
        for symbol in self.symbols:
            start = base
            if symbol in latest:
                start = max(base, latest[symbol] - timedelta(days=self.smart_lookback_days))
            if start <= end:
                batches.append(dict(symbol=symbol, start_date=start.strftime("%Y%m%d"), end_date=end.strftime("%Y%m%d")))
        return batches


def yahoo_history(symbol, start, end, events=False, *, secondary=False):
    api = YahooAPI()
    params = {"period1": api._to_unix(start), "period2": api._to_unix(end) + 86400, "interval": "1d"}
    if events:
        params["events"] = "div,splits,capitalGains"
    url = api.BASE_URL.format(symbol=requests.utils.quote(symbol, safe=""))
    if secondary:
        url = url.replace("https://query1.", "https://query2.", 1)
    response = api._get(url, params)
    response.raise_for_status()
    result = response.json()["chart"]["result"][0]
    if result["meta"]["symbol"].upper() != symbol.upper() or result["meta"].get("dataGranularity") != "1d":
        raise ValueError(f"Unexpected Yahoo series for {symbol}")
    return result


def yahoo_frame(result, start, end, *, etf):
    meta = result["meta"]
    clock = ZoneInfo(meta["exchangeTimezoneName"])
    def local_dates(timestamps):
        return pd.to_datetime(timestamps, unit="s", utc=True).tz_convert(clock).date
    dates = local_dates(result.get("timestamp", []))
    if not len(dates):
        return pd.DataFrame()
    quote = result["indicators"]["quote"][0]
    frame = pd.DataFrame({"date": dates, "value": quote["close"]})
    if etf:
        if meta["currency"] != "USD" or meta["instrumentType"] != "ETF":
            raise ValueError(f"Unexpected ETF denomination or instrument type for {meta['symbol']}")
        frame["adjusted_close"] = result["indicators"]["adjclose"][0]["adjclose"]
        for kind, column in [("dividends", "distribution"), ("capitalGains", "capital_gain"), ("splits", "split_ratio")]:
            entries = result.get("events", {}).get(kind, {}).values()
            amounts = {}
            for event in entries:
                day = local_dates([event["date"]])[0]
                if not pd.Timestamp(start).date() <= day <= pd.Timestamp(end).date():
                    continue  # A provider can include an event just outside the requested window.
                if kind == "splits":
                    amounts[day] = amounts.get(day, 1) * event["numerator"] / event["denominator"]
                else:
                    amounts[day] = amounts.get(day, 0) + event["amount"]
            if set(amounts) - set(frame.loc[frame.value.notna(), "date"]):
                raise ValueError(f"Corporate action without a bar: {meta['symbol']} {kind}")
            frame[column] = frame.date.map(amounts)
        if frame.loc[frame.value.notna(), "adjusted_close"].isna().any():
            raise ValueError(f"Missing adjusted close in {meta['symbol']}")
    frame = frame.dropna(subset=["value"])
    frame = frame[frame.date.between(pd.Timestamp(start).date(), pd.Timestamp(end).date())].copy()
    for col in ["value", "adjusted_close"] if etf else ["value"]:
        if not np.isfinite(frame[col]).all() or (frame[col] <= 0).any():
            raise ValueError(f"Invalid {col} for {meta['symbol']}")
    if not etf and frame.date.duplicated().any():
        # Some reference indices append the after-hours live quote to a
        # complete regular-session bar. Only discard that identifiable quote.
        session = meta.get("currentTradingPeriod", {}).get("regular", {})
        live = meta.get("regularMarketTime")
        opened, closed = session.get("start"), session.get("end")
        if live is not None and opened is not None and closed is not None and live > closed:
            timestamps = pd.Series(result["timestamp"])
            day = datetime.fromtimestamp(live, clock).date()
            pair = timestamps.loc[frame.index[frame.date.eq(day)]]
            if len(pair) == 2 and set(pair) == {opened, live}:
                frame = frame.drop(pair[pair.eq(live)].index)
    if frame.date.duplicated().any():
        raise ValueError(f"Duplicate observation dates for {meta['symbol']}")
    frame["series_id"] = meta["symbol"]
    return frame


@task_register()
class YahooAllocationETF(KeyedSeriesTask):
    name = "yahoo_global_etf_returns"
    table_name = "global_etf_returns"
    data_source = "yahoo"
    description = "美国上市配置ETF：收盘、含分配复权收盘及分配/拆分事件（USD）"
    symbols = ETF_SYMBOLS
    default_start_date = "19930101"
    schema_def = {**KeyedSeriesTask.schema_def, "adjusted_close": NUMBER, "distribution": OPTIONAL_NUMBER,
                  "capital_gain": OPTIONAL_NUMBER, "split_ratio": OPTIONAL_NUMBER}

    async def fetch_batch(self, params, stop_event=None):
        symbol, start = params["symbol"], params["start_date"]
        ny = datetime.now(ZoneInfo("America/New_York"))
        day = ny.date() if ny.hour >= 16 else ny.date() - timedelta(days=1)
        end = min(day, pd.Timestamp(params["end_date"]).date()).strftime("%Y%m%d")
        if start > end:
            return pd.DataFrame()
        if symbol in FIRST_TRADE:
            if pd.Timestamp(end).date() < FIRST_TRADE[symbol]:
                return pd.DataFrame()
            # Fetch a complete, consistently adjusted series. A SMART refresh
            # must also replace the prefix on ex-dates, even with a short window.
            data, _ = await asyncio.to_thread(verified_series, symbol, pd.Timestamp(end).date())
            if self.update_type == UpdateTypes.SMART:
                return data
            return data[data.date >= pd.Timestamp(start).date()].copy()
        # Dividends and splits can rebase the complete price history. Compare
        # a stored overlap and atomically replace this symbol's history on scale changes.
        async def read(first):
            result = await asyncio.to_thread(yahoo_history, symbol, first, end, True)
            return yahoo_frame(result, first, end, etf=True)
        data = await read(start)
        if not data.empty and start != self.default_start_date:
            row = await self.db.fetch_one(f"""SELECT date, value, adjusted_close FROM {self.get_full_table_name()}
                WHERE series_id=$1 AND date BETWEEN $2 AND $3 ORDER BY date LIMIT 1""",
                symbol, data.date.min(), data.date.max())
            if row:
                overlap = data.loc[data.date == row["date"], ["value", "adjusted_close"]]
                if overlap.empty or not np.allclose(overlap.iloc[0], [float(row["value"]), float(row["adjusted_close"])],
                                                    rtol=3e-6, atol=1e-8):
                    data = await read(self.default_start_date)
        return data


@task_register()
class MSCIGlobalEquity(KeyedSeriesTask):
    daily_update_cadence = "manual_only"
    # Do not fan out a rejected request over all six codes.
    default_concurrent_limit = 1
    access_denied_status = None
    name = "msci_global_equity_net_return"
    table_name = "global_equity_net_return"
    data_source = "msci"
    description = "MSCI 全球、美国、发达除美国、新兴市场等净股息再投资美元指数"
    symbols = ("892400", "991000", "891800", "984000", "990100", "990300")
    default_start_date = "19970101"  # Earliest date accepted by the public daily-level service.
    api_url = "https://app2.msci.com/products/service/index/indexmaster/getLevelDataForGraph"

    async def execute(self, stop_event=None, **kwargs):
        # Older bulk runners discover every fetcher, including manual-only ones.
        if not self.task_specific_config.get("msci_delivery") or not kwargs.pop("explicit_delivery", False):
            return {"status": "expected_skip", "reason": "msci_daily_paused", "rows": 0}
        return await super().execute(stop_event=stop_event, **kwargs)

    async def get_batch_list(self, **kwargs):
        delivery = self.task_specific_config.get("msci_delivery")
        if delivery is None:
            self._smart_skip_reason = "msci_daily_paused"
            return []
        if not delivery or self.update_type != UpdateTypes.SMART:
            raise ValueError("msci_delivery_requires_smart")
        from ...sources.msci_delivery import prepare_delivery

        self._delivery_rows, self.delivery_digest = await prepare_delivery(
            self, delivery, pd.Timestamp(kwargs["end_date"]).date()
        )
        if self._delivery_rows.empty:
            self._smart_skip_reason = "msci_verified_unchanged"
            return []
        return [{"delivery_digest": self.delivery_digest}]

    async def fetch_batch(self, params, stop_event=None):
        if getattr(self, "task_specific_config", {}).get("msci_delivery") is not None:
            if not params.get("delivery_digest") or params["delivery_digest"] != self.delivery_digest:
                raise ValueError("msci_delivery_mismatch")
            return self._delivery_rows.copy()
        symbol = params["symbol"]
        response = await asyncio.to_thread(requests.get, self.api_url, params={
            "currency_symbol": "USD", "index_variant": "NETR", "start_date": params["start_date"],
            "end_date": params["end_date"], "data_frequency": "DAILY", "baseValue": "false", "index_codes": symbol,
        }, timeout=60)
        if response.status_code in (401, 403):
            self.access_denied_status = response.status_code
        response.raise_for_status()
        data = response.json()
        if (str(data.get("msci_index_code")), data.get("index_variant_type"), data.get("ISO_currency_symbol")) != (symbol, "NETR", "USD"):
            raise ValueError(f"MSCI response does not identify {symbol}/NETR/USD: {data.get('error_message')}")
        raw = pd.DataFrame(data["indexes"]["INDEX_LEVELS"])
        if raw.empty:
            raise ValueError(f"Missing MSCI levels for {symbol}")
        raw["observation_date"] = pd.to_datetime(raw["calc_date"].astype(str), format="%Y%m%d")
        return observations(raw, "level_eod", params, positive=True).assign(series_id=symbol)


@task_register()
class ECBCrossRates(DailyWindowTask):
    name = "ecb_global_fx_reference"
    table_name = "global_fx_reference"
    data_source = "ecb"
    description = "ECB 同时点欧元外汇参考价，含人民币及港币、日元、美元等"
    default_start_date = "19990104"
    primary_keys = ["date", "series_id"]
    schema_def = KeyedSeriesTask.schema_def
    currencies = ("CNY","USD","HKD","JPY","GBP","CHF","CAD","AUD","NZD","SGD","SEK","NOK","KRW","INR","BRL","ZAR","MXN","MYR")

    async def get_latest_date_for_task(self):
        return await self.db.fetch_val("""SELECT CASE WHEN count(*)=cardinality($1::text[]) THEN min(last) END
            FROM (SELECT max(date) AS last FROM ecb.global_fx_reference WHERE series_id=ANY($1::text[]) GROUP BY series_id) s""",
            list(self.currencies))

    async def fetch_batch(self, params, stop_event=None):
        response = await asyncio.to_thread(requests.get, "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip", timeout=45)
        response.raise_for_status()
        with ZipFile(BytesIO(response.content)) as archive, archive.open("eurofxref-hist.csv") as csv_file:
            raw = pd.read_csv(csv_file, na_values=["N/A"])
        raw.columns = raw.columns.str.strip()
        raw = raw.rename(columns={"Date": "observation_date"})
        series = [observations(raw, symbol, params, positive=True).assign(series_id=symbol) for symbol in self.currencies]
        return pd.concat(series, ignore_index=True)
