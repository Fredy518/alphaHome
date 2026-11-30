"""Daily USD total-return indices, Treasury real yields and ICE credit spreads."""

import asyncio
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
from bs4 import BeautifulSoup

from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.base.fetcher_task import FetcherTask
from alphahome.fetchers.sources.fred.fred_api import FredAPI
from alphahome.fetchers.sources.yahoo.yahoo_api import YahooAPI


class DailyWindowTask(FetcherTask):
    domain = "macro"
    date_column = "date"
    primary_keys = ["date"]
    daily_update_cadence = "daily"
    smart_lookback_days = 15
    default_stream_batches = False

    def supports_incremental_update(self):
        return True

    async def get_batch_list(self, **kwargs):
        return [{key: kwargs[key] for key in ("start_date", "end_date")}]

    async def prepare_params(self, batch):
        return dict(batch)


def observations(frame, field, params, *, positive=False):
    dates = pd.to_datetime(frame["observation_date"], errors="raise")
    values = pd.to_numeric(frame[field], errors="raise")
    selected = dates.between(pd.Timestamp(params["start_date"]), pd.Timestamp(params["end_date"])) & values.notna()
    data = pd.DataFrame({"date": dates[selected].dt.date, "value": values[selected]})
    if dates.isna().any() or data["date"].duplicated().any() or not np.isfinite(data["value"]).all():
        raise ValueError(f"Invalid dates or values in {field}")
    if positive and (data["value"] <= 0).any():
        raise ValueError(f"Non-positive index level in {field}")
    return data


class DailyValueTask(DailyWindowTask):
    schema_def = {
        "date": {"type": "DATE", "constraints": "NOT NULL"},
        "value": {"type": "NUMERIC(18,8)", "constraints": "NOT NULL"},
    }


def _ice_observation_table(series_id):
    # FRED displays the entire three-year ICE window on one observations page.
    response = requests.get(f"https://fred.stlouisfed.org/data/{series_id}.txt", timeout=30)
    response.raise_for_status()
    page = BeautifulSoup(response.content, "html.parser")
    metadata = {row.th.get_text(strip=True): row.td.get_text(strip=True)
                for row in page.select("table[aria-label^=metadata] tbody tr") if row.th and row.td}
    if metadata.get("Series ID") != series_id:
        raise ValueError(f"Unexpected FRED observation page for {series_id}")
    rows = [(row.th.get_text(strip=True), row.td.get_text(strip=True))
            for row in page.select("#data-table-observations tbody tr")]
    if not rows:
        raise ValueError(f"Empty FRED observation table for {series_id}")
    if len(rows) >= 1000:
        return None  # HTML pages can be paginated. Read the complete CSV instead.
    return pd.DataFrame(rows, columns=["observation_date", series_id]).replace({series_id: {".": np.nan}})


class FredDailyValueTask(DailyValueTask):
    data_source = "fred"
    ice_oas = False
    positive_level = False

    async def fetch_batch(self, params, stop_event=None):
        frame = None
        if self.ice_oas:
            try:
                frame = await asyncio.to_thread(_ice_observation_table, self.series_id)
            except (requests.Timeout, requests.ConnectionError) as error:
                self.logger.warning("FRED observation page unavailable for %s; reading the FRED CSV (%s)",
                                    self.series_id, type(error).__name__)
        if frame is None:
            # Small full-series CSVs have stable URLs. Clip to the task window before saving.
            frame = await FredAPI(logger=self.logger).fetch_series(self.series_id, stop_event=stop_event)
        if frame is None or frame.empty:
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError
            raise ValueError(f"Missing FRED series {self.series_id}")
        return observations(frame, self.series_id, params, positive=self.positive_level)


@task_register()
class FredNasdaq100TotalReturn(FredDailyValueTask):
    name = "fred_index_nasdaq100_total_return"
    table_name = "index_nasdaq100_total_return"
    description = "Nasdaq-100 Total Return，美元含分红再投资指数点位"
    series_id = "NASDAQXNDX"
    positive_level = True
    default_start_date = "19990304"


@task_register()
class FredTreasuryRealYield10Y(FredDailyValueTask):
    name = "fred_macro_us_real_yield_10y"
    table_name = "macro_us_real_yield_10y"
    description = "FRED DFII10，美国10年期通胀保值国债固定期限实际收益率（%）"
    series_id = "DFII10"
    default_start_date = "20030102"


@task_register()
class FredInvestmentGradeOAS(FredDailyValueTask):
    name = "fred_macro_us_ig_oas"
    table_name = "macro_us_ig_oas"
    description = "ICE BofA 美国投资级公司债期权调整利差（百分点）"
    series_id = "BAMLC0A0CM"
    ice_oas = True
    default_start_date = "19961231"  # Actual public observations depend on the rolling FRED window.


@task_register()
class FredHighYieldOAS(FredDailyValueTask):
    name = "fred_macro_us_hy_oas"
    table_name = "macro_us_hy_oas"
    description = "ICE BofA 美国高收益公司债期权调整利差（百分点）"
    series_id = "BAMLH0A0HYM2"
    ice_oas = True
    default_start_date = "19961231"


@task_register()
class YahooSP500TotalReturn(DailyValueTask):
    name = "yahoo_index_sp500_total_return"
    table_name = "index_sp500_total_return"
    data_source = "yahoo"
    description = "标普500全收益指数（^SP500TR），美元含分红再投资点位"
    default_start_date = "19880104"

    async def fetch_batch(self, params, stop_event=None):
        now_ny = datetime.now(ZoneInfo("America/New_York"))
        # After an early close we conservatively admit that session at 16:00 NY.
        complete = now_ny.date() if now_ny.time() >= time(16) else now_ny.date() - timedelta(days=1)
        end = min(pd.Timestamp(params["end_date"]).date(), complete).strftime("%Y%m%d")
        window = {**params, "end_date": end}
        if pd.Timestamp(window["start_date"]) > pd.Timestamp(end):
            return pd.DataFrame(columns=["date", "value"])
        frame = await YahooAPI(logger=self.logger).fetch_close("^SP500TR", **window, stop_event=stop_event)
        if frame is None:
            return pd.DataFrame(columns=["date", "value"])
        return observations(frame, "close", window, positive=True)
