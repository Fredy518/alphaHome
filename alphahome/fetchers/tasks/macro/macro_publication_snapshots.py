"""Official Fed Wednesday balances and timestamped Tushare economic-calendar observations."""
import asyncio
import re

import pandas as pd
import requests
from bs4 import BeautifulSoup

from alphahome.common.config_manager import get_tushare_token
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI
from .global_allocation_daily import DailyWindowTask

FED = "https://www.federalreserve.gov/releases/h41/"
DATE = {"type": "DATE", "constraints": "NOT NULL"}
TIME = {"type": "TIMESTAMPTZ", "constraints": "NOT NULL"}
TEXT = {"type": "TEXT"}
BALANCE = {"type": "BIGINT", "constraints": "NOT NULL"}


def fed_release(release):
    url = f"{FED}{release}/"
    response = requests.get(url, timeout=35)
    response.raise_for_status()
    page = BeautifulSoup(response.content, "html.parser")
    result = {}
    dates = set()
    for table in page.select("table"):
        header = table.get_text(" ", strip=True)
        if header.startswith("Assets, liabilities, and capital Eliminations from consolidation Wednesday"):
            fields = {"Total assets": "walcl"}
            position = 2
        elif header.startswith("Reserve Bank credit, related items") and "Total factors, other than reserve balances" in header:
            fields = {"U.S. Treasury, General Account": "tga", "Reserve balances with Federal Reserve Banks": "reserves",
                      "Reverse repurchase agreements": "rrp_total", "Others": "rrp_others"}
            position = -1
        else:
            continue
        match = re.search(r"Wednesday\s+([A-Z][a-z]+\s+\d{1,2},\s+\d{4})", header)
        if not match:
            raise ValueError(f"Missing Wednesday column in {url}")
        dates.add(pd.Timestamp(match[1]).date())
        for tr in table.select("tr"):
            cells = [v.get_text(" ", strip=True) for v in tr.find_all(["th", "td"], recursive=False)]
            if len(cells) != 5:
                continue
            label = re.sub(r"\s+\d+$", "", cells[0])
            if label in fields:
                result[fields[label]] = int(cells[position].replace(",", ""))
    if len(dates) != 1 or set(result) != {"walcl", "tga", "reserves", "rrp_total", "rrp_others"}:
        raise ValueError(f"Incomplete Wednesday balances in {url}: {sorted(result)}")
    date = dates.pop()
    published = pd.Timestamp(release).date()
    if date.weekday() != 2 or not 0 < (published - date).days <= 7 or not 0 <= result["rrp_others"] <= result["rrp_total"]:
        raise ValueError(f"Invalid H.4.1 period or RRP components in {url}")
    return dict(date=date, released_on=published, source_url=url, **result)


@task_register()
class FedWednesdayBalances(DailyWindowTask):
    name = "fed_macro_h41_wednesday"
    table_name = "macro_h41_wednesday"
    data_source = "federalreserve"
    description = "H.4.1 周三余额与实际发布日，总资产、TGA、准备金、全部逆回购及 Others（百万美元）"
    default_start_date = "20261101"
    primary_keys = ["date", "released_on"]
    schema_def = {"date": DATE, "released_on": DATE, "source_url": TEXT,
                  **{k: BALANCE for k in ("walcl","tga","reserves","rrp_total","rrp_others")}}

    async def fetch_batch(self, params, stop_event=None):
        response = await asyncio.to_thread(requests.get, FED + "releaseDates.json", timeout=30)
        response.raise_for_status()
        start, end = (pd.Timestamp(params[k]).strftime("%Y%m%d") for k in ("start_date", "end_date"))
        dates = sorted({d for year in response.json() for month in year["Months"]
                        for d in month["Dates"] if start <= d <= end})
        rows = []
        for release in dates:
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError
            rows.append(await asyncio.to_thread(fed_release, release))
        return pd.DataFrame(rows)


@task_register()
class EconomicCalendarSnapshots(DailyWindowTask):
    name = "tushare_macro_ecocal_snapshots"
    table_name = "macro_ecocal_snapshots"
    data_source = "tushare"
    description = "中美财经日历预期和已公布值，按实际抓取时点追加保存"
    default_start_date = "20261201"
    primary_keys = ["observed_at", "event_at", "country", "event"]
    schema_def = {"date": DATE, "observed_at": TIME, "event_at": TIME, "country": TEXT,
                  "event": TEXT, "forecast": TEXT, "actual": TEXT, "previous": TEXT, "stage": TEXT}

    async def fetch_batch(self, params, stop_event=None):
        today = pd.Timestamp.now(tz="Asia/Shanghai").normalize()
        start = pd.Timestamp(params["start_date"]).date()
        end = pd.Timestamp(params["end_date"]).date()
        if not start <= today.date() <= end:
            return pd.DataFrame(columns=list(self.schema_def))
        api = TushareAPI(get_tushare_token())
        frames = []
        for country in ("中国", "美国"):
            fields = ["date", "time", "country", "event", "fore_value", "value", "pre_value"]
            raw = await api.query(api_name="eco_cal", fields=fields, country=country, limit=100, max_pages=20,
                                  start_date=(today - pd.Timedelta(days=5)).strftime("%Y%m%d"),
                                  end_date=(today + pd.Timedelta(days=14)).strftime("%Y%m%d"), stop_event=stop_event)
            if raw is None or raw.empty:
                continue
            observed = pd.Timestamp.now(tz="UTC").floor("us")
            observed_day = observed.tz_convert("Asia/Shanghai").date()
            if not start <= observed_day <= end:
                continue
            frame = raw.loc[raw.country.eq(country) & raw.time.str.fullmatch(r"\d{2}:\d{2}", na=False)].copy()
            at = pd.to_datetime(frame.date + " " + frame.time, format="%Y%m%d %H:%M").dt.tz_localize("Asia/Shanghai")
            frame = frame.rename(columns={"value":"actual","fore_value":"forecast","pre_value":"previous"})
            for col in ["actual","forecast","previous"]:
                frame[col] = frame[col].replace(r"^\s*(?:--|N/?A)?\s*$", None, regex=True)
            frame = frame.assign(date=observed_day, observed_at=observed,
                                 event_at=at, stage="published_observation")
            before = (at > observed) & frame.actual.isna() & frame.forecast.notna()
            frame.loc[before, "stage"] = "pre_release_forecast"
            valid = before | ((at <= observed) & frame.actual.notna())
            frames.append(frame.loc[valid,list(self.schema_def)].drop_duplicates())
        result = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if not result.empty and result.duplicated(self.primary_keys).any():
            raise ValueError("Conflicting calendar records in one observed version")
        return result
