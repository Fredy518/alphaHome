"""German benchmark yields, US unemployment vintages and published iShares NAV."""
import asyncio
import json
import re
from io import BytesIO

import pandas as pd
import requests
from bs4 import BeautifulSoup

from alphahome.common.task_system.task_decorator import task_register
from .allocation_markets import CODE, DATE, NUMBER, KeyedSeriesTask
from .allocation_sources import download, DownloadedSeries
from .global_allocation_daily import observations


@task_register()
class FederalSecuritiesYields(KeyedSeriesTask):
    name = "bundesbank_federal_benchmark_yields"
    table_name = "federal_benchmark_yields"
    data_source = "bundesbank"
    description = "德国央行现行联邦基准券收益率，2至30年名义利率（%）"
    default_start_date = "19700101"
    codes = {"2Y":"A610.000000WT0202","5Y":"A620.000000WT0505","7Y":"A607.000000WT7070",
             "10Y":"A630.000000WT1010","15Y":"A615.000000WT1515","20Y":"A612.000000WT2020","30Y":"A640.000000WT3030"}
    symbols = tuple(codes)

    async def fetch_batch(self, params, stop_event=None):
        tenor = params["symbol"]
        code = "D.REN.EUR." + self.codes[tenor] + ".A"
        response = await asyncio.to_thread(requests.get, f"https://api.statistiken.bundesbank.de/rest/data/BBSSY/{code}",
                                           params={"format":"csv","lang":"en","startPeriod":pd.Timestamp(params["start_date"]).date().isoformat(),
                                                   "endPeriod":pd.Timestamp(params["end_date"]).date().isoformat()}, timeout=45)
        response.raise_for_status()
        col = "BBSSY."+code
        raw = pd.read_csv(BytesIO(response.content),dtype=str,na_values=["."])
        raw = raw.rename(columns={raw.columns[0]:"observation_date"})
        if raw.loc[raw.observation_date.eq("unit"), col].tolist() != ["PROZENT"]:
            raise ValueError(f"Unexpected Bundesbank unit for {tenor}")
        raw = raw[raw.observation_date.str.fullmatch(r"\d{4}-\d{2}-\d{2}",na=False)]
        return observations(raw,col,params).assign(series_id=tenor)


@task_register()
class PhillyUnemploymentVintages(DownloadedSeries):
    name = "phillyfed_unemployment_vintages"
    table_name = "unemployment_vintages"
    data_source = "phillyfed"
    description = "费城联储季度存档中的美国月度失业率，保留观察月份与版本季度（%）"
    default_start_date = "19650101"
    smart_lookback_days = 190
    primary_keys = ["series_id","date","observation_month"]
    schema_def = {"series_id": CODE, "date": DATE, "observation_month": DATE, "value": NUMBER}

    async def fetch_batch(self, params, stop_event=None):
        url = ("https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/real-time-data/"
               "data-files/xlsx/rucQvMd.xlsx")
        raw = pd.read_excel(BytesIO(await download(url)),na_values=[".","#N/A"])
        dates = pd.to_datetime(raw["DATE"], format="%Y:%m").dt.date
        frames = []
        for col in raw.columns[1:]:
            match = re.fullmatch(r"RUC(\d{2})Q([1-4])",col)
            if not match:
                raise ValueError(f"Unexpected unemployment vintage {col}")
            yy, q = map(int,match.groups())
            year = yy + (1900 if yy >= 65 else 2000)
            vintage = pd.Timestamp(year, 3*q-2, 1)
            if pd.Timestamp(params["start_date"]) <= vintage <= pd.Timestamp(params["end_date"]):
                frame = pd.DataFrame({"observation_month":dates,"value":pd.to_numeric(raw[col], errors="raise")}).dropna()
                if not frame.value.between(0,100).all():
                    raise ValueError(f"Invalid unemployment rate in {col}")
                frames.append(frame.assign(series_id="RUC",date=vintage.date()))
        return pd.concat(frames,ignore_index=True) if frames else pd.DataFrame()


@task_register()
class ISharesUSNav(DownloadedSeries):
    name = "ishares_us_nav_snapshots"
    table_name = "us_nav_snapshots"
    data_source = "ishares"
    description = "iShares美国官网 IAGG 与 TLT 份额净值，按官网估值日留存"
    default_start_date = "20000101"
    products = {"IAGG": "279626/ishares-core-international-aggregate-bond-etf",
                "TLT": "239454/ishares-20-year-treasury-bond-etf"}

    async def get_batch_list(self, **kwargs):
        window = (await super().get_batch_list(**kwargs))[0]
        return [dict(window, symbol=s) for s in self.products]

    async def fetch_batch(self, params, stop_event=None):
        code = params["symbol"]
        page = BeautifulSoup(await download("https://www.ishares.com/us/products/"+self.products[code]),"html.parser")
        if not page.title.get_text(strip=True).endswith("| "+code):
            raise ValueError(f"Unexpected iShares product for {code}")
        for component in page.select("[componentprops]"):
            item = json.loads(component["componentprops"]).get("containersByNameMap",{}).get("fundNav",{})
            data = item.get("dataPointsByNameMap",{}).get("navAmount",{})
            if data.get("value") and data.get("asOfDate"):
                raw = pd.DataFrame([{"observation_date":pd.Timestamp(str(data["asOfDate"])), "nav":data["value"]}])
                return observations(raw,"nav",params,positive=True).assign(series_id=code)
        raise ValueError(f"Missing iShares published NAV for {code}")
