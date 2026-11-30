"""Long-run investment returns, commodity settlements and weekly positioning."""
import asyncio
from datetime import datetime, timedelta
from io import BytesIO
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.wind.edb import fetch_edb
from .allocation_markets import CODE, DATE, KeyedSeriesTask
from .allocation_sources import DownloadedSeries, download
from .global_allocation_daily import observations


@task_register()
class WindGlobalSettlements(KeyedSeriesTask):
    name = "wind_global_edb_benchmarks"
    data_source = "wind"
    table_name = "global_edb_benchmarks"
    default_start_date = "19700101"
    default_concurrent_limit = 1
    symbols = ("M0000271", "S0031525", "S0180945")
    description = "Wind EDB 美元指数、布伦特连续合约结算价、COMEX黄金活跃合约结算价"

    async def fetch_batch(self, params, stop_event=None):
        ny = datetime.now(ZoneInfo("America/New_York"))
        cutoff = ny.date() if ny.hour >= 19 else ny.date() - timedelta(days=1)
        end = min(cutoff.strftime("%Y%m%d"), params["end_date"])
        if params["start_date"] > end:
            return pd.DataFrame()
        return await asyncio.to_thread(fetch_edb, [params["symbol"]], params["start_date"], end)


@task_register()
class CFTCGlobalPositions(KeyedSeriesTask):
    name = "cftc_global_futures_positions"
    data_source = "cftc"
    table_name = "global_futures_positions"
    description = "CFTC期货周持仓，商品管理资金与金融期货资产管理机构长短仓和全市场总持仓"
    default_start_date = "20060101"
    contracts = ("088691", "084691", "085692", "067651", "023391")
    symbols = contracts + ("13874A", "043602", "020601", "099741", "097741")
    smart_lookback_days = 50
    schema_def = {"series_id": CODE, "date": DATE, "market": {"type":"TEXT","constraints":"NOT NULL"},
                  "trader_group": CODE, **{c: {"type": "BIGINT", "constraints": "NOT NULL"}
                  for c in ("open_interest", "long_contracts", "short_contracts")}}

    async def fetch_batch(self, params, stop_event=None):
        code = params["symbol"]
        commodities = code in self.contracts
        group, dataset = ("managed_money","72hh-3qpy") if commodities else ("asset_manager","gpe5-46if")
        long, short = (("m_money_positions_long_all","m_money_positions_short_all") if commodities
                       else ("asset_mgr_positions_long","asset_mgr_positions_short"))
        datefield = "report_date_as_yyyy_mm_dd"
        columns = ["cftc_contract_market_code",datefield,"market_and_exchange_names","open_interest_all",long,short]
        start, end = (pd.Timestamp(params[k]).date().isoformat() for k in ("start_date","end_date"))
        query = {"$select": ",".join(columns), "$where": f"cftc_contract_market_code='{code}' AND {datefield} between '{start}' and '{end}'",
                 "$order": datefield, "$limit": 10000}
        response = await asyncio.to_thread(requests.get, f"https://publicreporting.cftc.gov/resource/{dataset}.json", params=query, timeout=45)
        response.raise_for_status()
        rows = response.json()
        if not rows:
            if (pd.Timestamp(end) - pd.Timestamp(start)).days > 365:
                raise ValueError(f"No CFTC history for {code}")
            return pd.DataFrame()
        df = pd.DataFrame(rows, columns=columns)
        if len(df) >= 10000 or not df.iloc[:,0].eq(code).all() or df.isna().any().any() or df[datefield].duplicated().any():
            raise ValueError(f"Incomplete or ambiguous CFTC response for {code}")
        df.columns = ["series_id","date","market","open_interest","long_contracts","short_contracts"]
        df["date"] = pd.to_datetime(df["date"]).dt.date
        for field in ("open_interest","long_contracts","short_contracts"):
            df[field] = pd.to_numeric(df[field])
            if not ((df[field] >= 0) & (df[field] % 1 == 0)).all():
                raise ValueError(f"Invalid CFTC contracts for {code}")
        return df.assign(trader_group=group)


@task_register()
class NYUAnnualAssetReturns(DownloadedSeries):
    name = "nyu_us_annual_asset_returns"
    table_name = "us_annual_asset_returns"
    data_source = "nyu"
    description = "Damodaran年度美国资产收益（小数），含10年国债和Baa企业债的估算持有回报"
    default_start_date = "19280101"
    smart_lookback_days = 800
    url = "https://pages.stern.nyu.edu/~adamodar/pc/datasets/histretSP.xls"

    async def fetch_batch(self, params, stop_event=None):
        raw = pd.read_excel(BytesIO(await download(self.url)), sheet_name="Returns by year", header=None)
        header = raw.index[raw[0].eq("Year")][0]
        names = raw.iloc[header, :8].astype(str).str.strip().tolist()
        expected = ["Year","S&P 500","US Small cap","3-month T.Bill","US T. Bond","Baa Corporate Bond","Real Estate","Gold"]
        if not all(name.startswith(prefix) for name,prefix in zip(names,expected,strict=True)):
            raise ValueError(f"Unexpected NYU annual return columns: {names}")
        raw = raw.iloc[header+1:, :8].copy()
        years = pd.to_numeric(raw.iloc[:,0], errors="coerce")
        raw = raw.loc[years.between(1928, datetime.now().year)].copy()
        raw["observation_date"] = pd.to_datetime(years[raw.index].astype(int).astype(str)+"-12-31")
        symbols = ("SP500_INCL_DIV","US_SMALL_CAP","TBILL3M_AVERAGE_RATE","UST10Y_EST","BAA_BOND_EST","US_HOME_PRICES","GOLD_USD")
        return pd.concat([observations(raw,i,params).assign(series_id=code) for i,code in enumerate(symbols,1)], ignore_index=True)
