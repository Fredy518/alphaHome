"""Global cash and bond benchmarks, policy rates, FX swap snapshots and release dates."""
import asyncio
import csv
import json
from datetime import date, datetime, timedelta
from io import BytesIO, TextIOWrapper
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from bs4 import BeautifulSoup

from alphahome.common.task_system.task_decorator import task_register
from .allocation_markets import CODE, DATE, NUMBER, OPTIONAL_NUMBER, KeyedSeriesTask, yahoo_frame, yahoo_history
from .global_allocation_daily import DailyWindowTask, observations


async def download(url):
    response = await asyncio.to_thread(requests.get, url, timeout=50)
    response.raise_for_status()
    return response.content


class DownloadedSeries(DailyWindowTask):
    primary_keys = ["series_id", "date"]
    schema_def = KeyedSeriesTask.schema_def


@task_register()
class OneMonthTreasuryBill(DownloadedSeries):
    name = "kenfrench_us_bill_monthly_return"
    table_name = "us_bill_monthly_return"
    data_source = "kenfrench"
    description = "Kenneth French资料库的1个月美元国库券月度持有收益（百分数）"
    default_start_date = "19260701"
    smart_lookback_days = 190

    async def fetch_batch(self, params, stop_event=None):
        url = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_CSV.zip"
        with ZipFile(BytesIO(await download(url))) as z, z.open("F-F_Research_Data_Factors.csv") as fp:
            rows = csv.reader(TextIOWrapper(fp, encoding="utf-8-sig"))
            for row in rows:
                if [s.strip() for s in row] == ["","Mkt-RF","SMB","HML","RF"]:
                    break
            values = []
            for row in rows:
                if len(row) != 5 or not row[0].strip().isdigit() or len(row[0].strip()) != 6:
                    break
                values.append((pd.to_datetime(row[0].strip(), format="%Y%m") + pd.offsets.MonthEnd(), float(row[-1])))
        if not values:
            raise ValueError("US RF monthly block missing")
        return observations(pd.DataFrame(values, columns=["observation_date","RF"]), "RF", params).assign(series_id="RF_1M")


@task_register()
class ISharesAllocationBenchmark(DownloadedSeries):
    name = "ishares_allocation_fund_benchmark"
    table_name = "allocation_fund_benchmark"
    data_source = "ishares"
    description = "iShares AGGG美元份额总回报与基金公司披露的彭博全球综合债指数，归一化财富指数"
    default_start_date = "20170101"
    url = "https://www.ishares.com/uk/individual/en/products/291773/ishares-core-global-aggregate-bond-ucits-etf"

    async def fetch_batch(self, params, stop_event=None):
        page = BeautifulSoup(await download(self.url), "html.parser")
        for component in page.select("[componentprops]"):
            j = json.loads(component["componentprops"])
            chart = j.get("containersByNameMap", {}).get("chart", {}).get("dataPointsByNameMap", {})
            if chart.get("benchmarkName", {}).get("value") == "Bloomberg Global Aggregate Bond Index":
                break
        else:
            raise ValueError("iShares Bloomberg Global Aggregate benchmark chart missing")
        if chart["benchmarkCurrencySymbol"]["value"] != "USD" or chart["currencySymbol"]["value"] != "USD":
            raise ValueError("Unexpected benchmark/share-class currency")
        frames = []
        for key, symbol in [("benchmarkData","BLOOMBERG_GLOBAL_AGG_USD"), ("performanceData","AGGG_USD_NAV_RETURN"),
                            ("navData","AGGG_USD_UNIT_NAV")]:
            data = chart[key]
            rows = pd.DataFrame({"observation_date": pd.to_datetime(data["asOfDate"], format="%Y%m%d"), "level": data["value"]})
            frames.append(observations(rows, "level", params, positive=True).assign(series_id=symbol))
        return pd.concat(frames, ignore_index=True)


@task_register()
class CFETSSwapCurve(DownloadedSeries):
    name = "cfets_fx_swap_curve"
    table_name = "fx_swap_curve"
    data_source = "cfets"
    description = "交易中心16:30外汇掉期曲线，原始点数、远端全价、到期日与报价类型"
    default_start_date = "20000101"
    schema_def = {**DownloadedSeries.schema_def, "maturity": DATE, "quote_source": {"type":"TEXT","constraints":"NOT NULL"},
                  "outright": OPTIONAL_NUMBER}

    async def get_batch_list(self, **kwargs):
        window = (await super().get_batch_list(**kwargs))[0]
        return [dict(window, pair=p) for p in ("USD.CNY","EUR.CNY","HKD.CNY","JPY.CNY")]

    async def fetch_batch(self, params, stop_event=None):
        pair = params["pair"]
        url = f"https://www.chinamoney.com.cn/r/cms/www/chinamoney/data/fx/fx-sw-curv-{pair}.json"
        data = json.loads(await download(url))["data"]
        if data["curveType"] != pair or data["time"] != "16:30":
            raise ValueError(f"Unexpected CFETS curve for {pair}")
        day = pd.Timestamp(data["showDateCN"]).date()
        if not pd.Timestamp(params["start_date"]).date() <= day <= pd.Timestamp(params["end_date"]).date():
            return pd.DataFrame()
        values = []
        for quote in data["voArray"]:
            if quote["points"] in (None, "", "---"):
                continue
            outright = quote.get("swapAllPrc")
            values.append((pair+"."+quote["tenor"], day, float(quote["points"]), pd.Timestamp(quote["valueDate"]).date(),
                           quote["source"], None if outright in (None, "", "---") else float(outright)))
        if not values:
            raise ValueError(f"Empty CFETS curve for {pair}")
        return pd.DataFrame(values, columns=["series_id","date","value","maturity","quote_source","outright"])


@task_register()
class BISPolicyRates(DownloadedSeries):
    name = "bis_global_policy_rates"
    table_name = "global_policy_rates"
    data_source = "bis"
    description = "BIS主要央行日频政策利率（%），按参考经济体标识"
    default_start_date = "19450101"
    areas = ("US","XM","JP","GB","CH","CA","AU","CN")

    async def fetch_batch(self, params, stop_event=None):
        url = "https://data.bis.org/static/bulk/WS_CBPOL_csv_col.zip"
        with ZipFile(BytesIO(await download(url))) as archive, archive.open("WS_CBPOL_csv_col.csv") as f:
            reader = csv.reader(TextIOWrapper(f, encoding="utf-8-sig"))
            header = next(reader)
            cols = [(i, s) for i, s in enumerate(header) if len(s)==10 and s[4:5]=="-" and s[7:8]=="-"]
            frames = []
            seen = set()
            for row in reader:
                area = row[header.index("REF_AREA")]
                if row[header.index("FREQ")] != "D" or area not in self.areas:
                    continue
                if area in seen:
                    raise ValueError(f"Multiple BIS daily policy rate series for {area}")
                seen.add(area)
                raw = pd.DataFrame([(d, row[i]) for i,d in cols if row[i] not in ("", "NaN")], columns=["observation_date", "rate"])
                frames.append(observations(raw, "rate", params).assign(series_id=area))
        if seen != set(self.areas):
            raise ValueError(f"Missing BIS policy rates: {set(self.areas)-seen}")
        return pd.concat(frames, ignore_index=True)


@task_register()
class JapaneseTreasuryCurve(DownloadedSeries):
    name = "mofjp_jgb_yield_curve"
    table_name = "jgb_yield_curve"
    data_source = "mofjp"
    description = "日本财务省国债固定期限名义收益率曲线（%）"
    default_start_date = "19740924"

    async def fetch_batch(self, params, stop_event=None):
        base = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/"
        frames = []
        # The historical file can finish at the previous month-end.
        for suffix in ("historical/jgbcme_all.csv","jgbcme.csv"):
            raw = pd.read_csv(BytesIO(await download(base + suffix)), skiprows=1, na_values=["-"], encoding="cp932")
            raw = raw.rename(columns={"Date":"observation_date"}).dropna(subset=["observation_date"])
            raw = raw[raw.observation_date.astype(str).str.fullmatch(r"\d{4}/\d{1,2}/\d{1,2}|\d{1,2}/\d{1,2}/\d{4}")]
            if raw.empty:
                raise ValueError(f"Invalid MOF Japan curve format in {suffix}")
            raw["observation_date"] = pd.to_datetime(raw["observation_date"], format="mixed")
            for tenor in ("1Y","2Y","3Y","4Y","5Y","6Y","7Y","8Y","9Y","10Y","15Y","20Y","25Y","30Y","40Y"):
                frames.append(observations(raw, tenor, params).assign(series_id=tenor))
        return pd.concat(frames, ignore_index=True).drop_duplicates(["series_id","date"], keep="last")


@task_register()
class USHistoricalEmploymentReleaseDates(DownloadedSeries):
    name = "phillyfed_employment_release_dates"
    table_name = "employment_release_dates"
    data_source = "phillyfed"
    description = "BLS就业报告历史发布日期（费城联储存档），按统计月份保存"
    default_start_date = "19650101"
    schema_def = {"series_id": CODE, "date": DATE, "release_date": DATE}

    async def fetch_batch(self, params, stop_event=None):
        url = ("https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/real-time-data/"
               "data-files/documentation/Release_-Dates-Employment_Situation-BLS.xls")
        raw = pd.read_excel(BytesIO(await download(url)), header=None, engine="xlrd")
        records = []
        for row in raw.itertuples(index=False, name=None):
            if not isinstance(row[0], (int,float)) or pd.isna(row[0]):
                continue
            year = int(row[0])
            for month, value in enumerate(row[1:13],1):
                if isinstance(value, datetime) and pd.notna(value):
                    period = (pd.Timestamp(year, month, 1) + pd.offsets.MonthEnd()).date()
                    if period < value.date():
                        records.append(("BLS_EMPLOYMENT", period, value.date()))
        if not records:
            raise ValueError("Missing BLS historical release dates")
        data = pd.DataFrame(records, columns=list(self.schema_def))
        return data[data.date.between(pd.Timestamp(params["start_date"]).date(), pd.Timestamp(params["end_date"]).date())]


@task_register()
class YahooGlobalReference(KeyedSeriesTask):
    name = "yahoo_global_reference_indices"
    table_name = "global_reference_indices"
    data_source = "yahoo"
    description = "ICE美元指数、纳指100价格、标普GSCI现货指数"
    symbols = ("DX-Y.NYB","^NDX","^SPGSCI")
    default_start_date = "19700101"

    async def fetch_batch(self, params, stop_event=None):
        ny = datetime.now(ZoneInfo("America/New_York"))
        cutoff = ny.date() - timedelta(days=1) if ny.hour < 17 else ny.date()
        end = min(pd.Timestamp(params["end_date"]).date(), cutoff).strftime("%Y%m%d")
        symbol, start = params["symbol"], params["start_date"]
        if start > end:
            return pd.DataFrame()
        result = await asyncio.to_thread(yahoo_history, symbol, start, end)
        # Yahoo can append a live quote alongside the dated bar, e.g. DXY is
        # still trading after US equities close. Neither is final for that day.
        session = result["meta"].get("currentTradingPeriod", {}).get("regular", {})
        if session.get("start") and session.get("end"):
            zone = ZoneInfo(result["meta"]["exchangeTimezoneName"])
            if ny.timestamp() < session["end"]:
                session_date = datetime.fromtimestamp(session["start"], zone).date()
                end = min(end, (session_date - timedelta(days=1)).strftime("%Y%m%d"))
        else:
            end = min(end, (ny.date() - timedelta(days=1)).strftime("%Y%m%d"))
        if start > end:
            return pd.DataFrame()
        frame = yahoo_frame(result, start, end, etf=False)
        if frame.empty and (pd.Timestamp(end) - pd.Timestamp(start)).days >= 30:
            raise ValueError(f"No completed daily observations for {symbol}")
        return frame
