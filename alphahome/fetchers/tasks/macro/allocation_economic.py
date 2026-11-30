"""Independent risk indicators, exchange sessions and US real-time release values."""
import asyncio
import re
from io import BytesIO
from zipfile import ZipFile
import xml.etree.ElementTree as ET

import numpy as np
import pandas as pd
import requests

from alphahome.common.task_system.task_decorator import task_register
from .allocation_markets import CODE, DATE, NUMBER, OPTIONAL_NUMBER, KeyedSeriesTask
from .global_allocation_daily import observations


@task_register()
class FredGlobalIndicators(KeyedSeriesTask):
    name = "fred_global_economic_indicators"
    table_name = "global_economic_indicators"
    data_source = "fred"
    description = "美国通胀补偿、实际利率、信用债回报/收益率、海外利率、宏观与能源价格"
    symbols = ("T10YIE", "T5YIE", "T5YIFR", "DFII5", "DFII30", "SOFRINDEX",
               "BAMLCC0A0CMTRIV", "BAMLHYH0A0HYM2TRIV", "BAMLC0A0CMEY", "BAMLH0A0HYM2EY",
               "IRLTLT01DEM156N", "IRLTLT01JPM156N", "ECBDFR", "DCOILBRENTEU", "DCOILWTICO",
               "PAYEMS", "UNRATE", "CPIAUCSL", "CPILFESL", "PCEPI", "PCEPILFE", "GDPC1",
               "JPNRGDPEXP", "CLVMNACSCAB1GQDE", "DTWEXBGS", "DEXTAUS")
    default_start_date = "19000101"
    # Include routine macro revisions. Philly Fed vintages are separate.
    smart_lookback_days = 460

    async def fetch_batch(self, params, stop_event=None):
        code = params["symbol"]
        response = await asyncio.to_thread(requests.get, "https://fred.stlouisfed.org/graph/fredgraph.csv",
                                           params={"id": code}, timeout=45)
        response.raise_for_status()
        raw = pd.read_csv(BytesIO(response.content), na_values=["."])
        if raw.empty or code not in raw or not raw[code].notna().any():
            raise ValueError(f"Missing FRED observations for {code}")
        return observations(raw, code, params).assign(series_id=code)


@task_register()
class CboeGlobalRisk(KeyedSeriesTask):
    name = "cboe_global_risk_indices"
    table_name = "global_risk_indices"
    data_source = "cboe"
    description = "Cboe 收盘波动率，含标普9天至6个月期限、黄金、原油及新兴市场"
    symbols = ("VIX", "VIX9D", "VIX3M", "VIX6M", "VVIX", "GVZ", "OVX", "VXEEM")
    default_start_date = "19900101"

    async def fetch_batch(self, params, stop_event=None):
        code = params["symbol"]
        response = await asyncio.to_thread(requests.get, f"https://cdn-api.cboe.com/api/global/us_indices/daily_prices/{code}_History.csv", timeout=45)
        response.raise_for_status()
        raw = pd.read_csv(BytesIO(response.content))
        raw.columns = raw.columns.str.strip().str.upper()
        raw = raw.rename(columns={"DATE": "observation_date"})
        if "CLOSE" not in raw and code in raw:
            raw = raw.rename(columns={code: "CLOSE"})
        if "CLOSE" not in raw or raw.empty:
            raise ValueError(f"Missing Cboe close for {code}")
        return observations(raw, "CLOSE", params, positive=True).assign(series_id=code)


@task_register()
class GlobalExchangeSessions(KeyedSeriesTask):
    name = "calendars_global_exchange_sessions"
    table_name = "global_exchange_sessions"
    data_source = "calendars"
    description = "国际交易所历史计划开收盘与提前收市（UTC，exchange_calendars）"
    default_start_date = "19900101"
    symbols = ("XNYS", "XTKS", "XLON", "XPAR", "XETR", "XHKG", "XTSE", "XASX", "XKRX", "XTAI", "XSES", "XSWX",
               "XSHG", "XBOM", "BVMF")
    schema_def = {"series_id": CODE, "date": DATE,
                  "open_utc": {"type": "TIMESTAMPTZ", "constraints": "NOT NULL"},
                  "close_utc": {"type": "TIMESTAMPTZ", "constraints": "NOT NULL"},
                  "early_close": {"type": "BOOLEAN", "constraints": "NOT NULL"},
                  "timezone": {"type": "VARCHAR(64)", "constraints": "NOT NULL"}}

    async def fetch_batch(self, params, stop_event=None):
        import exchange_calendars as xc
        code = params["symbol"]
        start, end = pd.Timestamp(params["start_date"]), pd.Timestamp(params["end_date"])
        default = xc.get_calendar(code)
        earliest = default.bound_min()
        if earliest is not None:
            start = max(start, earliest)
        if start > end:
            return pd.DataFrame()
        cal = xc.get_calendar(code, start=start, end=end)
        frame = cal.schedule[["open", "close"]].rename(columns={"open":"open_utc", "close":"close_utc"}).copy()
        frame["early_close"] = frame.index.isin(cal.early_closes)
        frame["date"] = frame.index.date
        return frame.assign(series_id=code, timezone=str(cal.tz)).reset_index(drop=True)


def _release_sheet(content):
    # Some official RTDSM workbooks have invalid OOXML document creation dates.
    # Read the worksheet cells directly and retain the original release precision.
    with ZipFile(BytesIO(content)) as archive:
        wb = ET.fromstring(archive.read("xl/workbook.xml"))
        rels = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        sheet = next(s for s in wb.findall(".//{*}sheet") if s.get("name") == "DATA")
        rid = sheet.attrib["{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"]
        target = next(r.get("Target") for r in rels if r.get("Id") == rid)
        member = target.lstrip("/") if target.startswith("/") else "xl/" + target
        xml = ET.fromstring(archive.read(member))
        strings = []
        if "xl/sharedStrings.xml" in archive.namelist():
            strings = ["".join(x.itertext()) for x in ET.fromstring(archive.read("xl/sharedStrings.xml"))]
        rows = []
        for row in xml.findall(".//{*}row"):
            fields = {}
            for cell in row.findall("{*}c"):
                value = cell.findtext("{*}v")
                if cell.get("t") == "s":
                    value = strings[int(value)]
                elif cell.get("t") == "inlineStr":
                    value = "".join(cell.itertext())
                fields[re.sub(r"\d", "", cell.get("r"))] = value
            rows.append([fields.get(k) for k in "ABCDE"])
        return rows


@task_register()
class PhillyMacroReleases(KeyedSeriesTask):
    name = "phillyfed_us_macro_release_values"
    table_name = "us_macro_release_values"
    data_source = "phillyfed"
    description = "费城联储 RTDSM：美国GDP、就业、CPI及核心PCE的初值和后续发布值"
    files = {"EMPLOY": "employ_level", "ROUTPUT": "routput", "PCPI": "pcpi", "PCPIX": "pcpix", "PCONX": "pconx"}
    symbols = tuple(files)
    default_start_date = "19400101"
    schema_def = {"series_id": CODE, "date": DATE, "first_value": NUMBER, "second_value": OPTIONAL_NUMBER,
                  "third_value": OPTIONAL_NUMBER, "latest_value": OPTIONAL_NUMBER,
                  "unit": {"type": "TEXT", "constraints": "NOT NULL"}}

    async def fetch_batch(self, params, stop_event=None):
        code = params["symbol"]
        url = ("https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/real-time-data/"
               f"data-files/xlsx/{self.files[code]}_first_second_third.xlsx")
        response = await asyncio.to_thread(requests.get, url, timeout=45)
        response.raise_for_status()
        rows = _release_sheet(response.content)
        header = next(i for i, row in enumerate(rows) if row[:4] == ["Date", "First", "Second", "Third"])
        if code not in str(rows[0][0]) or not rows[1][0]:
            raise ValueError(f"Wrong Philadelphia Fed workbook for {code}")
        records = []
        for period, *values in rows[header+1:]:
            if not period:
                continue
            match = re.fullmatch(r"(\d{4}):(Q?)(\d{1,2})", str(period))
            if not match:
                continue
            year, quarter, number = match.groups()
            month = int(number) * (3 if quarter else 1)
            date = (pd.Timestamp(int(year), month, 1) + pd.offsets.MonthEnd()).date()
            values = [None if v in (None, "", "#N/A", "N/A", ".") else float(v) for v in values]
            if values[0] is not None:
                records.append((code, date, *values, rows[1][0]))
        if not records:
            raise ValueError(f"No Philadelphia Fed observations for {code}")
        data = pd.DataFrame(records, columns=list(self.schema_def))
        # 'Most recent' revises old periods. Fetch and upsert the full small workbook on SMART.
        if self.update_type != "smart":
            data = data[data.date.between(pd.Timestamp(params["start_date"]).date(), pd.Timestamp(params["end_date"]).date())]
        if data.date.duplicated().any():
            raise ValueError(f"Duplicate Philadelphia Fed periods for {code}")
        return data
