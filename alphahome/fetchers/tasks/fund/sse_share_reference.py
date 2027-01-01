"""Dated SSE exports to recover a missing Shanghai market in a SMART batch."""

import asyncio
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
from uuid import uuid4

import pandas as pd
import requests

from .szse_share_reference import normalize_share_rows


REPORTS = {
    "etfvolumn": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L",
    "tcuvolumn": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_JYXJJ_SEARCH_L",
}


def load_sse_reference(day, root=None):
    """Both ETF and money-market tables are in 10,000 units."""
    root = root or Path.home() / ".alphahome" / "fund_share_exchange_evidence"
    folder = root / day.isoformat() / uuid4().hex
    folder.mkdir(parents=True)
    manifest, values = {}, {}
    for name, sql_id in REPORTS.items():
        params = {"isPagination": "true", "pageHelp.pageSize": 1500, "pageHelp.pageNo": 1,
                  "pageHelp.beginPage": 1, "pageHelp.cacheSize": 1, "pageHelp.endPage": 1,
                  "sqlId": sql_id, "STAT_DATE": day.isoformat()}
        url = "https://query.sse.com.cn/commonQuery.do"
        ref = f"https://www.sse.com.cn/market/funddata/volumn/{name}/"
        response = requests.get(url, params=params, headers={"Referer": ref}, timeout=(5, 25))
        response.raise_for_status()
        body = response.content
        (folder / (name + ".json")).write_bytes(body)
        manifest[name] = dict(url=url, params=params, sha256=sha256(body).hexdigest())
        report = json.loads(body)
        rows = report["result"]
        if report.get("actionErrors") or not rows or len(rows) != report["pageHelp"]["total"]:
            raise ValueError("fund_share_sse_incomplete_report")
        for row in rows:
            if row["STAT_DATE"] != day.isoformat() or not re.fullmatch(r"\d{6}", row["SEC_CODE"]):
                raise ValueError("fund_share_sse_date_or_code")
            code, amount = row["SEC_CODE"] + ".SH", Decimal(row["TOT_VOL"])
            # Validate explicit zeroes against liquidation evidence before use.
            if (code in values or not amount.is_finite() or amount < 0
                    or amount != amount.quantize(Decimal("0.01"))):
                raise ValueError("fund_share_sse_duplicate_or_amount")
            values[code] = amount
    (folder / "sources.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return values, folder


async def complete_sse_market(task, frame, end):
    day = end.date()
    if frame.empty or not 0 <= (date.today() - day).days <= 7:
        return frame
    codes = frame.loc[frame.trade_date == end, "ts_code"]
    # 508xxx REITs arrive separately. They cannot certify the ETF/monetary reports.
    reits = codes.str.fullmatch(r"508\d{3}\.SH")
    if not codes.str.fullmatch(r"15\d{4}\.SZ").any() or (codes.str.endswith(".SH") & ~reits).any():
        return frame
    values, folder = await asyncio.to_thread(load_sse_reference, day)
    zeroes = sorted(code for code, amount in values.items() if amount == 0)
    if zeroes:
        # Only retain an exchange-reported zero for a confirmed termination.
        # A missing observation never produces a synthetic zero.
        closed = await task.db.fetch("""
            SELECT b.ts_code FROM tushare.fund_basic b
             WHERE b.ts_code = ANY($1::text[]) AND b.status = 'D'
               AND b.due_date <= $2 AND b.due_date <= b.delist_date
               AND b.delist_date <= CURRENT_DATE
               AND NOT EXISTS (SELECT 1 FROM rawdata.fund_daily d
                                WHERE d.ts_code=b.ts_code
                                  AND d.trade_date BETWEEN b.due_date AND $2)
        """, zeroes, day)
        if {row[0] for row in closed} != set(zeroes):
            raise ValueError("fund_share_sse_unverified_zero")
    existing = await task.db.fetch("""
        SELECT ts_code, fd_share FROM rawdata.fund_share
        WHERE trade_date = $1 AND right(ts_code, 3) = '.SH'
          AND ts_code !~ '^508[0-9]{3}[.]SH$'
    """, day)
    if any(values.get(code) != amount or code not in values for code, amount in existing):
        raise ValueError("fund_share_sse_stored_value_conflict")
    expected = await task.db.fetch("""
        SELECT s.ts_code FROM rawdata.fund_share s
        JOIN rawdata.fund_daily d ON d.ts_code = s.ts_code AND d.trade_date = $1
        WHERE s.trade_date = (SELECT max(cal_date) FROM rawdata.others_calendar
                              WHERE exchange='SSE' AND is_open=1 AND cal_date < $1)
          AND right(s.ts_code, 3) = '.SH' AND s.fd_share > 0
          AND s.ts_code !~ '^508[0-9]{3}[.]SH$'
    """, day)
    if not expected or any(code not in values or values[code] <= 0 for code, in expected):
        raise ValueError("fund_share_sse_previous_active_missing")
    supplemental = pd.DataFrame([(code, end, amount) for code, amount in values.items()],
                                columns=["ts_code", "trade_date", "fd_share"])
    result = normalize_share_rows(pd.concat([frame, supplemental], ignore_index=True))
    result.attrs.update(frame.attrs)
    result.attrs["sse_exchange_rows"] = len(values)
    if zeroes:
        result.attrs["sse_terminated_zeroes"] = zeroes
    task.logger.info("fund_share %s 沪市整日未到，按上交所两张报表补齐 %d 条，原件 %s",
                     day, len(values), folder)
    return result
