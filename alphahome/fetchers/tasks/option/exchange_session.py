"""Exchange observations for the latest full session when the vendor has no day.

Never infer exposures from prices or use an undated "latest" response. Preserve
the exact exchange reports outside the database for source reconciliation.
"""
import asyncio
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
from uuid import uuid4

import pandas as pd
import requests


SSE = "https://query.sse.com.cn/"
SZSE = "https://www.szse.cn/api/report/ShowReport"
CP = {"C": "认购", "P": "认沽"}


def _require(condition, detail):
    if not condition:
        raise ValueError("option_exchange_" + detail)


def _reports(kind, day, root):
    """Use the same public queries as the two exchange report pages."""
    iso = day.isoformat()
    compact = day.strftime("%Y%m%d")
    risk = kind == "opt_factor"
    _require(risk or kind == "opt_oi_org", "unsupported")
    folder = root / compact / (kind + "_" + uuid4().hex)
    folder.mkdir(parents=True)
    manifest = {}

    def get(name, url, ref, **params):
        response = requests.get(url, params=params, headers={"Referer": ref}, timeout=(5, 25))
        response.raise_for_status()
        body = response.content
        (folder / name).write_bytes(body)
        manifest[name] = dict(url=url, params=params, sha256=sha256(body).hexdigest())
        return body if name.endswith(".xlsx") else json.loads(body)

    sh_ref = "https://www.sse.com.cn/assortment/options/"
    sz_ref = "https://www.szse.cn/option/quotation/"
    if risk:
        sh = get("sse.json", SSE + "commonQuery.do", sh_ref + "risk/",
                 isPagination="false", sqlId="SSE_ZQPZ_YSP_GGQQZSXT_YSHQ_QQFXZB_DATE_L",
                 trade_date=compact, contractSymbol="")
        ref = sz_ref + "delay/risk/index.html"
        params = dict(CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=iso)
        sz, = get("szse.json", SZSE + "/data", ref, SHOWTYPE="JSON", **params)
        sheet = get("szse.xlsx", SZSE, ref, SHOWTYPE="xlsx", **params)
        data = _greeks(day, sh["result"], sz, sheet)
    else:
        sh = get("sse.json", SSE + "security/warrant/queryFormalOverviewPositionData.do",
                 sh_ref + "disclo/tradeinfo/", tradeDate=compact)
        sz, = get("szse.json", SZSE + "/data", sz_ref + "statistical/ranking/interestrank/index.html",
                  SHOWTYPE="JSON", CATALOGID="qqccpmtj1_online", TABKEY="tab1",
                  txtSearchDate=iso, jy="qqcc_online")
        data = _positions(day, sh["result"], sz)
    (folder / "sources.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return data, folder


def _greeks(day, sh, sz, sheet):
    iso = day.isoformat()
    meta = sz["metadata"]
    _require(sh and meta["subname"] == iso and sz["data"], "risk_date")
    # The XLSX has no date column. Bind it to the dated JSON and its full first
    # page, count and order. The complete contract set is checked against quotes.
    table = pd.read_excel(BytesIO(sheet), dtype=str, keep_default_na=False, engine="openpyxl")
    _require(list(table) == ["序号", "合约编码", "合约代码", "合约简称",
                             "Delta", "Theta", "Gamma", "Vega", "Rho"], "risk_columns")
    fields = "rowid hybm hydm hyjc delta theta gamma vega rho".split()
    reference = [[r[k] for k in fields] for r in sz["data"]]
    _require(len(table) == meta["recordcount"] and
             table.head(len(reference)).values.tolist() == reference, "risk_export")
    rows = []
    for r in sh:
        _require(r["TRADE_DATE"] == iso, "risk_date")
        rows.append((r["SECURITY_ID"] + ".SH", r["CONTRACT_SYMBOL"], r["SECURITY_ID"],
                     r["CONTRACT_ID"], r["CONTRACT_TYPE"], r["DELTA_VALUE"], r["GAMMA_VALUE"],
                     r["THETA_VALUE"], r["VEGA_VALUE"], r["RHO_VALUE"]))
    for i, row in enumerate(table.itertuples(index=False, name=None), 1):
        number, code, symbol, name, delta, theta, gamma, vega, rho = row
        _require(int(number) == i, "risk_order")
        rows.append((code + ".SZ", name, code, symbol, CP[symbol[6]], delta, gamma, theta, vega, rho))
    for _, name, code, symbol, side, *numbers in rows:
        _require(re.fullmatch(r"\d{8}", code) and CP.get(symbol[6]) == side and side[1] in name,
                 "risk_contract")
        delta, gamma, _, vega, _ = map(Decimal, numbers)
        _require(all(Decimal(v).is_finite() for v in numbers) and
                 -1 <= delta <= 1 and gamma >= 0 and vega >= 0, "risk_values")
    return pd.DataFrame(rows, columns="ts_code contract_name contract_id symbol call_put delta gamma theta vega rho".split())


def _positions(day, sh, sz):
    iso = day.isoformat()
    _require(len(sh) == 3 and sz["metadata"]["subname"].endswith(iso)
             and len(sz["data"]) == 15, "position_date_or_coverage")
    rows = []

    def add(code, name, market, side, member, rank, total, volume):
        total, volume = (int(v.replace(",", "")) for v in (total, volume))
        _require(member.strip() and total >= volume > 0, "position_amount")
        ratio = (Decimal(volume) * 100 / total).quantize(Decimal(".0001"), rounding=ROUND_HALF_UP)
        rows.append((code, name, market, side, member, int(rank), total, volume, ratio))

    for group in sh:
        for r in group:
            _require(r["TRADE_DATE"] == iso, "position_date")
            add(None, r["UNDERLYING_SYMBOL"], "SSE", CP[r["CALL_OR_PUT"]], r["MEMBER_ABBR"],
                r["MEMBER_RANK"], r["HOLD_QUANTITY"], r["MEMBER_HOLD"])
    for r in sz["data"]:
        for n, side in (("1", "认购"), ("2", "认沽")):
            match = re.fullmatch(r"(.+)\((\d{6})\)", r["bdzqjc" + n])
            _require(match, "position_underlying")
            add("OP" + match[2] + ".SZ", match[1], "SZSE", side, r["hyjc" + n],
                r["hymc" + n], r["bdzqccsl" + n], r["hyzccsl" + n])
    return pd.DataFrame(rows, columns=("ts_code underlying_name exchange call_put org_name "
                                      "rank_no total_hold_vol hold_vol vol_ratio").split())


async def _check_positions(db, day, frame):
    # The SSE report supplies names only. Refuse new or ambiguous mappings.
    names = await db.fetch("""
        SELECT DISTINCT underlying_name, ts_code FROM rawdata.option_oi_org
        WHERE exchange='SSE' AND trade_date < $1::date AND trade_date >= $1::date - 60
    """, day)
    sh = frame.exchange == "SSE"
    for name in frame.loc[sh, "underlying_name"].unique():
        codes = {code for label, code in names if label == name}
        _require(len(codes) == 1, "position_mapping")
        frame.loc[sh & (frame.underlying_name == name), "ts_code"] = codes.pop()
    for market in ("SSE", "SZSE"):
        rows = frame[frame.exchange == market]
        _require(len(rows) == 30 and rows.ts_code.nunique() == 3, "position_market")
        for _, part in rows.groupby("ts_code"):
            _require(set(part.call_put) == set(CP.values()) and part.underlying_name.nunique() == 1,
                     "position_side")
            for _, group in part.groupby("call_put"):
                volumes = group.sort_values("rank_no").hold_vol
                _require(sorted(group.rank_no) == [1, 2, 3, 4, 5] and group.org_name.nunique() == 5
                         and group.total_hold_vol.nunique() == 1 and volumes.is_monotonic_decreasing
                         and volumes.sum() <= group.total_hold_vol.iloc[0], "position_rank")


async def exchange_day(task, session, *, root=None):
    day = pd.Timestamp(session).date()
    root = root or Path.home() / ".alphahome" / "option_exchange_evidence"
    frame, folder = await asyncio.to_thread(_reports, task.api_name, day, root)
    if task.api_name == "opt_factor":
        quotes = await task.db.fetch("""
            SELECT d.ts_code, b.maturity_date IS NOT DISTINCT FROM d.trade_date
            FROM rawdata.option_daily d LEFT JOIN rawdata.option_basic b USING(ts_code)
            WHERE d.trade_date=$1 AND d.exchange IN ('SSE','SZSE')
        """, day)
        required = {code for code, expired in quotes if not expired}
        observed = set(frame.ts_code)
        _require(required and required <= observed <= {code for code, _ in quotes}
                 and {c[-2:] for c in observed} == {"SH", "SZ"}, "risk_quote_coverage")
    else:
        await _check_positions(task.db, day, frame)
    frame["trade_date"] = pd.Timestamp(day)
    data = task.validate_payload(frame[task.fields].copy())
    # A late provider cannot authorize a conflicting replacement of a stored day.
    old = await task.db.fetch(
        f"SELECT {', '.join(task.fields)} FROM {task.get_full_table_name()} WHERE trade_date=$1", day,
    )
    if old:
        def canonical(row):
            return tuple(pd.Timestamp(value).date() if field == "trade_date"
                         else Decimal(str(value)) if task.schema_def[field]["type"].startswith("NUMERIC")
                         else value for field, value in zip(task.fields, row))
        received = {canonical(row) for row in data.itertuples(index=False, name=None)}
        _require(all(canonical(row) in received for row in old), "stored_value_conflict")
    task.logger.info("%s %s 原接口整日未到，使用沪深交易所核验记录 %d 条，原件 %s",
                     task.api_name, session, len(data), folder)
    return data


async def complete_latest(task, days, frame):
    """Only repair an absent last session. Partial, wrong or older days still fail."""
    if (not days or days[-1] != task.sessions[-1]
            or task.api_name not in {"opt_factor", "opt_oi_org"}
            or not 0 <= (date.today() - pd.Timestamp(days[-1]).date()).days <= 7):
        return frame
    empty = frame is None or frame.empty
    if not empty:
        if set(frame) != set(task.fields):
            return frame
        seen = set(frame.trade_date.dt.strftime("%Y%m%d"))
        if seen != set(days[:-1]):
            return frame
    elif len(days) != 1:
        return frame
    latest = await exchange_day(task, days[-1])
    return latest if empty else pd.concat([frame, latest], ignore_index=True)
