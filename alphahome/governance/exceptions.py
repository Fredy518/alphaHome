"""Explain member differences. A vendor gap must never become a synthetic price or NAV."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
import asyncio
import json
from pathlib import Path
from .local import now, read, save, snapshot, fingerprint
from .vault import get, put


def securities(q, day):
    """Compare the same day's three sets after effective exchange code changes."""
    q.execute(
        """select distinct coalesce(m.ts_code_new,b.ts_code)
        from tushare.stock_basic b left join tushare.stock_code_mapping m
        on m.ts_code_old=b.ts_code and m.switch_date<=%s
        where b.exchange in ('SSE','BSE','SZSE') and b.list_date<=%s
        and (b.delist_date is null or b.delist_date>%s)""",
        (day, day, day),
    )
    listed = {r[0] for r in q}
    q.execute("select ts_code from tushare.stock_adjfactor where trade_date=%s", (day,))
    factors = {r[0] for r in q}
    q.execute("select ts_code from tushare.stock_daily where trade_date=%s", (day,))
    prices = {r[0] for r in q}
    return dict(
        listed=len(listed),
        quoted=len(prices),
        adjusted=len(factors),
        no_factor=sorted(listed - factors),
        unexpected=sorted((prices | factors) - listed),
        missing=sorted(listed - prices),
        universe=fingerprint(sorted(listed)),
    )


def all_day(event, day):
    try:
        start = date.fromisoformat(event["suspend_start_date"][:10])
        end = event.get("suspend_end_date")
        end = date.fromisoformat(end[:10]) if end else None
        if event.get("source_table_id") != 127 or start > day:
            return False
        if start == day and time.fromisoformat(event["suspend_start_time"]) > time(
            9, 30
        ):
            return False
        if end is None:
            return event.get("suspend_term") == "连续停牌"
        return end > day or (
            end == day and time.fromisoformat(event["suspend_end_time"]) >= time(15)
        )
    except (KeyError, ValueError, TypeError):
        return False


async def _read_events(codes, day):
    from alphahome.fetchers.tasks.stock.tinysoft_stock_suspend import (
        TinySoftStockSuspendTask,
        ts_code_to_tinysoft_symbol,
    )
    from scripts.analysis.tinysoft_cashflow48_probe import _build_opi_api

    task = TinySoftStockSuspendTask(db_connection=object(), api=_build_opi_api())
    params = dict(
        symbol_pairs=[
            dict(ts_code=c, stock=ts_code_to_tinysoft_symbol(c)) for c in codes
        ],
        start_date=(day - timedelta(days=370)).strftime("%Y%m%d"),
        end_date=day.strftime("%Y%m%d"),
        skip_failed_symbols=False,
    )
    try:
        frame = task.process_data(await task.fetch_batch(params), **params)
        return json.loads(
            frame.to_json(orient="records", date_format="iso", force_ascii=False)
        )
    finally:
        await task._close_api_resource()


def _explain(item, day, universe):
    if (
        item["day"] != str(day)
        or item["universe"] != universe
        or item["source"] != "tinysoft.127"
    ):
        raise ValueError("wrong_universe")
    checked = datetime.fromisoformat(item["checked"])
    if checked.tzinfo is None or checked.date() < day or checked > now():
        raise ValueError("wrong_receipt_time")
    selected = set(universe["missing"])
    if any(r["ts_code"] not in selected for r in item["rows"]):
        raise ValueError("wrong_suspension_key")
    valid = {r["ts_code"] for r in item["rows"] if all_day(r, day)}
    return sorted(selected - valid)


def capture_halts(root, day):
    """Preopen read only. Never call task.execute or load all stocks from a missing partition."""
    path = Path(root) / "halts"
    receipt = path / (str(day) + ".json")
    with snapshot() as q:
        universe = securities(q, day)
    codes = universe["missing"]
    if (
        not universe["listed"]
        or universe["no_factor"]
        or universe["unexpected"]
        or len(codes) > 64
    ):
        raise ValueError("unknown_equity_base")
    if receipt.is_file():
        digest = read(receipt)["proof"]
        stored = get(path, digest)
        if stored["universe"] == universe and not _explain(stored, day, universe):
            return dict(state="reused", count=len(codes), proof=digest)

    async def fetch():
        return await asyncio.wait_for(_read_events(codes, day), 120)

    rows = asyncio.run(fetch()) if codes else []
    item = dict(
        day=str(day),
        universe=universe,
        rows=rows,
        source="tinysoft.127",
        checked=now().isoformat(),
    )
    missing = _explain(item, day, universe)
    key = put(path, item)
    result = dict(
        state="blocked" if missing else "verified",
        count=len(codes),
        proof=key,
        missing=missing,
    )
    save(receipt, result)
    return result


def check_halts(q, root, day):
    actual = securities(q, day)
    path = Path(root) / "halts"
    proof = None
    missing = actual["missing"]
    if missing and (path / (str(day) + ".json")).exists():
        proof = read(path / (str(day) + ".json"))["proof"]
        item = get(path, proof)
        if item["universe"] == actual:
            missing = _explain(item, day, actual)
    return dict(
        known_universe=bool(actual["listed"])
        and not actual["unexpected"]
        and not actual["no_factor"],
        no_unexplained_absences=not missing,
    ), dict(**actual, unexplained=missing, proof=proof)


def classify_funds(q, day, codes):
    """Triage, never an exemption from missing-key checks. Use only earlier disclosures."""
    if not codes:
        return []
    q.execute(
        """select a.ts_code, b.name, count(n.ts_code),
               count(n.ts_code) filter(where n.ann_date>n.nav_date), max(n.nav_date)
           from unnest(%s::text[]) a(ts_code)
           left join tushare.fund_basic b using(ts_code)
           left join tushare.fund_nav n on n.ts_code=a.ts_code
             and n.nav_date between %s::date-31 and %s::date-1 and n.ann_date<=%s
           group by a.ts_code,b.name order by 1""",
        (codes, day, day, day),
    )
    result = []
    for code, name, count, lagged, last in q:
        reason = (
            "定期开放待核"
            if "定开" in (name or "")
            else (
                "历史披露滞后"
                if count >= 5 and lagged == count
                else "跨境披露待核" if "QDII" in (name or "").upper() else "未解释"
            )
        )
        result.append(
            dict(
                code=code,
                name=name,
                reason=reason,
                prior=count,
                announced_later=lagged,
                last=last,
            )
        )
    if sorted(codes) != [r["code"] for r in result]:
        raise ValueError("fund_audit_scope")
    return result
