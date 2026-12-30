"""Small, explicitly requested vendor samples. Never writes AlphaDB."""

from __future__ import annotations
import argparse
import asyncio
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP
import logging
from pathlib import Path

from alphahome.governance.local import save, snapshot, now, fingerprint
from alphahome.governance.precision import compare_original


def normalized_pairs(pairs, scale, divisor):
    unit = Decimal(1).scaleb(-scale)
    counts = Counter()
    worst = Decimal(0)
    for _, raw, stored, status in pairs:
        if status in {"invalid", "missing_or_null"}:
            counts[status] += 1
            continue
        a, b = Decimal(raw) / divisor, Decimal(stored)
        worst = max(worst, abs(a - b))
        counts[
            "exact"
            if a == b
            else "same_at_db_scale"
            if a.quantize(unit, rounding=ROUND_HALF_UP) == b
            else "review"
        ] += 1
    return dict(divisor=divisor, n=len(pairs), counts=counts, max_abs_error=str(worst))


def comparison(key, series, db, scale, out):
    pairs = [
        (
            str(i),
            str(n),
            str(db.get(i)),
            compare_original(n, db[i], scale)
            if i in db and db[i] is not None
            else "missing_or_null",
        )
        for i, n in series.items()
        if n is not None and Decimal(str(n)).is_finite()
    ]
    save(out / (key + ".json"), pairs)
    return dict(
        samples=len(series),
        distinct_db_keys=len(db),
        finite=len(pairs),
        scale_checks=[
            normalized_pairs(pairs, scale, d)
            for d in ([1, 1000] if key in ("stock", "fund", "index") else [1])
        ],
        comparison=Counter(row[3] for row in pairs),
        shared_digest=fingerprint(pairs),
        raw_extra_decimals=sum(
            Decimal(row[1]) != round(Decimal(row[1]), scale) for row in pairs
        ),
        stored_only=len(db.keys() - series.keys()),
    )


async def sample(out, day):
    from alphahome.common.config_manager import get_tushare_token
    from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI
    from alphahome.fetchers.sources.tinysoft import TinySoftOPIAPI
    from alphahome.fetchers.tasks.stock.tinysoft_stock_minute import (
        TinySoftStockMinuteTask,
    )

    with snapshot() as q:
        q.execute(
            "select count(*) from tushare.stock_adjfactor where trade_date=%s", (day,)
        )
        if not q.fetchone()[0]:
            raise ValueError("select an existing trading day")
    out.mkdir(parents=True, exist_ok=False)
    report = dict(
        at=now(), day=day, meaning="vendor reread sample, not proof of original vintage"
    )
    api = TushareAPI(get_tushare_token())
    for name, field, params in [
        ("adj_factor", "adj_factor", dict(trade_date=day)),
        ("index_basic", "base_point", dict(market="SSE")),
    ]:
        try:
            df = await asyncio.wait_for(
                api.query(
                    name,
                    fields=["ts_code", field],
                    max_pages=2,
                    max_retries=1,
                    **params,
                ),
                90,
            )
            if df is None or df.empty or not df.ts_code.is_unique:
                raise RuntimeError("missing or duplicate source")
            with snapshot() as q:
                if name == "adj_factor":
                    q.execute(
                        "select ts_code,adj_factor from tushare.stock_adjfactor where trade_date=%s",
                        (day,),
                    )
                else:
                    q.execute(
                        "select ts_code,base_point from tushare.index_basic where market='SSE'"
                    )
                report[name] = comparison(
                    name,
                    dict(zip(df.ts_code, df[field])),
                    dict(q),
                    6 if name == "adj_factor" else 2,
                    out,
                )
        except Exception as exc:
            report[name] = dict(blocked=type(exc).__name__)
        save(out / "summary.json", report)
    task = TinySoftStockMinuteTask(db_connection=None)
    provider = task.api
    if not isinstance(provider, TinySoftOPIAPI):
        report["minute"] = "opi_unavailable"
        save(out / "summary.json", report)
        return report
    try:
        for symbol, kind in [
            ("SZ000001", "stock"),
            ("SH510300", "fund"),
            ("SH000300", "index"),
        ]:
            try:
                frame = await asyncio.wait_for(
                    provider.query(
                        stock=symbol,
                        cycle="1m",
                        begin_time="2026-09-14 09:30:00",
                        end_time="2026-09-14 15:00:00",
                        fields=task.fields,
                    ),
                    90,
                )
                if (
                    len(frame) != 240
                    or not frame.StockID.eq(symbol).all()
                    or not frame.date.is_unique
                ):
                    raise RuntimeError("unmatched_panel")
                col = "index_code_raw" if kind == "index" else "tsl_code"
                with snapshot() as q:
                    q.execute(
                        f"select trade_time,amount from tinysoft.{kind}_minute where trade_date='20260914' and {col}=%s",
                        (symbol,),
                    )
                    report[kind] = comparison(
                        kind,
                        dict(zip(map(str, frame.date), frame.amount)),
                        {str(k): v for k, v in q},
                        4,
                        out,
                    )
            except Exception as exc:
                report[kind] = dict(blocked=type(exc).__name__)
            save(out / "summary.json", report)
    finally:
        await provider.close()
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--day", required=True)
    parser.add_argument("--sample-vendors", action="store_true", required=True)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    print(asyncio.run(sample(args.out, args.day)))
