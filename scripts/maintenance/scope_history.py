"""Fetch exact-symbol TinySoft day panels. Atomic, resumable cache per year and symbol batch."""

import argparse
import asyncio
import hashlib
from datetime import date
from pathlib import Path

import psycopg2

from alphahome.common.stock_identity import MANUAL_ALIAS_ROWS
from alphahome.common.config_manager import get_database_url
from scripts.analysis.tinysoft_cashflow48_probe import (
    _build_opi_api,
    ts_code_to_tinysoft_symbol,
)


async def fetch(start, end, root, workers):
    root.mkdir(exist_ok=True, parents=True)
    api = _build_opi_api()
    sem = asyncio.Semaphore(workers)

    async def batch(lo, hi, codes):
        symbols = {ts_code_to_tinysoft_symbol(k): k for k in codes}
        key = hashlib.sha256(",".join(codes).encode()).hexdigest()[:16]
        path = root / f"{lo}_{hi}_{key}.csv.gz"
        if path.exists():
            return path
        async with sem:
            panel = await api.exec(
                api._build_markettable_panel_tsl(
                    stocks=list(symbols),
                    cycle="day",
                    begin_time=lo.strftime("%Y%m%d"),
                    end_time=hi.strftime("%Y%m%d"),
                    fields=["date", "StockID", "close", "vol", "amount"],
                )
            )
            if panel.empty:
                print("empty", lo, codes[:2], flush=True)
                return None
            panel["ts_code"] = panel.StockID.map(symbols)
            panel = panel[["date", "ts_code", "close", "vol", "amount"]].copy()
            panel["date"] = panel.date.astype(str).str[:10]
            if panel.isna().any().any() or panel.duplicated(["date", "ts_code"]).any():
                raise ValueError(f"invalid panel {path}")
            if (
                not panel.date.between(str(lo), str(hi)).all()
                or not panel.vol.mod(1).eq(0).all()
            ):
                raise ValueError(f"invalid units/date {path}")
            panel.vol = panel.vol.astype("int64")
            tmp = path.with_suffix(".part")
            panel.to_csv(
                tmp,
                index=False,
                header=False,
                compression={"method": "gzip", "compresslevel": 1},
            )
            tmp.replace(path)
            print(lo, codes[0], len(panel), flush=True)
            return path

    try:
        with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
            for year in range(end.year, start.year - 1, -1):
                lo, hi = max(start, date(year, 1, 1)), min(end, date(year, 12, 31))
                q.execute(
                    "select distinct ts_code from rawdata.stock_daily where trade_date between %s and %s order by 1",
                    (lo, hi),
                )
                codes = [r[0] for r in q.fetchall()]
                q.execute(
                    "select ts_code_old, ts_code_new from rawdata.stock_code_mapping"
                )
                aliases = {
                    **{a: b for a, b, _ in MANUAL_ALIAS_ROWS},
                    **dict(q.fetchall()),
                }
                codes = sorted({aliases.get(k, k) for k in codes})
                db.commit()
                if not codes:
                    raise ValueError(f"no base {lo}")
                paths = await asyncio.gather(
                    *(
                        batch(lo, hi, codes[j : j + 120])
                        for j in range(0, len(codes), 120)
                    )
                )
                manifest = root / f"{lo}_{hi}.lst"
                tmp = manifest.with_suffix(".tmp")
                tmp.write_text(
                    "".join(p.name + "\n" for p in paths if p), encoding="utf8"
                )
                tmp.replace(manifest)
    finally:
        await api.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", type=date.fromisoformat)
    parser.add_argument("end", type=date.fromisoformat)
    parser.add_argument("root", type=Path)
    parser.add_argument("--workers", type=int, choices=[1, 2, 3], default=2)
    args = parser.parse_args()
    asyncio.run(fetch(args.start, args.end, args.root, args.workers))
