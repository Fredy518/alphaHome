"""Collect TinySoft daily comparisons. Preview by default, append only with --apply."""

import argparse
import asyncio
from datetime import date, timedelta
from decimal import Decimal

import psycopg2
from psycopg2.extras import execute_values

from alphahome.common.config_manager import get_database_url
from scripts.maintenance.reconcile_block_scope import reconcile
from scripts.analysis.tinysoft_cashflow48_probe import (
    _build_opi_api,
    ts_code_to_tinysoft_symbol,
)


async def collect(day, codes):
    api = _build_opi_api()
    rows = {}
    try:
        for start in range(0, len(codes), 150):
            symbols = {
                ts_code_to_tinysoft_symbol(k): k for k in codes[start : start + 150]
            }
            panel = await api.exec(
                api._build_markettable_panel_tsl(
                    stocks=list(symbols),
                    cycle="day",
                    begin_time=day.strftime("%Y%m%d"),
                    end_time=(day + timedelta(days=1)).strftime("%Y%m%d"),
                    fields=None,
                )
            )
            for row in panel.itertuples(index=False):
                if str(row.date)[:10] != day.isoformat():
                    continue
                code = symbols[row.StockID]
                volume = Decimal(str(row.vol))
                if code in rows or volume != int(volume):
                    raise ValueError(f"Duplicate or fractional shares for {code}")
                rows[code] = (day, code, str(row.close), int(volume), str(row.amount))
    finally:
        await api.close()
    if not codes or set(rows) != set(codes):
        raise ValueError(f"Daily coverage {len(rows)}/{len(codes)}")
    return list(rows.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        q.execute(
            "select ts_code from rawdata.stock_daily where trade_date=%s order by ts_code",
            (args.day,),
        )
        codes = [r[0] for r in q.fetchall()]
        db.commit()
        rows = asyncio.run(collect(args.day, codes))
        q.execute(
            "create temp table batch (like features.tinysoft_daily_scope_input including defaults including indexes)"
        )
        execute_values(
            q,
            "insert into batch(trade_date,ts_code,tiny_close,tiny_shares,tiny_yuan) values %s",
            rows,
        )
        q.execute("""insert into features.tinysoft_daily_scope_input
                     select * from batch on conflict (trade_date,ts_code) do nothing""")
        added = q.rowcount
        evidence = asyncio.run(reconcile(q, args.day, args.day))
        q.execute(
            """select count(*) from batch b join features.stock_daily_scope s using(trade_date,ts_code)
                     where s.trade_date=%s
                     and (b.tiny_close,b.tiny_shares,b.tiny_yuan)=(s.tiny_close,s.tiny_shares,s.tiny_yuan)
                     and s.scope_status not in ('review','unobserved')""",
            (args.day,),
        )
        matched = q.fetchone()[0]
        q.execute(
            "select count(*) from rawdata.stock_daily where trade_date=%s", (args.day,)
        )
        if matched != len(rows) or matched != q.fetchone()[0]:
            raise ValueError(
                f"Coverage, revision or attribution mismatch: {matched}/{len(rows)}"
            )
        if not args.apply:
            db.rollback()
        print(
            args.day,
            "verified",
            matched,
            "new",
            added,
            "block evidence",
            evidence,
            "apply",
            args.apply,
        )


if __name__ == "__main__":
    main()
