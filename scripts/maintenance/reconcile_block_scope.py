"""Recheck Beijing block-trade discrepancies without collapsing same-broker executions."""

import argparse
import asyncio
from datetime import date
from decimal import Decimal
import json

import psycopg2

from alphahome.common.config_manager import get_database_url, get_tushare_token
from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI


def matched(prints, shares, yuan):
    if not prints:
        return False
    volume = sum(Decimal(str(p["vol"])) * 10000 for p in prints)
    amount = sum(
        Decimal(str(p["vol"])) * Decimal(str(p["price"])) * 10000 for p in prints
    )
    if (
        volume > 0
        and volume == abs(shares)
        and abs(amount - abs(yuan)) <= 1
        and shares * yuan > 0
    ):
        return volume, amount
    return False


async def reconcile(q, lo, hi):
    q.execute(
        """select trade_date,ts_code,delta_shares,delta_yuan
                 from features.stock_daily_scope where trade_date between %s and %s
                 and scope_status='review' and right(ts_code,3)='.BJ'
                 and delta_shares<>0 and close=tiny_close order by 1,2""",
        (lo, hi),
    )
    rows = q.fetchall()
    if not rows:
        return 0
    api = TushareAPI(get_tushare_token())
    added = 0
    for day, code, vol, amt in rows:
        ds = day.strftime("%Y%m%d")
        data = await api.query(
            "block_trade",
            ts_code=code,
            trade_date=ds,
            fields="ts_code,trade_date,price,vol,amount,buyer,seller",
            limit=1000,
            max_retries=2,
        )
        if (
            data.empty
            or not (data.ts_code.eq(code) & data.trade_date.astype(str).eq(ds)).all()
        ):
            continue
        prints = data.to_dict("records")
        result = matched(prints, vol, amt)
        if result:
            q.execute(
                """insert into features.block_trade_scope_evidence
                         (trade_date,ts_code,shares,yuan,prints) values (%s,%s,%s,%s,%s)
                         on conflict do nothing""",
                (day, code, *result, json.dumps(prints, allow_nan=False)),
            )
            added += q.rowcount
    return added


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lo", type=date.fromisoformat)
    parser.add_argument("hi", type=date.fromisoformat)
    parser.add_argument("--apply", action="store_true")
    opts = parser.parse_args()
    with psycopg2.connect(get_database_url()) as db, db.cursor() as cur:
        print("matched", asyncio.run(reconcile(cur, opts.lo, opts.hi)))
        if not opts.apply:
            db.rollback()
