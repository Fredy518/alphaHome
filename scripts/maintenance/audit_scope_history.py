"""Read-only reconciliation of the entire historical comparison, by year and exchange."""

import argparse
from pathlib import Path

import psycopg2

from alphahome.common.config_manager import get_database_url


def audit(lo, hi, root):
    root.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        q.execute(
            "set local work_mem='160MB'; set local max_parallel_workers_per_gather=2"
        )
        q.execute(
            "select min(trade_date),max(trade_date),count(*) from rawdata.stock_daily where trade_date between %s and %s",
            (lo, hi),
        )
        print("base", q.fetchone(), flush=True)
        sql = q.mogrify(
            """select extract(year from s.trade_date)::int yr,right(s.ts_code,2) exchange,
            s.scope_status,count(*) n,count(*) filter(where a.ts_code is not null) mapped,
            count(*) filter(where native.ts_code is not null) overlap,
            count(*) filter(where s.tiny_close<>s.close) price_diff,
            count(*) filter(where s.delta_shares<0) negative,
            count(*) filter(where s.scope_status='after_close_implied' and
              (s.delta_shares<=0 or abs(s.delta_shares*s.close-s.delta_yuan)>1)) broken_after,
            count(*) filter(where s.scope_status in ('block_matched','block_in_tushare_only')
              and (abs(s.delta_shares)<>s.block_shares or abs(abs(s.delta_yuan)-s.block_yuan)>1)) broken_block,
            min(s.trade_date) first_day,max(s.trade_date) last_day,min(s.ts_code) example
            from features.stock_daily_scope s
            left join features.tinysoft_scope_alias a using(trade_date,ts_code)
            left join features.tinysoft_daily_scope_input native
            on native.ts_code=a.vendor_code and native.trade_date=a.trade_date
            where s.trade_date between %s and %s group by 1,2,3 order by 1,2,3""",
            (lo, hi),
        ).decode()
        with (root / f"coverage_{lo}_{hi}.csv").open(
            "w", encoding="utf8", newline=""
        ) as f:
            q.copy_expert("copy (" + sql + ") to stdout csv header", f)
        print("complete", lo, hi, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start")
    parser.add_argument("end")
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    audit(args.start, args.end, args.out)
