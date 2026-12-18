"""Keep unpaired keys and unexplained daily comparisons available for investigation."""

from pathlib import Path
import argparse
import psycopg2
from alphahome.common.config_manager import get_database_url


def export(root, end):
    root.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        q.execute("set local work_mem='160MB'")
        sql = q.mogrify(
            """select trade_date,ts_code,scope_status,close,tiny_close,tushare_shares,tiny_shares,
                 tushare_yuan,tiny_yuan,delta_shares,delta_yuan,block_shares,block_yuan
                 from features.stock_daily_scope
                 where trade_date<=%s and scope_status in ('unobserved','review')
                 order by trade_date,ts_code""",
            (end,),
        ).decode()
        dest = root / "exceptions.csv"
        temp = dest.with_suffix(".tmp")
        with temp.open("w", encoding="utf8", newline="") as f:
            q.copy_expert("copy (" + sql + ") to stdout csv header", f)
        temp.replace(dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("end")
    args = parser.parse_args()
    export(args.out, args.end)
