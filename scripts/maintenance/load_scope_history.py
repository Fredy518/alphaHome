"""Append raw observations. Store vendor symbols for reviewed identity changes. Never overwrite."""

import argparse
import gzip
from pathlib import Path
from datetime import date

import psycopg2
from psycopg2.extras import execute_values

from alphahome.common.config_manager import get_database_url
from alphahome.common.stock_identity import MANUAL_ALIAS_ROWS


def load(db, manifest, apply, allow_partial=False):
    lo, hi = map(date.fromisoformat, manifest.stem.split("_"))
    with db, db.cursor() as q:
        q.execute("set local work_mem='192MB';set local lock_timeout='10s'")
        q.execute(
            "select pg_try_advisory_xact_lock(hashtext('tinysoft_scope_history'))"
        )
        if not q.fetchone()[0]:
            raise RuntimeError("history busy")
        q.execute("""create temp table vendor(trade_date date, symbol text, px numeric, vol bigint, amt numeric) on commit drop;
            create temp table aliases(old text primary key,new text) on commit drop""")
        q.execute("select ts_code_old,ts_code_new from rawdata.stock_code_mapping")
        aliases = {**{a: b for a, b, _ in MANUAL_ALIAS_ROWS}, **dict(q.fetchall())}
        execute_values(q, "insert into aliases values %s", list(aliases.items()))
        for name in manifest.read_text(encoding="utf8").splitlines():
            if Path(name).name != name or not name.startswith(manifest.stem + "_"):
                raise ValueError(name)
            with gzip.open(manifest.parent / name, "rb") as f:
                q.copy_expert("copy vendor from stdin csv", f)
        q.execute("analyze vendor")
        q.execute(
            """create temp table matches on commit drop as
            select d.trade_date,d.ts_code,v.px,v.vol,v.amt,v.symbol
            from rawdata.stock_daily d left join aliases a on a.old=d.ts_code
            join vendor v on v.trade_date=d.trade_date and v.symbol=coalesce(a.new,d.ts_code)
            where d.trade_date between %s and %s and v.px>0 and v.vol>=0 and v.amt>=0
            and (a.old is null or v.px=d.close)""",
            (lo, hi),
        )
        matched = q.rowcount
        if not matched:
            raise ValueError(f"no matches {lo}")
        q.execute("create unique index on matches(trade_date,ts_code);analyze matches")
        q.execute(
            """select count(*) from matches m join features.tinysoft_daily_scope_input t using(trade_date,ts_code)
                     where t.trade_date between %s and %s
                     and (m.px,m.vol,m.amt) is distinct from (t.tiny_close,t.tiny_shares,t.tiny_yuan)""",
            (lo, hi),
        )
        conflicts = q.fetchone()[0]
        if conflicts:
            raise ValueError(f"{lo}: {conflicts} changed existing keys")
        q.execute("""create table if not exists features.tinysoft_scope_alias(
            trade_date date,ts_code text,vendor_code text not null,primary key(trade_date,ts_code))""")
        q.execute("""select count(*) from matches m
            join features.tinysoft_scope_alias a using(trade_date,ts_code)
            where a.vendor_code<>m.symbol""")
        if q.fetchone()[0]:
            raise ValueError(f"{lo}: conflicting vendor identity")
        q.execute("""select count(*) from matches m
            join rawdata.stock_daily d using(trade_date,ts_code)
            join rawdata.stock_daily n on n.ts_code=m.symbol and n.trade_date=m.trade_date
            where m.symbol<>m.ts_code and (d.close,d.volume,d.amount)
               is distinct from (n.close,n.volume,n.amount)""")
        if q.fetchone()[0]:
            raise ValueError(f"{lo}: overlapping codes have different quotes")
        q.execute(
            "select count(*) from rawdata.stock_daily where trade_date between %s and %s",
            (lo, hi),
        )
        total = q.fetchone()[0]
        if apply and matched != total and not allow_partial:
            raise ValueError(
                f"{lo}: {matched}/{total} matches. Inspect gaps before --allow-partial"
            )
        q.execute("""insert into features.tinysoft_daily_scope_input(trade_date,ts_code,tiny_close,tiny_shares,tiny_yuan)
                     select trade_date,ts_code,px,vol,amt from matches order by 1,2 on conflict do nothing""")
        added = q.rowcount
        q.execute("""insert into features.tinysoft_scope_alias select trade_date,ts_code,symbol from matches
                     where symbol<>ts_code on conflict do nothing""")
        mapped = q.rowcount
        if not apply:
            db.rollback()
    print(
        lo,
        "base",
        total,
        "matched",
        matched,
        "added",
        added,
        "mapped",
        mapped,
        "apply",
        apply,
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--allow-partial", action="store_true")
    opts = parser.parse_args()
    db = psycopg2.connect(get_database_url())
    try:
        done = set()
        while True:
            todo = sorted(set(opts.root.glob("*.lst")) - done, reverse=True)
            if not todo:
                break
            path = todo[0]
            load(db, path, opts.apply, opts.allow_partial)
            done.add(path)
    finally:
        db.close()
