"""Validate disjoint block_trade windows and migrate under a pinned preview hash."""

import argparse
import gzip
import hashlib
from pathlib import Path

import psycopg2
from alphahome.common.config_manager import get_database_url
from alphahome.common.stock_identity import MANUAL_ALIAS_ROWS


def migrate(root, approved):
    files = sorted(root.glob("*.csv.gz"))
    if not files or any(a.name[11:21] >= b.name[:10] for a, b in zip(files, files[1:])):
        raise ValueError("missing or overlapping windows")
    digest = hashlib.sha256(Path(__file__).read_bytes())
    sql = (
        Path(__file__)
        .with_name("financial_market_scopes.sql")
        .read_text(encoding="utf8")
    )
    scope = sql[
        sql.index("CREATE OR REPLACE VIEW features.stock_daily_scope AS") : sql.index(
            "FROM classified;"
        )
        + len("FROM classified;")
    ]
    digest.update(scope.encode())
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:

        def run(sql):
            q.execute(sql)
            return q.rowcount

        def scalar(sql):
            q.execute(sql)
            return q.fetchone()[0]

        def require(actual, expected):
            if actual != expected:
                raise ValueError((actual, expected))

        require(scalar("select current_database()"), "alphadb")
        run("set local lock_timeout='8s';set local work_mem='128MB'")
        run("""create temp table vendor(ts_code text not null,trade_date date not null,
        price numeric not null,volume numeric not null,amount_exact numeric not null,buyer text,seller text) on commit drop""")
        run("create temp table shard (like vendor) on commit drop")
        for path in files:
            lo, hi = path.name.removesuffix(".csv.gz").split("_")
            digest.update(path.name.encode())
            digest.update(path.read_bytes())
            with gzip.open(path, "rb") as f:
                run("truncate shard")
                q.copy_expert("copy shard from stdin csv header", f)
                q.execute(
                    "select count(*),bool_and(trade_date between %s and %s) from shard",
                    (lo, hi),
                )
                n, valid = q.fetchone()
                if not valid or not 0 < n < 1000:
                    raise ValueError(path)
                run("insert into vendor table shard")
        require(
            scalar("""select count(*) from vendor where price<=0 or volume<=0 or amount_exact<=0
        or round(price,4)<>price or round(volume,4)<>volume or round(amount_exact,4)<>amount_exact
        or trade_date not between '20050104' and '20261216'"""),
            0,
        )
        run("""update vendor set buyer=nullif(translate(buyer,E'\\t\\n\\r',' '),''),
            seller=nullif(translate(seller,E'\\t\\n\\r',' '),'')""")
        count = run("""create temp table incoming on commit drop as select *,round(amount_exact,2) amount,
             row_number() over(partition by ts_code,trade_date order by buyer collate "C",seller collate "C",price,volume,amount_exact)::int print_no
             from vendor""")
        run(
            "create unique index on incoming(ts_code,trade_date,print_no);analyze incoming"
        )
        run("select pg_advisory_xact_lock(hashtext('alphahome.block_trade'))")
        if approved:
            run("lock table tushare.stock_blocktrade in access exclusive mode")
        baseline = scalar("""select md5(string_agg(md5(row_to_json(t)::text),'' order by ts_code,trade_date,buyer,seller))
                           from tushare.stock_blocktrade t""")
        digest.update(baseline.encode())
        token = digest.hexdigest()
        print("plan", token, "vendor", count, flush=True)
        run("""create temp table absent on commit drop as
            select ts_code,trade_date,buyer,seller,price,volume,amount from tushare.stock_blocktrade
            except select ts_code,trade_date,buyer,seller,price,volume,amount from incoming""")
        print("old unmatched", scalar("select count(*) from absent"), flush=True)
        print(
            "missing days",
            scalar(
                "select count(*) from (select trade_date from tushare.stock_blocktrade except select trade_date from vendor) z"
            ),
            flush=True,
        )
        with (root / "absent.csv").open("w", encoding="utf8", newline="") as out:
            q.copy_expert("copy absent to stdout csv header", out)
        run("""create temp table lost_keys as select distinct ts_code,trade_date from absent
          except select ts_code,trade_date from incoming""")
        with (root / "lost_keys.csv").open("w", encoding="utf8", newline="") as out:
            q.copy_expert(
                "copy (select * from lost_keys order by trade_date,ts_code) to stdout csv header",
                out,
            )
        print("old code dates absent", scalar("select count(*) from lost_keys"))
        run(
            "create temp table aliases as select ts_code_old as old,ts_code_new as new from rawdata.stock_code_mapping"
        )
        q.executemany(
            "insert into aliases values (%s,%s)",
            [(a, b) for a, b, _ in MANUAL_ALIAS_ROWS],
        )
        # Both identifiers previously carried the same print; the refreshed feed uses 600680 only.
        run("insert into aliases values ('706055.SH','600680.SH')")
        run("""create temp table replacements as
             select l.*,m.new,i.n,i.vol,i.amt from lost_keys l left join aliases m on m.old=l.ts_code
             left join (select ts_code,trade_date,count(*) n,sum(volume) vol,sum(amount_exact) amt
                        from incoming group by 1,2) i on i.ts_code=m.new and i.trade_date=l.trade_date""")
        with (root / "replacements.csv").open("w", encoding="utf8", newline="") as out:
            q.copy_expert("copy replacements to stdout csv header", out)
        print(
            "without replacement",
            scalar("select count(*) from replacements where n is null"),
        )
        run("""create temp table stats as
        select trade_date,ts_code,buyer,seller,count(*) n,sum(volume) vol,sum(amount_exact) amt
        from incoming group by 1,2,3,4""")
        run("analyze stats")
        with (root / "delta.csv").open("w", encoding="utf8", newline="") as out:
            q.copy_expert(
                """copy (select a.*,s.n,s.vol,s.amt from absent a left join stats s
                 using(trade_date,ts_code,buyer,seller)) to stdout csv header""",
                out,
            )
        if not approved:
            db.rollback()
            return
        require(token, approved)
        require(scalar("select count(*) from replacements where n is null"), 33)
        require(scalar("select count(*) from lost_keys"), 2550)
        # The May 16 legacy-only rows are exact repeats of May 15. The day API also omits them.
        require(
            scalar("""select count(*) from replacements r join absent a using(ts_code,trade_date)
            where r.n is null and (a.trade_date <> date '2023-05-16' or not exists (
            select 1 from tushare.stock_blocktrade o where o.trade_date='20230515'
            and (a.ts_code,a.price,a.volume,a.amount,a.buyer,a.seller)=
                (o.ts_code,o.price,o.volume,o.amount,o.buyer,o.seller)))"""),
            0,
        )
        require(count, 688758)
        require(scalar("select count(*) from tushare.stock_blocktrade"), 284409)
        require(
            scalar(
                "select count(*) from (select trade_date from tushare.stock_blocktrade except select trade_date from vendor) x"
            ),
            0,
        )
        run("create schema block_backup_20261217")
        before = run(
            "create table block_backup_20261217.stock_blocktrade as table tushare.stock_blocktrade"
        )
        run("create table block_backup_20261217.prior_only as table absent")
        run("create table block_backup_20261217.replacements as table replacements")
        run(
            "create table block_backup_20261217.scope_definition as select pg_get_viewdef('features.stock_daily_scope'::regclass,true) as prior_sql"
        )
        run("alter table tushare.stock_blocktrade replica identity full")
        run("""alter table tushare.stock_blocktrade drop constraint stock_blocktrade_pkey,
             alter column buyer drop not null,alter column seller drop not null,
             add column amount_exact numeric(22,4),add column print_no integer""")
        # Preserve old receive times only when price, volume and reported amount all match.
        exact = run("""update tushare.stock_blocktrade t set amount_exact=i.amount_exact,print_no=i.print_no
        from (select distinct on(ts_code,trade_date,buyer,seller,price,volume,amount) *
              from incoming where buyer is not null and seller is not null
              order by ts_code,trade_date,buyer,seller,price,volume,amount,print_no) i
        where (t.ts_code,t.trade_date,t.buyer,t.seller,t.price,t.volume,t.amount)=
              (i.ts_code,i.trade_date,i.buyer,i.seller,i.price,i.volume,i.amount)""")
        require(exact + scalar("select count(*) from absent"), before)
        require(
            run("delete from tushare.stock_blocktrade where print_no is null"),
            before - exact,
        )
        run("""alter table tushare.stock_blocktrade alter column print_no set not null,
            alter column amount_exact set not null,add check(print_no>0),
            add primary key(ts_code,trade_date,print_no)""")
        run("alter table tushare.stock_blocktrade replica identity default")
        added = run("""insert into tushare.stock_blocktrade
             (ts_code,trade_date,price,volume,amount,buyer,seller,update_time,amount_exact,print_no)
             select ts_code,trade_date,price,volume,amount,buyer,seller,localtimestamp,amount_exact,print_no
             from incoming on conflict do nothing""")
        require(added, count - exact)
        run(
            "create or replace view rawdata.stock_blocktrade as select * from tushare.stock_blocktrade"
        )
        require(
            scalar("""select count(*) from incoming i join rawdata.stock_blocktrade t using(ts_code,trade_date,print_no)
        where (t.price,t.volume,t.amount,t.buyer,t.seller,t.amount_exact)
        is not distinct from (i.price,i.volume,i.amount,i.buyer,i.seller,i.amount_exact)"""),
            count,
        )
        require(
            scalar("""select count(*) from (select e.trade_date,e.ts_code from features.block_trade_scope_evidence e
        left join rawdata.stock_blocktrade t using(trade_date,ts_code)
        group by e.trade_date,e.ts_code,e.shares,e.yuan
        having sum(volume)*10000=e.shares and sum(volume*price)*10000=e.yuan) a"""),
            4,
        )
        run(scope)
        print("before", before, "unchanged", exact, "new prints", added, "total", count)
    print("committed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--apply-hash")
    args = parser.parse_args()
    migrate(args.root, args.apply_hash)
