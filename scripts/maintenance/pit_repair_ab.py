"""Pinned local PIT repair. Preview and verification roll back scratch tables."""

import argparse
import hashlib
import io
from pathlib import Path
import pandas as pd
import psycopg2
from alphahome.common.config_manager import get_database_url
from alphahome.pit.calculators.financial_indicators_calculator import (
    FinancialIndicatorsCalculator,
)

ROOT = Path("artifacts/p0_ab")
B = """with r as (select ts_code,end_date,ann_date,lead(ann_date) over(partition by ts_code,end_date order by ann_date) until_day,n_income_attr_p_ytd y,n_income_attr_p n from pit.pit_income_quarterly where data_source='report' and n_income_attr_p_ytd is not null)
select i.ts_code,i.end_date,i.ann_date,p.end_date prev_end,p.ann_date effective,least(i.until_day,p.until_day) expiry,i.n old_q,i.y-p.y new_q,i.y,p.y prev_y from r i join r p on i.ts_code=p.ts_code and p.end_date=date_trunc('quarter',i.end_date)::date-1 and extract(month from i.end_date)>3 and p.ann_date>i.ann_date and (i.until_day is null or p.ann_date<i.until_day) where i.n is distinct from i.y-p.y"""
A = (
    """select t.ts_code,t.end_date,t.ann_date,t.data_source,
coalesce(a.revenue,b.revenue,c.revenue) revenue,
coalesce(a.oper_cost,b.oper_cost,c.oper_cost) oper_cost,
coalesce(a.operate_profit,b.operate_profit,c.operate_profit) operate_profit,
coalesce(t.n_income_attr_p,a.total_profit,b.total_profit,c.total_profit) total_profit,
a.ann_date current_ref,b.ann_date prev_ref,c.ann_date prior_ref
from pit.pit_income_quarterly t """
    + "".join(
        f"""left join lateral (
 select revenue,oper_cost,operate_profit,total_profit,ann_date from pit.pit_income_quarterly r
 where r.data_source='report' and r.ts_code=t.ts_code and r.end_date={period}
 and r.ann_date<=t.ann_date and r.pit_contract_version='public_disclosure_v2'
 order by ann_date desc limit 1) {alias} on true
 """
        for alias, period in zip(
            "abc",
            [
                "t.end_date",
                "date_trunc('quarter',t.end_date)::date-1",
                "(date_trunc('quarter',t.end_date)-interval '3 months')::date-1",
            ],
        )
    )
    + " where t.data_source='forecast'"
)
KEY = "ts_code,end_date,ann_date,data_source"
AF = "revenue,oper_cost,operate_profit,total_profit"
BF = (
    "roe_excl_ttm,roa_excl_ttm,net_margin_ttm,n_income_yoy_growth,source_available_date"
)


class Context:
    def __init__(self, q):
        self.db_manager = self
        self.q = q

    def fetch_sync(self, s, p=None):
        self.q.execute(s, p)
        return pd.DataFrame.from_records(
            self.q.fetchall(),
            columns=[x.name for x in self.q.description],
            coerce_float=True,
        ).to_dict("records")


def run(token, verify=False):
    ROOT.mkdir(parents=True, exist_ok=True)
    h = hashlib.sha256()
    for file in [
        __file__,
        "alphahome/pit/pit_income_quarterly_manager.py",
        "alphahome/pit/calculators/financial_indicators_calculator.py",
    ]:
        h.update(Path(file).read_bytes())
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        db.set_session(isolation_level="REPEATABLE READ")

        def query(s):
            q.execute(s)
            return q.fetchall()

        def export(s, name):
            out = io.BytesIO()
            q.copy_expert("copy (" + s + ") to stdout csv header", out)
            h.update(out.getvalue())
            (ROOT / (("post_" if verify else "") + name + ".csv")).write_bytes(
                out.getvalue()
            )

        if query("select current_database()")[0][0] != "alphadb":
            raise ValueError("wrong db")
        q.execute("set local lock_timeout='5s';set local work_mem='128MB'")
        if token:
            q.execute(
                "lock table pit.pit_income_quarterly,pit.pit_balance_quarterly,pit.pit_financial_indicators in share row exclusive mode"
            )
        q.execute("create temp table fa on commit drop as " + A)
        print("forecast", q.rowcount, flush=True)
        q.execute("create temp table changes on commit drop as " + B)
        export("select * from changes order by 1,2,3,5", "intervals")
        events = query(
            """select distinct i.ts_code,i.ann_date from changes b join pit.pit_financial_indicators i using(ts_code) where i.ann_date>=effective and (expiry is null or i.ann_date<expiry) and i.ann_date<=b.end_date+interval '2 years' and i.end_date>=b.end_date order by 1,2"""
        )
        calc = FinancialIndicatorsCalculator(Context(q))
        frames = []
        calc._save_indicators_single = frames.append
        calc._save_indicators_optimized = frames.append
        for code, date in events:
            result = calc._calculate_batch_indicators(
                str(date), [code], ["report", "express"]
            )
            if result["failed"] or not result["success"]:
                raise RuntimeError((code, date, result))
        df = pd.concat(frames)
        print("events", len(events), len(df), flush=True)
        q.execute(
            "create temp table fb on commit drop as select "
            + KEY
            + ","
            + BF
            + " from pit.pit_financial_indicators where false"
        )
        buf = io.StringIO()
        df[(KEY + "," + BF).split(",")].to_csv(buf, index=False, header=False)
        buf.seek(0)
        q.copy_expert("copy fb from stdin csv", buf)
        plans = []
        for stage, tbl, fields in [
            ("fa", "pit_income_quarterly", AF),
            ("fb", "pit_financial_indicators", BF),
        ]:
            q.execute(f"alter table {stage} add primary key({KEY}); analyze {stage}")
            old = ",".join("t." + k for k in fields.split(","))
            new = ",".join("s." + k for k in fields.split(","))
            rel = f" from {stage} s join pit.{tbl} t using({KEY})"
            if (
                query(f"select count(*) from {stage}")[0]
                != query("select count(*)" + rel)[0]
            ):
                raise ValueError("missing event")
            diff = f"({old}) is distinct from ({new})"
            export(
                "select s.*,row_to_json(t) as before"
                + rel
                + " where "
                + diff
                + " order by 1,2,3,4",
                stage,
            )
            n = query(
                "select count(*),count(distinct t.ts_code)" + rel + " where " + diff
            )[0]
            print(stage, n, flush=True)
            plans.append((stage, tbl, fields, rel, diff, n[0]))
        print("hash", h.hexdigest(), flush=True)
        if verify and any(plan[-1] for plan in plans):
            raise ValueError("non-idempotent replay")
        if not token:
            db.rollback()
            return
        if token != h.hexdigest():
            raise ValueError("preview drift")
        if [plan[-1] for plan in plans] != [198, 438] or len(events) != 138:
            raise ValueError("unexpected repair scope")
        if query(
            "select count(*) from fb where source_available_date is null or source_available_date>ann_date"
        )[0][0]:
            raise ValueError("invalid source clock")
        q.execute("create schema pit_backup_ab_20261217")
        for stage, tbl, fields, rel, diff, n in plans:
            q.execute(
                f"create table pit_backup_ab_20261217.{tbl} as select t.*"
                + rel
                + " where "
                + diff
            )
            if q.rowcount != n:
                raise ValueError("backup")
            setlist = ",".join(f"{k}=s.{k}" for k in fields.split(","))
            join = " and ".join("t." + k + "=s." + k for k in KEY.split(","))
            q.execute(
                f"update pit.{tbl} t set {setlist},updated_at=localtimestamp from {stage} s where {join} and {diff}"
            )
            if (
                q.rowcount != n
                or query("select count(*)" + rel + " where " + diff)[0][0]
            ):
                raise ValueError("write")
        print("checked")
    print("committed")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    group = p.add_mutually_exclusive_group()
    group.add_argument("--apply-hash")
    group.add_argument("--verify", action="store_true")
    args = p.parse_args()
    run(args.apply_hash, args.verify)
