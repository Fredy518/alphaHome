"""Check all report events against projected metrics and all feature rows for NaN and window gaps."""

import json
import sys
from pathlib import Path

import psycopg2
from alphahome.common.config_manager import get_database_url


METRICS = {
    "balance": "tot_assets tot_liab tot_equity total_cur_assets total_cur_liab inventories",
    "income": "revenue oper_cost operate_profit total_profit n_income n_income_attr_p",
    "cashflow": "net_profit c_fr_sale_sg n_cashflow_act c_pay_acq_const_fiolta c_paid_invest n_cashflow_inv_act c_recp_borrow n_cash_flows_fnc_act n_incr_cash_cash_equ free_cashflow",
}
RENAMES = {
    "tot_assets": "total_assets",
    "tot_liab": "total_liab",
    "tot_equity": "total_hldr_eqy_exc_min_int",
}


def check(q, name):
    fields = METRICS[name].split()
    src = "balancesheet" if name == "balance" else name
    expected = ",".join(f"s.{RENAMES.get(k, k)} as {k}" for k in fields)
    different = " or ".join(f"m.{k} is distinct from t.{k}" for k in fields)
    invalid = " or ".join(f"m.{k}='NaN'" for k in fields)
    q.execute(f"""
      with base as (
        select ts_code,end_date,greatest(ann_date,f_ann_date) pub,update_time,{expected},
          count(*) over(partition by ts_code,end_date,greatest(ann_date,f_ann_date),update_time) ties,
          f_ann_date actual
        from tushare.fina_{src} s where coalesce(report_type,1)=1
      ), t as (
        select distinct on(ts_code,end_date,pub) * from base b where pub is not null
        order by ts_code,end_date,pub,update_time desc nulls last,
          case when ties>1 then (select md5(row_to_json(r)::text) from rawdata.fina_{src} r
          where r.ts_code=b.ts_code and r.end_date=b.end_date and r.f_ann_date=
          b.actual) end desc
      ), m as (
        select *,lead(ann_date) over(partition by ts_code,report_period order by ann_date) nxt
        from features.mv_stock_{name}_quarterly
      ), issues as (
        select coalesce(t.ts_code,m.ts_code) code,coalesce(t.end_date,m.report_period) period,
          coalesce(t.pub,m.ann_date) published,
          case when m.ts_code is null or (t.ts_code is not null and m.data_source<>'report') then 'missing'
               when t.ts_code is null and m.data_source='report' then 'orphan'
               when {invalid} then 'nan'
               when m.query_start_date is distinct from m.ann_date or
                 m.query_end_date is distinct from coalesce(m.nxt-1,date '2099-12-31') or m.nxt<=m.ann_date then 'window'
               when t.ts_code is not null and ({different}) then 'value' end issue
        from m full join t on m.ts_code=t.ts_code and m.report_period=t.end_date and m.ann_date=t.pub
      )
      select issue,count(*),min(concat(code,'/',period,'/',published)) from issues group by issue
    """)
    return {
        reason or "matched": {"count": count, "example": example}
        for reason, count, example in q.fetchall()
    }


def main(path):
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        q.execute("set local work_mem='96MB'")
        result = {k: check(q, k) for k in METRICS}
    path.write_text(json.dumps(result, indent=2), encoding="utf8")
    return 0 if all(set(v) == {"matched"} for v in result.values()) else 2


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
