"""Read-only statement requery. Differences never trigger an automatic rewrite."""
from collections import Counter
from datetime import date, timedelta
import json
from math import isfinite

import pandas as pd

from .financial_quality import STATEMENTS

FIELDS = {
    44: "total_assets total_liab total_hldr_eqy_inc_min_int total_cur_assets total_cur_liab inventories",
    46: "total_revenue revenue operate_profit total_profit n_income n_income_attr_p",
    48: "net_profit c_fr_sale_sg n_cashflow_act c_pay_acq_const_fiolta c_paid_invest "
        "n_cashflow_inv_act c_recp_borrow n_cash_flows_fnc_act n_incr_cash_cash_equ im_net_cashflow_oper_act",
}
KEY = ["ts_code", "end_date", "f_ann_date"]


def anomaly_flags(current, prior, fields, core):
    """Heuristics for review only. Do not reject a business change as a data error."""
    result = []
    a, b = current[core], prior[core]
    if a is not None and b is not None and isfinite(a) and isfinite(b):
        if core == "n_cashflow_act" and a * b < 0:
            result.append("cash_sign_change")
        if abs(a - b) > 1_000_000 and abs(a - b) >= 10 * max(abs(b), 1):
            result.append("yoy_jump")
    ratios = [float(abs(current[f] / prior[f])) for f in fields
              if current[f] and prior[f] and isfinite(current[f]) and isfinite(prior[f])
              and min(abs(current[f]), abs(prior[f])) >= 10000]
    for scale in (1000, 10000):
        for direction in (1, -1):
            if sum(0.5 <= r / (scale ** direction) <= 2 for r in ratios) >= 2:
                result.append(f"possible_unit_{scale}")
    return result


async def trend_flags(db, kind, period):
    name, core, _ = STATEMENTS[kind]
    fields = FIELDS[kind].split()
    rows = await db.fetch(f"""
        SELECT DISTINCT ON (ts_code,end_date) ts_code,end_date,{','.join(fields)}
        FROM tushare.fina_{name}
        WHERE end_date IN ($1::date, ($1::date - interval '1 year')::date) AND report_type=1
        ORDER BY ts_code,end_date,greatest(ann_date,f_ann_date) DESC NULLS LAST,update_time DESC
    """, period)
    prior = {row['ts_code']: row for row in rows if row['end_date'] != period}
    flags = []
    for row in rows:
        code = row['ts_code']
        if row['end_date'] != period or code not in prior:
            continue
        for flag in anomaly_flags(row, prior[code], fields, core):
            flags.append(dict(status=flag, ts_code=code, current=row[core], prior=prior[code][core]))
    return flags


def periods_for_week(day):
    """Two closed quarters plus one rotating historical quarter per week."""
    current = day.year * 4 + (day.month - 1) // 3
    weeks = (day - date(2020, 1, 6)).days // 7
    # Anchor the rotation to the calendar so that rolling into a new
    # quarter cannot skip a historical period.
    historical = current - 3 - (current - 3 - weeks) % 26
    return [date(q // 4, q % 4 * 3 + 1, 1) - timedelta(days=1)
            for q in (current, current - 1, historical + 1)]


def multiset(frame):
    # Include rejected versions and duplicate counts in the page-size check.
    return Counter(pd.util.hash_pandas_object(frame, index=False).tolist())


def reconcile(incoming, local, kind, period):
    """Compare exact source keys. Company aliases belong in the separate coverage check."""
    fields = FIELDS[kind].split()
    statuses = []
    remote, local = incoming.copy(), local.copy()
    for frame in (remote, local):
        for key in ("ann_date", "f_ann_date", "end_date"):
            frame[key] = pd.to_datetime(frame[key].astype(str), errors="raise")
    if not remote.end_date.eq(pd.Timestamp(period)).all() or not remote.report_type.astype(str).eq("1").all():
        raise ValueError("financial_period_filter_mismatch")
    flags = remote.update_flag.astype(str).str.strip()
    if not flags.isin(["0", "1"]).all():
        raise ValueError("invalid_revision_flag")
    remote["update_flag"] = flags
    # A unique revised row wins only within the same identity. Comparison
    # of this field subset never grants permission to ingest a whole row.
    grouped = remote.groupby(KEY, dropna=False)
    best = remote[flags.eq(grouped.update_flag.transform("max"))].drop_duplicates()
    invalid = grouped[["ann_date", "comp_type"]].nunique(dropna=False).gt(1).any(axis=1)
    ambiguous = invalid[invalid].index.union(best[best.duplicated(KEY, keep=False)].set_index(KEY).index)
    joined = best.drop_duplicates(KEY).merge(local, on=KEY, how="outer", indicator=True,
                                              suffixes=("_vip", "_db"), validate="1:1")
    def record(mask, status, field=None):
        cols = KEY + ([field + "_vip", field + "_db"] if field else [])
        subset = joined.loc[mask, cols].astype(object)
        for row in subset.where(subset.notna(), None).to_dict("records"):
            statuses.append(dict(row, status=status, field=field, table=kind))

    unclear = joined.set_index(KEY).index.isin(ambiguous)
    both = joined._merge.eq("both") & ~unclear
    record(unclear, "ambiguous")
    record(joined._merge.eq("left_only") & ~unclear, "vip_only")
    record(joined._merge.eq("right_only"), "db_only")
    record(both & joined.ann_date_vip.ne(joined.ann_date_db), "announcement_difference", "ann_date")
    record(joined.f_ann_date.lt(joined.end_date) | joined.ann_date_vip.lt(joined.end_date)
           | joined.ann_date_db.lt(joined.end_date) | joined.f_ann_date.isna()
           | (joined._merge.ne("right_only") & joined.ann_date_vip.isna())
           | (joined._merge.ne("left_only") & joined.ann_date_db.isna()), "invalid_date")
    for field in fields:
        a, b = (pd.to_numeric(joined[field + suffix], errors="raise") for suffix in ("_vip", "_db"))
        record(both & joined[field + "_db"].map(
            lambda v: hasattr(v, "is_finite") and not v.is_finite()), "non_finite_db", field)
        record(both & (a.isna() ^ b.isna()), "one_null", field)
        record(both & (a - b).abs().gt(1), "value_difference", field)
    return {"source_keys": len(best.drop_duplicates(KEY)), "local_keys": len(local),
            "comparable_keys": int(both.sum()), "issues": statuses}


async def audit_period(db, api, period, page_sizes=(3000, 2000)):
    results = []
    for kind, (name, _, _) in STATEMENTS.items():
        fields = KEY + ["ann_date", "report_type", "comp_type", "update_flag"] + FIELDS[kind].split()
        pages, frames = [], []
        for size in page_sizes:
            frame = await api.query(name + "_vip", period=period.strftime("%Y%m%d"), report_type="1",
                                    limit=size, fields=fields, max_pages=30, financial_page_receipts=pages)
            if frame is None or frame.empty:
                raise ValueError(f"empty_financial_period {name} {period}")
            frames.append(frame[fields])
        consistent = all(multiset(frame) == multiset(frames[0]) for frame in frames[1:])
        columns = ",".join(KEY + ["ann_date"] + FIELDS[kind].split())
        records = await db.fetch(f"SELECT {columns} FROM tushare.fina_{name} "
                                 "WHERE end_date=$1 AND report_type=1", period)
        local = pd.DataFrame.from_records([dict(row) for row in records], columns=columns.split(","))
        result = reconcile(frames[0], local, kind, period)
        flags = await trend_flags(db, kind, period)
        results.append(dict(result, table=kind, period=period.isoformat(), pages=pages,
                            trend_flags=flags, trend_counts=dict(Counter(x["status"] for x in flags)),
                            pages_equal=consistent if len(page_sizes) > 1 else None,
                            counts=dict(Counter(x["status"] for x in result["issues"]))))
    return results


async def weekly_review(db, day, path):
    """Keep page evidence and full exceptions outside the collection receipt."""
    from alphahome.common.collection_receipt import write_receipt
    from alphahome.common.config_manager import get_tushare_token
    from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI

    api = TushareAPI(get_tushare_token())
    results = []
    for period in periods_for_week(day):
        results.extend(await audit_period(db, api, period))
    write_receipt(path, json.loads(json.dumps({"checks": results}, default=str, allow_nan=False)))
    return {
        "status": ("page_mismatch" if any(not x["pages_equal"] for x in results) else
                   "review" if any(x["issues"] or x["trend_flags"] for x in results) else "matched"),
        "file": str(path),
        "checks": [{k: r[k] for k in ("period", "table", "pages_equal", "counts", "trend_counts")}
                   for r in results],
    }
