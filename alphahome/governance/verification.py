"""Evidence-based checks over a single, bound PostgreSQL read snapshot."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from .planning import identifiers, configuration, selection
from .vault import pack


def single(q, stmt, params=()):
    q.execute(stmt, params)
    return q.fetchone()[0]


def read_product(q, name, lo, hi=None):
    cfg, reg = configuration()
    d = cfg["products"][name]
    t = d["table"]
    schema, table = map(identifiers, t.split("."))
    cols = d["fields"]
    keys = next(
        x["keys"]
        for x in reg.values()
        if x["target"] == t and set(x["keys"]) <= set(cols)
    )
    fields = ", ".join(f'"{identifiers(c)}"' for c in cols)
    col, predicate = selection(d)
    cond = f"{col} between %s and %s{predicate}"
    q.execute(f"select {fields} from {schema}.{table} where {cond}", (lo, hi or lo))
    return cols, keys, q.fetchall()


def finite(rows):
    return all(
        not isinstance(value, Decimal) or value.is_finite()
        for row in rows
        for value in row
    )


def collect(q, root, requests):
    products = {}
    checks = {}
    for name, low, high in requests:
        cols, keys, rows = read_product(q, name, low, high)
        products[name] = pack(root, cols, keys, rows)
        checks[name + ".nonempty"] = bool(rows)
        checks[name + ".finite"] = finite(rows)
    return products, checks


def price_health(q, day):
    q.execute(
        """select count(*),count(*) filter(where a.adj_factor is null or a.adj_factor<=0),
          count(*) filter(where s.ts_code is null or s.close is distinct from d.close),
          count(*) filter(where d.low<=0 or d.high<d.low or d.open not between d.low and d.high
                   or d.close not between d.low and d.high or d.volume<0 or d.amount<0
                   or num_nulls(d.open,d.high,d.low,d.close,d.volume,d.amount)>0)
        from tushare.stock_daily d left join tushare.stock_adjfactor a using(ts_code,trade_date)
        left join tushare.stock_dailybasic s using(ts_code,trade_date) where d.trade_date=%s""",
        (day,),
    )
    actual, adj, capital, bad = q.fetchone()
    q.execute(
        """select scope_status,count(*) from features.stock_daily_scope where trade_date=%s group by 1""",
        (day,),
    )
    scope = dict(q.fetchall())
    base = single(
        q, "select count(*) from rawdata.stock_daily where trade_date=%s", (day,)
    )
    return dict(
        rows=actual,
        missing_factor=adj,
        capital_mismatch=capital,
        invalid=bad,
        rawdata_rows=base,
        scope=scope,
    )


def median_size(q, relation, column, day):
    t = ".".join(identifiers(x) for x in relation.split("."))
    c = identifiers(column)
    q.execute(
        f"""select count(*) from {t} where {c}<%s and {c}>=%s::date-22
        group by {c} order by {c} desc limit 10""",
        (day, day),
    )
    sizes = sorted(x[0] for x in q)
    return sizes[len(sizes) // 2] if len(sizes) >= 3 else None


def volume_floor(count, median):
    # Triage only. A row count is never sufficient proof of coverage.
    return median is not None and count > 0 and count >= median * 0.95


def verify_equity(q, root, day):
    parts, checks = collect(
        q, root, [(n, day, None) for n in ("equity", "adjust", "capital")]
    )
    info = price_health(q, day)
    info["median"] = median_size(q, "tushare.stock_daily", "trade_date", day)
    checks.update(
        prices_ok=info["invalid"] == 0,
        paired=info["missing_factor"] == info["capital_mismatch"] == 0,
        mapping=info["rawdata_rows"] == info["rows"],
        recent_volume=volume_floor(info["rows"], info["median"]),
    )
    q.execute(
        """select count(*) from (
       (select ts_code from tushare.stock_daily where trade_date=%s)
       except (select ts_code from tushare.stock_factor_pro where trade_date=%s)) d""",
        (day, day),
    )
    checks["derivative_keys"] = q.fetchone()[0] == 0
    return parts, checks, info


def verify_scope(q, root, day):
    info = price_health(q, day)
    scope = info["scope"]
    fields = [
        "ts_code",
        "trade_date",
        "tiny_close",
        "tiny_shares",
        "tiny_yuan",
        "scope_status",
    ]
    q.execute(
        "select "
        + ",".join(fields)
        + " from features.stock_daily_scope where trade_date=%s",
        (day,),
    )
    rows = q.fetchall()
    parts = {"tinysoft_scope": pack(root, fields, ["ts_code", "trade_date"], rows)}
    return (
        parts,
        dict(
            coverage=len(rows) == info["rows"] > 0,
            verified=set(scope) <= {"same", "after_close_implied", "block_matched"},
            nonnull=finite(rows) and all(None not in row for row in rows),
        ),
        info,
    )


def verify_index(q, root, day):
    parts, checks = collect(q, root, [("index", day, None)])
    n = parts["index"]["rows"]
    med = median_size(q, "tushare.index_factor_pro", "trade_date", day)
    q.execute(
        """with recent as (select trade_date from tushare.index_factor_pro
              where trade_date<%s and trade_date>=%s::date-18 group by 1 order by 1 desc limit 3),
              prior as (select ts_code from tushare.index_factor_pro join recent using(trade_date)
              group by ts_code having count(*)=3)
              select ts_code from prior except select ts_code from tushare.index_factor_pro where trade_date=%s""",
        (day, day, day),
    )
    missing = sorted(r[0] for r in q)
    checks.update(
        recent_volume=volume_floor(n, med),
        stable_members=not missing,
        valid_close=single(
            q,
            "select count(*) from tushare.index_factor_pro where trade_date=%s and (close is null or close<=0)",
            (day,),
        )
        == 0,
    )
    return (
        parts,
        checks,
        dict(
            count=n,
            median=med,
            missing=len(missing),
            examples=missing[:10],
            codes=missing,
        ),
    )


def verify_etf(q, root, day):
    parts, checks = collect(q, root, [(n, day, None) for n in ("etf", "etf_factor")])
    n = parts["etf"]["rows"]
    med = median_size(q, "tushare.fund_daily", "trade_date", day)
    bad = single(
        q,
        """select count(*) from tushare.fund_daily d left join
             tushare.fund_adjfactor a using(ts_code,trade_date)
             where d.trade_date=%s and (num_nulls(d.open,d.high,d.low,d.close,d.volume,d.amount,a.adj_factor)>0
               or d.low<=0 or d.open not between d.low and d.high
               or d.close not between d.low and d.high or d.volume<0 or d.amount<0
               or greatest(d.open,d.high,d.low,d.close,d.volume,d.amount,a.adj_factor)>='Infinity'::numeric
               or a.adj_factor<=0)""",
        (day,),
    )
    checks.update(paired=bad == 0, recent_volume=volume_floor(n, med))
    return parts, checks, dict(rows=n, median=med, invalid=bad)


def fund_health(q, day, kind, *, deep=True):
    if kind not in ("shares", "nav"):
        raise ValueError("unknown_fund_scope")
    table, col, value = (
        ("fund_nav", "nav_date", "unit_nav")
        if kind == "nav"
        else ("fund_share", "trade_date", "fd_share")
    )
    cmp = "<=" if kind == "nav" else "<"
    q.execute(
        f"""select count(*),count(*) filter(where {value} is null or {value}{cmp}0 or
          abs({value})>='Infinity'::numeric) from tushare.{table} where {col}=%s""",
        (day,),
    )
    n, bad = q.fetchone()
    med = median_size(q, "tushare." + table, col, day)
    missing = []
    if deep:
        q.execute(
            f"""with recent as (select cal_date from rawdata.others_calendar
                where exchange='SSE' and cal_date<%s and is_open=1 order by cal_date desc limit 5),
            prior as (select d.ts_code from tushare.{table} d join recent on d.{col}=recent.cal_date
                where d.{col} between %s::date-24 and %s::date-1 group by d.ts_code having count(*)=5),
            due as (select p.ts_code from prior p left join tushare.fund_basic b using(ts_code)
                where (b.delist_date is null or b.delist_date>%s) and (b.due_date is null or b.due_date>=%s))
            select ts_code from due except select ts_code from tushare.{table} where {col}=%s""",
            (day, day, day, day, day, day),
        )
        missing = sorted(x[0] for x in q)
    return dict(
        rows=n,
        invalid=bad,
        median=med,
        missing_count=len(missing),
        missing=missing,
        scope="prior_five_consecutive_active",
    )


def verify_fund(q, root, day, kind):
    parts, checks = collect(q, root, [(kind, day, None)])
    info = fund_health(q, day, kind)
    if kind == "nav":
        from .exceptions import classify_funds

        info["triage"] = classify_funds(q, day, info["missing"])
        checks["announcement_dates"] = (
            single(
                q,
                """select count(*) from tushare.fund_nav
            where nav_date=%s and (ann_date is null or ann_date<nav_date or ann_date>current_date)""",
                (day,),
            )
            == 0
        )
    checks.update(
        values=info["invalid"] == 0,
        stable_members=not info["missing_count"],
        recent_volume=volume_floor(info["rows"], info["median"]),
    )
    return parts, checks, info


def verify_financial(q, root, day):
    start = day - timedelta(days=90)
    names = [
        "income",
        "balance",
        "cash",
        "income_pit",
        "balance_pit",
        "cash_pit",
        "indicators",
    ]
    parts, checks = collect(q, root, [(n, start, day) for n in names])
    info = {}
    for table in ["income", "balance", "cashflow"]:
        t = f"pit.pit_{table}_quarterly"
        q.execute(
            f"""select count(*) filter(where ann_date<>greatest(source_ann_date,source_f_ann_date)
              or ann_date<end_date or source_f_ann_date is null),
              count(*) filter(where availability_basis is distinct from 'public_disclosure_reconstructed')
              from {t} where data_source='report' and ann_date between %s and %s""",
            (start, day),
        )
        info[table] = list(q.fetchone())
        checks[table + ".report_timing"] = not any(info[table])
    bad = single(
        q,
        """select count(*) from pit.pit_financial_indicators where ann_date between %s and %s
          and (source_available_date>ann_date or ann_date<end_date or data_source='forecast'
               or source_available_date is null)""",
        (start, day),
    )
    checks["indicators.timing"] = bad == 0
    q.execute(
        """select distinct on(task_name) task_name, status, end_date, baseline_ready, finished_at
             from pit.task_run where task_name=any(%s) order by task_name, started_at desc""",
        (
            [
                "pit_income_quarterly",
                "pit_cashflow_quarterly",
                "pit_balance_quarterly",
                "pit_financial_indicators",
            ],
        ),
    )
    pit = {r[0]: r[1:] for r in q}
    info.update(
        pit=pit,
        bad_indicators=bad,
        source_consumption="not_verified_for_all_fields",
        from_date=start,
    )
    checks["pit.coverage"] = len(pit) == 4 and all(
        s in ("success", "no_op") and end and end >= day and ready and finished
        for s, end, ready, finished in pit.values()
    )
    q.execute(
        """select count(*) from pit.pit_financial_indicators i
        where i.ann_date between %s and %s and (i.source_available_date<greatest(i.income_ann_date,i.balance_ann_date)
        or i.income_ann_date>i.ann_date or i.balance_ann_date>i.ann_date)""",
        (start, day),
    )
    checks["indicators.parent_dates"] = q.fetchone()[0] == 0
    return parts, checks, info


def verify_pg(q, root, day):
    import pandas as pd
    from alphahome.factors.persistence import (
        P_FACTOR_COLUMNS,
        G_FACTOR_COLUMNS,
        factor_frame_checksum,
    )

    checks = {}
    parts = {}
    links = {}
    codes = {}
    for key, columns in [("p", P_FACTOR_COLUMNS), ("g", G_FACTOR_COLUMNS)]:
        task = "factor_" + key
        q.execute(
            """select output_count,output_checksum,details_json->'source_snapshot',created_at,run_id::text
          from factors.factor_run_date where task_name=%s and calc_date=%s and is_current and status='success'""",
            (task, day),
        )
        proof = q.fetchall()
        checks[task + ".receipt"] = len(proof) == 1
        if len(proof) != 1:
            continue
        count, expected, snapshot, stamp, rid = proof[0]
        q.execute(
            "select "
            + ",".join(columns)
            + " from factors."
            + key
            + "_factor where calc_date=%s",
            (day,),
        )
        rows = q.fetchall()
        frame = pd.DataFrame(rows, columns=columns)
        checksum = factor_frame_checksum(frame, columns)
        parts[key] = pack(root, columns, ["ts_code", "calc_date"], rows)
        codes[key] = set(frame.ts_code)
        checks[task + ".hash"] = len(rows) == count > 0 and checksum == expected
        checks[task + ".timing"] = all(
            available is not None and ann is not None and available <= ann <= day
            for available, ann in zip(frame.source_available_date, frame.ann_date)
        )
        checks[task + ".finite"] = finite(rows)
        links[key] = dict(
            run=rid,
            rows=count,
            output=checksum,
            created=stamp,
            source=(snapshot or {}).get("watermarks", {}),
        )
        checks[task + ".snapshot"] = bool(snapshot and snapshot.get("consistent"))
    checks["same_universe"] = bool(codes.get("p")) and codes.get("p") == codes.get("g")
    p_mark = single(q, "select max(updated_at) from factors.p_factor")
    checks["g_consumed_current_p_watermark"] = bool(
        p_mark
        and links.get("g", {}).get("source", {}).get("factors.p_factor")
        == p_mark.isoformat()
    )
    if len(links) == 2:
        checks["producer_order"] = links["p"]["created"] <= links["g"]["created"]
    return parts, checks, links
