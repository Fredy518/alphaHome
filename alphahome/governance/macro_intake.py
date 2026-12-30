"""Calendar-based macro intake. Two observations, additions only, rate MV in the same transaction."""

from contextlib import closing
from datetime import date, timedelta, time
from decimal import Decimal
from pathlib import Path
import asyncio
import uuid
import psycopg2
from psycopg2.extras import execute_values
from .local import now, save, read, local_target, snapshot, fingerprint
from .planning import resolve, verify_plan
from .vault import put, get, exclusive

BOND = "akshare_macro_bond_rate"
DR = "tushare_macro_dr007"
CPI = "tushare_macro_cpi"
MV = "features.mv_macro_rate_daily"
TABLE = {
    BOND: "akshare.macro_bond_rate",
    DR: "tushare.macro_dr007",
    CPI: "tushare.macro_cpi",
}
DATE = {BOND: "date", DR: "trade_date", CPI: "month_end_date"}


def contract(name):
    from alphahome.fetchers.tasks.macro.tushare_macro_dr007 import TushareMacroDR007Task
    from alphahome.fetchers.tasks.macro.tushare_macro_cpi import TushareMacroCpiTask
    from alphahome.fetchers.tasks.macro.akshare_macro_bond_rate import (
        AkShareMacroBondRateTask,
    )

    return {
        BOND: AkShareMacroBondRateTask,
        CPI: TushareMacroCpiTask,
        DR: TushareMacroDR007Task,
    }[name]


def schema(q):
    from .nav import identity

    q.execute(
        """select c.oid, c.relkind,n.nspname,c.relname,a.attname,a.attnum,format_type(a.atttypid,a.atttypmod)
       from pg_class c join pg_namespace n on n.oid=c.relnamespace
       join pg_attribute a on a.attrelid=c.oid where n.nspname||'.'||c.relname=any(%s)
       and not a.attisdropped and a.attnum>0 order by c.oid,a.attnum""",
        (list(TABLE.values()) + [MV],),
    )
    info = q.fetchall()
    if {r[2] + "." + r[3] for r in info} != set(TABLE.values()) | {MV}:
        raise ValueError("macro_objects")
    q.execute("select pg_get_viewdef(%s::regclass,true)", (MV,))
    return fingerprint([info, q.fetchone(), identity(q)])


def interval(name, day):
    return day - timedelta(days=115 if name == CPI else 20)


def normalize(name, frame, day):
    import pandas as pd

    task = contract(name)
    cols = task.schema_def
    if frame is None or frame.empty or list(set(cols) - set(frame.columns)):
        raise ValueError("missing_macro_columns")
    out = {}
    for raw in frame[list(cols)].to_dict("records"):
        row = {}
        for k, desc in cols.items():
            value = raw[k]
            typ = desc["type"]
            if pd.isna(value):
                value = None
            elif typ == "DATE":
                value = pd.Timestamp(value).date()
            elif typ.startswith("NUMERIC"):
                scale = int(typ.split(",")[1].strip()[:-1])
                value = Decimal(str(value))
                step = Decimal(1).scaleb(-scale)
                if not value.is_finite() or value != value.quantize(step):
                    raise ValueError("numeric_precision")
                value = value.quantize(step)
            row[k] = value
        dt = row[DATE[name]]
        if dt is None or dt > now().date():
            raise ValueError("invalid_date")
        if not interval(name, day) <= dt <= day:
            if name == DR:
                raise ValueError("dr007_out_of_scope")
            continue
        if name == DR and (
            row["ts_code"] != "DR007.IB"
            or row["repo_maturity"] != "DR007"
            or row["source_field"] != "weight"
            or row["availability_date_proxy"] != dt
            or row["dr007_pct"] is None
            or not 0 <= row["dr007_pct"] <= 100
        ):
            raise ValueError("wrong_dr007")
        if name == BOND and (
            row["country"] not in ("CN", "US")
            or row["term"] not in ("2y", "5y", "10y", "30y")
            or row["yield"] is None
            or not 0 < row["yield"] < 100
        ):
            raise ValueError("wrong_bond")
        if name == CPI and (
            dt.strftime("%Y%m") != row["month"]
            or (dt + timedelta(days=1)).day != 1
            or row["nt_yoy"] is None
        ):
            raise ValueError("wrong_cpi")
        key = tuple(row[k] for k in task.primary_keys)
        if key in out or None in key:
            raise ValueError("duplicate_macro_day")
        out[key] = tuple(row.values())
    if not out:
        raise ValueError("empty_source")
    return out


async def fetch(name, day):
    cls = contract(name)
    lo = interval(name, day).strftime("%Y%m%d")
    if name == BOND:
        t = cls(db_connection=object())
        raw = await t.fetch_batch(dict(start_date=lo))
    else:
        from alphahome.common.config_manager import get_tushare_token
        from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI

        t = cls(db_connection=object(), api=TushareAPI(get_tushare_token()))
        args = (
            {
                "ts_code": "DR007.IB",
                "start_date": lo,
                "end_date": day.strftime("%Y%m%d"),
            }
            if name == DR
            else {}
        )
        raw = await t.api.query(
            t.api_name,
            fields=list(t.fields),
            max_pages=3,
            limit=2000,
            max_retries=1,
            **args,
        )
    if raw is None or raw.empty:
        raise ValueError("missing_response")
    archive = raw.to_json(orient="split", date_format="iso", double_precision=15)
    frame = t.process_data(
        raw.rename(columns=t.column_mapping) if name == DR else raw.copy()
    )
    return archive, normalize(name, frame, day)


def existing(q, name, day):
    cls = contract(name)
    fields = list(cls.schema_def)
    keys = cls.primary_keys
    q.execute(
        f"select {','.join(fields)} from {TABLE[name]} where {DATE[name]} between %s and %s order by {','.join(keys)}",
        (interval(name, day), day),
    )
    data = {}
    for row in q:
        key = tuple(row[fields.index(k)] for k in keys)
        if key in data:
            raise ValueError("duplicate_target")
        data[key] = row
    return data


def digest(rows):
    return fingerprint([rows[k] for k in sorted(rows)])


def additions(name, before, a, b):
    if not before or digest(a) != digest(b) or before.keys() - a.keys():
        raise ValueError("partial_or_unstable")
    if any(before[k] != a[k] for k in before):
        raise ValueError("revision_requires_review")
    delta = sorted(a.keys() - before.keys())
    if len(delta) > {CPI: 1, BOND: 48, DR: 10}[name]:
        raise ValueError("unexpected_backlog")
    if name == BOND:
        for dt, country, _ in delta:
            if {term for d, c, term in a if d == dt and c == country} != {
                "2y",
                "5y",
                "10y",
                "30y",
            }:
                raise ValueError("incomplete_yield_curve")
    return [a[k] for k in delta]


def rate_check(q):
    q.execute("""with expected as (
          select date as trade_date,max(yield) filter(where country='CN' and term='10y') cn,
                 max(yield) filter(where country='US' and term='10y') us
          from akshare.macro_bond_rate group by date)
        select count(*),count(*) filter(where e.trade_date is null or m.trade_date is null
                 or cn is distinct from m.cn_10y or us is distinct from m.us_10y
                 or (cn-us) is distinct from m.cnus_spread_10y or
                  ((cn is null or us is null) and (m.cnus_spread_10y_pctl_1y is not null or m.cnus_spread_10y_pctl_3y is not null))),
                 count(*)-count(distinct trade_date)
         from expected e full join features.mv_macro_rate_daily m using(trade_date)""")
    n, bad, repeated = q.fetchone()
    return dict(rows=n, bad=bad, duplicates=repeated)


def snapshot_view(q, store):
    q.execute("select * from features.mv_macro_rate_daily order by trade_date")
    return put(store, dict(fields=[f.name for f in q.description], rows=q.fetchall()))


def stage(q, name, day, prior, candidate, delta):
    relation = TABLE[name]
    q.execute(f"lock table {relation} in share row exclusive mode")
    if digest(existing(q, name, day)) != prior:
        raise ValueError("target_drift")
    if delta:
        fields = ",".join(contract(name).schema_def)
        execute_values(
            q, f"insert into {relation} ({fields}) values %s", delta, page_size=100
        )
        if q.rowcount != len(delta):
            raise ValueError("unexpected_rows")
    if digest(existing(q, name, day)) != candidate:
        raise ValueError("transaction_readback")
    if name == BOND:
        before = rate_check(q)
        if delta or before["bad"] or before["duplicates"]:
            q.execute("refresh materialized view features.mv_macro_rate_daily")
        current = rate_check(q)
        if current["bad"] or current["duplicates"] or not current["rows"]:
            raise ValueError("wrong_rate_projection")
        return dict(prior=before, after=current)
    return {}


def guard():
    if not time(3, 30) <= now().time() < time(4, 10):
        raise ValueError("outside_macro_window")


def recover(path, domain, target):
    for f in path.glob("*/pending.json"):
        verified = f.with_name("verified.json")
        if verified.exists():
            continue
        receipt = read(f)
        if receipt["target"] != target or receipt["domain"] != domain:
            raise ValueError("wrong_pending_identity")
        day = date.fromisoformat(receipt["day"])
        with snapshot(timeout=90) as q:
            if (
                schema(q) != target
                or digest(existing(q, domain, day)) != receipt["candidate"]
            ):
                raise ValueError("uncertain_macro_commit")
            if domain == BOND:
                mv = rate_check(q)
                if mv["bad"] or mv["duplicates"] or not mv["rows"]:
                    raise ValueError("unknown_rate_commit")
        save(verified, dict(**receipt, recovered_at=now()))


def process(path, name, day, plan, target, execute):
    store = path.parent.parent / "archive"
    if execute:
        guard()
        recover(path.parent, name, target)
    responses = []
    for n in range(2):

        async def call():
            return await asyncio.wait_for(fetch(name, day), 150)

        raw, data = asyncio.run(call())
        proof = put(
            store,
            dict(
                name=name,
                day=day,
                at=now(),
                raw=raw,
                parsed=[data[k] for k in sorted(data)],
            ),
        )
        save(path / f"source_{n}.json", dict(proof=proof, rows=len(data)))
        responses.append(data)
    with snapshot(timeout=90) as q:
        if schema(q) != target:
            raise ValueError("macro_target")
        before = existing(q, name, day)
        old_mv = snapshot_view(q, store) if name == BOND else None
        previous_checks = rate_check(q) if name == BOND else None
    prior = put(store, [before[k] for k in sorted(before)])
    new = digest(responses[0])
    item = dict(
        domain=name,
        day=day,
        target=target,
        prior=prior,
        candidate=new,
        view=old_mv,
        view_check=previous_checks,
        plan_hash=plan["plan_hash"],
    )
    save(path / "evidence.json", item)
    delta = additions(name, before, *responses)
    item.update(count=len(delta), delta=put(store, delta))
    save(path / "delta.json", item)
    if not execute:
        return dict(state="preview", **item)
    guard()
    verify_plan(plan)
    with closing(
        psycopg2.connect(
            **local_target(),
            application_name="alphahome_macro_intake",
            connect_timeout=8,
        )
    ) as db:
        with db, db.cursor() as q:
            q.execute(
                "set local lock_timeout='2s';set local statement_timeout='125s';set local timezone='Asia/Shanghai'"
            )
            q.execute(
                "select pg_try_advisory_xact_lock(hashtext('alphahome_macro_intake'))"
            )
            if not q.fetchone()[0] or schema(q) != target:
                raise ValueError("busy_or_target_drift")
            if name == BOND and snapshot_view(q, store) != old_mv:
                raise ValueError("mv_changed")
            result = stage(q, name, day, prior, new, delta)
            save(path / "pending.json", dict(**item, view_result=result))
    with snapshot(timeout=90) as q:
        if schema(q) != target or digest(existing(q, name, day)) != new:
            raise ValueError("commit_readback")
        if name == BOND:
            if rate_check(q) != result["after"]:
                raise ValueError("view_commit_readback")
            result["archive"] = snapshot_view(q, store)
    final = dict(state="verified", **item, view_result=result, at=now())
    save(path / "verified.json", final)
    return final


def run_macro(root, target, *, execute=False):
    root = Path(root)
    if execute:
        guard()
    day = now().date() - timedelta(days=1)
    plan = resolve("macro", day, origin="windows")
    if (
        [u["name"] for u in plan["units"]] != ["macro", "rates"]
        or set(plan["units"][0]["targets"]) != set(TABLE.values())
        or plan["units"][1]["targets"] != [MV]
    ):
        raise ValueError("macro_scope")
    with exclusive(root / "locks" / "macro"):
        attempt = ("scheduled_" if execute else "preview_") + uuid.uuid4().hex
        folder = root / "macro"
        result = dict(
            attempt=attempt,
            started=now(),
            cutoff=day,
            plan_hash=plan["plan_hash"],
            action="macro",
            execute=execute,
            results={},
        )
        save(folder / "runs" / attempt / "plan.json", plan)
        for name in TABLE:
            path = folder / name / attempt
            try:
                result["results"][name] = process(
                    path, name, day, plan, target, execute
                )
            except Exception as e:
                result["results"][name] = dict(
                    state="blocked",
                    error=type(e).__name__,
                    reason=(
                        str(e)
                        if type(e) is ValueError
                        and str(e)
                        in {
                            "partial_or_unstable",
                            "revision_requires_review",
                            "unexpected_backlog",
                            "incomplete_yield_curve",
                            "uncertain_macro_commit",
                            "wrong_rate_projection",
                            "numeric_precision",
                        }
                        else "review"
                    ),
                )
            save(folder / "runs" / attempt / "receipt.json", result)
        result.update(
            finished=now(),
            state=(
                "partial"
                if any(r["state"] == "blocked" for r in result["results"].values())
                else "completed"
            ),
        )
        save(folder / "runs" / attempt / "receipt.json", result)
        save(
            root / "last" / ("task_macro.json" if execute else "preview_macro.json"),
            result,
        )
        return result
