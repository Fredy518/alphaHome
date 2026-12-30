"""Narrow, insert-only reconciliation of late net asset values.

Use the same AlphaHome provider and column set as the daily collection.
Overwrites, identifier conflicts and partial pages are outside this writer.
"""

from __future__ import annotations
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import asyncio
import re
from .local import fingerprint, now, save, read, local_target, snapshot
from .vault import put, get

COLUMNS = (
    "ts_code",
    "ann_date",
    "nav_date",
    "unit_nav",
    "accum_nav",
    "accum_div",
    "net_asset",
    "total_netasset",
    "adj_nav",
)
SCALES = (6, 6, 6, 3, 3, 6)


def normalized(raw, day, today):
    import pandas as pd

    values = {}
    for row in raw:
        code, ann, nav, *numbers = row
        if (
            not re.fullmatch(r"[A-Za-z0-9]+[.](OF|SZ|SH|BJ)", str(code))
            or code in values
            or len(numbers) != 6
        ):
            raise ValueError("nav_invalid_or_duplicate_key")
        if str(nav) != day.strftime("%Y%m%d"):
            raise ValueError("nav_outside_request")
        published = datetime.strptime(str(ann), "%Y%m%d").date()
        if published < day or published > today:
            raise ValueError("nav_announcement_outside_range")
        nums = []
        for n, scale in zip(numbers, SCALES):
            if n is None or pd.isna(n):
                nums.append(None)
            else:
                val = Decimal(str(n))
                if not val.is_finite():
                    raise ValueError("nonfinite_nav")
                nums.append(
                    val.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
                )
        if nums[0] is None or nums[0] <= 0:
            raise ValueError("nonpositive_nav")
        values[code] = (code, published, day, *nums)
    if not values:
        raise ValueError("empty_nav")
    return values


async def obtain(day):
    from alphahome.common.config_manager import get_tushare_token
    from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI
    from alphahome.fetchers.tasks.fund.tushare_fund_nav import TushareFundNavTask

    if tuple(TushareFundNavTask.fields) != COLUMNS:
        raise ValueError("nav_provider_contract_changed")
    api = TushareAPI(get_tushare_token())
    frames = []
    for limit in [5000, 4000]:
        data = await asyncio.wait_for(
            api.query(
                TushareFundNavTask.api_name,
                fields=list(COLUMNS),
                nav_date=day.strftime("%Y%m%d"),
                max_pages=12,
                limit=limit,
                max_retries=2,
            ),
            180,
        )
        if data is None or data.empty or set(data.columns) != set(COLUMNS):
            raise ValueError("nav_incomplete_fields")
        frames.append(
            normalized(
                data[list(COLUMNS)].itertuples(index=False, name=None),
                day,
                now().date(),
            )
        )
    return frames


def stored(q, day):
    q.execute(
        "select "
        + ",".join(COLUMNS)
        + " from tushare.fund_nav where nav_date=%s order by ts_code",
        (day,),
    )
    return {r[0]: r for r in q}


def identity(q):
    q.execute("""select current_database(),inet_server_addr()=inet_client_addr(),pg_is_in_recovery(),
       (select system_identifier::text from pg_control_system()),
       (select oid from pg_class where oid='tushare.fund_nav'::regclass)""")
    data = q.fetchone()
    if data[:3] != ("alphadb", True, False):
        raise ValueError("unexpected_target")
    return fingerprint(data)


def delta(before, a, b):
    common = {k for k in a if k in b and a[k] == b[k]}
    new = [a[k] for k in sorted(common - before.keys())]
    issues = dict(
        unstable=len(a.keys() | b.keys()) - len(common),
        stored_not_seen=len(before.keys() - common),
        existing_different=sum(before[k] != a[k] for k in common & before.keys()),
    )
    return new, issues


def preview(root, day):
    from .verification import median_size

    if day >= now().date() or day < now().date() - timedelta(days=14):
        raise ValueError("recent_closed_days_only")
    root = Path(root)
    with snapshot() as q:
        target = identity(q)
        q.execute(
            "select is_open from rawdata.others_calendar where exchange='SSE' and cal_date=%s",
            (day,),
        )
        if q.fetchall() != [(1,)]:
            raise ValueError("not_trading_day")
    a, b = asyncio.run(obtain(day))
    with snapshot() as q:
        if target != identity(q):
            raise ValueError("target_changed")
        before = stored(q, day)
        median = median_size(q, "tushare.fund_nav", "nav_date", day)
    additions, issues = delta(before, a, b)
    if median is None or not (
        median * 0.65 <= len(a) <= median * 1.25
        and median * 0.65 <= len(b) <= median * 1.25
    ):
        raise ValueError("unexpected_source_volume")
    plan = dict(
        day=day.isoformat(),
        at=now().isoformat(),
        target=target,
        before=put(root, before),
        pass_a=put(root, a),
        pass_b=put(root, b),
        additions=put(root, additions),
        source_count=[len(a), len(b)],
        stored_count=len(before),
        insert_count=len(additions),
        issues=issues,
        median=median,
    )
    key = put(root, plan)
    save(root / "plans" / (key + ".json"), plan)
    return dict(plan=key, **plan)


def insert_verified(q, day, before, rows):
    from psycopg2.extras import execute_values

    if not rows:
        return 0
    if any(str(r[2]) != day.isoformat() or r[0] in before for r in rows) or len(
        set(r[0] for r in rows)
    ) != len(rows):
        raise ValueError("invalid_delta")
    q.execute(
        "create temp table incoming_nav (like tushare.fund_nav including defaults) on commit drop"
    )
    execute_values(
        q,
        "insert into incoming_nav (" + ",".join(COLUMNS) + ") values %s",
        rows,
        page_size=1500,
    )
    q.execute(
        """select count(*),count(distinct ts_code),count(*) filter(where unit_nav is null
            or unit_nav<=0 or unit_nav>='Infinity'::numeric or nav_date<>%s or ann_date is null
            or ann_date<nav_date or ann_date>current_date) from incoming_nav""",
        (day,),
    )
    if q.fetchone() != (len(rows), len(rows), 0):
        raise ValueError("staging_failed")
    fields = ",".join(COLUMNS)
    q.execute(
        "insert into tushare.fund_nav ("
        + fields
        + ") select "
        + fields
        + " from incoming_nav"
    )
    if q.rowcount != len(rows):
        raise RuntimeError("count_mismatch")
    after = stored(q, day)
    if fingerprint(after) != fingerprint({**before, **{r[0]: r for r in rows}}):
        raise RuntimeError("readback_mismatch")
    return len(rows)


def apply(root, plan_id):
    import psycopg2

    root = Path(root)
    plan = get(root, plan_id)
    day = date.fromisoformat(plan["day"])
    age = now() - datetime.fromisoformat(plan["at"])
    if not timedelta(0) <= age <= timedelta(minutes=45) or day >= now().date():
        raise ValueError("expired")
    rows = get(root, plan["additions"])
    before = get(root, plan["before"])
    expected, issues = delta(
        before, get(root, plan["pass_a"]), get(root, plan["pass_b"])
    )
    if (
        rows != expected
        or issues != plan["issues"]
        or not rows
        or plan["insert_count"] != len(rows)
        or issues["unstable"]
        or issues["stored_not_seen"]
    ):
        raise ValueError("no_verified_delta")
    receipt = root / "receipts" / (plan_id + ".json")
    expected_hash = fingerprint({**before, **{r[0]: r for r in rows}})
    db = psycopg2.connect(
        **local_target(), application_name="alphahome_nav_reconcile", connect_timeout=10
    )
    try:
        with db, db.cursor() as q:
            q.execute(
                "set local lock_timeout='2s';set local statement_timeout='90s';set local timezone='Asia/Shanghai'"
            )
            q.execute(
                "select pg_try_advisory_xact_lock(hashtext('alphahome_fund_pools'))"
            )
            if not q.fetchone()[0] or identity(q) != plan["target"]:
                raise ValueError("target_or_owner_changed")
            q.execute("lock table tushare.fund_nav in share row exclusive mode")
            current = stored(q, day)
            if fingerprint(current) == expected_hash:
                status = "already_applied"
            else:
                if fingerprint(current) != fingerprint(before) or receipt.exists():
                    raise ValueError("drift_or_pending_commit")
                save(
                    receipt,
                    dict(
                        state="pending",
                        expected_hash=expected_hash,
                        day=day,
                        plan=plan_id,
                    ),
                )
                insert_verified(q, day, current, rows)
                status = "inserted"
    finally:
        db.close()
    with snapshot() as q:
        if (
            identity(q) != plan["target"]
            or fingerprint(stored(q, day)) != expected_hash
        ):
            raise RuntimeError("committed_readback_mismatch")
    final = dict(
        state="verified",
        status=status,
        plan=plan_id,
        day=day,
        at=now(),
        after_hash=expected_hash,
        rows=len(rows),
        original=len(before),
        overwrites=0,
    )
    if not receipt.exists() or read(receipt).get("state") != "verified":
        save(receipt, final)
    return final
