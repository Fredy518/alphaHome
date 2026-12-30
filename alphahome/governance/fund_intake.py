"""Bounded fund intake. Only gaps in already installed date partitions are writable."""

from __future__ import annotations

import asyncio
import re
from decimal import Decimal, ROUND_HALF_UP
from datetime import timedelta
from contextlib import closing
from psycopg2.extras import execute_values
import psycopg2
from .local import local_target, snapshot, save, now, fingerprint
from .vault import put, get
from .verification import median_size
from .nav import identity

COLUMNS = {
    "fund_daily": (
        "ts_code",
        "trade_date",
        "open",
        "high",
        "low",
        "close",
        "pre_close",
        "change",
        "pct_chg",
        "volume",
        "amount",
    ),
    "fund_adjfactor": ("ts_code", "trade_date", "adj_factor"),
    "fund_share": ("ts_code", "trade_date", "fd_share"),
}


def baseline(q, name, day):
    fields = ",".join(COLUMNS[name])
    q.execute(
        f"select {fields} from tushare.{name} where trade_date=%s order by ts_code",
        (day,),
    )
    return {x[0]: x for x in q}


def scopes(q, name):
    q.execute(
        """select column_name,numeric_scale from information_schema.columns where
              table_schema='tushare' and table_name=%s and column_name<>'update_time'""",
        (name,),
    )
    spec = dict(q.fetchall())
    if set(spec) != set(COLUMNS[name]) or any(
        spec[c] is None for c in COLUMNS[name][2:]
    ):
        raise ValueError("installed_columns_changed")
    return spec


def normalize(frame, name, day, spec):
    import pandas as pd

    cols = COLUMNS[name]
    if frame is None or frame.empty or set(frame.columns) != set(cols):
        raise ValueError("partial_fields")
    data = {}
    for code, dt, *values in frame[list(cols)].itertuples(name=None, index=False):
        if (
            not re.fullmatch(r"[0-9]+[.](SH|SZ|BJ)", str(code))
            or code in data
            or pd.Timestamp(dt).date() != day
        ):
            raise ValueError("duplicate_or_unexpected_fund_key")
        amount = []
        for k, value in zip(cols[2:], values):
            if value is None or pd.isna(value):
                if k not in ("change", "pct_chg", "pre_close"):
                    raise ValueError("missing_value:" + k)
                amount.append(None)
                continue
            # fund_daily uses asyncpg COPY of float64 in the existing writer.
            # Half-thousandth turnover boundaries must use its binary source
            # representation, not a second rounding of the displayed string.
            n = (
                Decimal.from_float(float(value))
                if name == "fund_daily" and k == "amount"
                else Decimal(str(value))
            )
            if not n.is_finite():
                raise ValueError("invalid_amount")
            amount.append(
                n.quantize(Decimal(1).scaleb(-spec[k]), rounding=ROUND_HALF_UP)
            )
        if name == "fund_daily":
            op, h, l, c, _, _, _, volume, yuan = amount
            if not (0 < l <= op <= h and l <= c <= h and min(volume, yuan) >= 0):
                raise ValueError("invalid_ohlc")
        elif amount[0] < 0 or (name == "fund_adjfactor" and amount[0] == 0):
            raise ValueError("invalid_share_or_adjustment")
        data[code] = (code, day, *amount)
    return data


async def request(day, names):
    from alphahome.fetchers.tasks import discover_tasks
    from alphahome.common.task_system import UnifiedTaskFactory as factory
    from alphahome.common.constants import UpdateTypes
    from alphahome.common.config_manager import get_database_url

    local_target()
    discover_tasks()
    await factory.initialize(db_url=get_database_url())
    values = {}
    try:
        for name in names:
            task = await factory.create_task_instance(
                "tushare_" + name, update_type=UpdateTypes.SMART
            )
            if task.table_name != name or list(task.primary_keys) != [
                "ts_code",
                "trade_date",
            ]:
                raise ValueError("task_drift")
            params = {"trade_date": day.strftime("%Y%m%d")}
            if name == "fund_adjfactor":
                params = dict(
                    start_date=params["trade_date"], end_date=params["trade_date"]
                )
            values[name] = await asyncio.wait_for(task.fetch_batch(params), timeout=200)
    finally:
        await factory.shutdown()
    return values


def preview(root, day, names):
    names = tuple(names)
    if names not in [("fund_daily", "fund_adjfactor"), ("fund_share",)]:
        raise ValueError("invalid_intake_group")
    if not now().date() - timedelta(days=12) <= day < now().date():
        raise ValueError("recent_closed_only")
    with snapshot() as q:
        tid = identity(q)
        q.execute(
            "select is_open from rawdata.others_calendar where exchange='SSE' and cal_date=%s",
            (day,),
        )
        if q.fetchall() != [(1,)]:
            raise ValueError("not_session")
    data = asyncio.run(request(day, names))
    plan = dict(day=day.isoformat(), target=tid, groups={}, at=now().isoformat())
    with snapshot() as q:
        if identity(q) != tid:
            raise ValueError("db_changed")
        for name in names:
            before = baseline(q, name, day)
            spec = scopes(q, name)
            incoming = normalize(data[name], name, day, spec)
            med = median_size(q, "tushare." + name, "trade_date", day)
            if not med or not 0.93 * med <= len(incoming) <= 1.15 * med:
                raise ValueError("abnormal_volume:" + name)
            if before.keys() - incoming.keys() or any(
                before[k] != incoming[k] for k in before
            ):
                raise ValueError("existing_values_diverge:" + name)
            raw = data[name].to_json(
                orient="split", date_format="iso", double_precision=15, index=False
            )
            plan["groups"][name] = dict(
                before=put(root, before),
                candidate=put(root, incoming),
                source=put(root, raw),
                count=len(incoming),
                prior=len(before),
                median=med,
                contract=fingerprint(spec),
            )
        if "fund_daily" in names and set(data["fund_daily"].ts_code) - set(
            data["fund_adjfactor"].ts_code
        ):
            raise ValueError("unpaired_fund_prices")
    key = put(root, plan)
    save(root / "plans" / (key + ".json"), plan)
    return dict(plan=key, **plan)


def insert(q, name, day, before, after):
    fields = ",".join(COLUMNS[name])
    additions = [after[k] for k in sorted(set(after) - set(before))]
    if any(after.get(k) != v for k, v in before.items()):
        raise ValueError("would_overwrite")
    if not additions:
        return 0
    if any(str(r[1]) != str(day) for r in additions):
        raise ValueError("wrong_date")
    stage = "pending_" + name
    q.execute(
        f"create temp table {stage} (like tushare.{name} including defaults) on commit drop"
    )
    execute_values(q, f"insert into {stage} ({fields}) values %s", additions)
    if name == "fund_share":
        q.execute("""insert into tushare.financial_source_observation
            (source_table,business_key,writer_timezone,payload_hash,payload,observation_role)
            select 'tushare.fund_share',jsonb_build_object('trade_date',trade_date,'ts_code',ts_code),
              current_setting('TimeZone'),md5(payload::text),payload,'incoming_received'
            from (select ts_code,trade_date,jsonb_build_object('ts_code',ts_code,'trade_date',trade_date,'fd_share',fd_share) payload
                  from pending_fund_share) src""")
        if q.rowcount != len(additions):
            raise ValueError("missing_observations")
    q.execute(f"insert into tushare.{name} ({fields}) select {fields} from {stage}")
    if q.rowcount != len(additions) or fingerprint(
        baseline(q, name, day)
    ) != fingerprint(after):
        raise ValueError("insert_mismatch")
    return len(additions)


def apply(root, key):
    from datetime import datetime, date

    plan = get(root, key)
    day = date.fromisoformat(plan["day"])
    if (
        not timedelta(0)
        <= now() - datetime.fromisoformat(plan["at"])
        <= timedelta(minutes=45)
        or day >= now().date()
        or set(plan["groups"]) not in ({"fund_daily", "fund_adjfactor"}, {"fund_share"})
    ):
        raise ValueError("scope_expired")
    receipt = root / "receipts" / (key + ".json")
    inserted = {}
    with closing(
        psycopg2.connect(
            **local_target(),
            connect_timeout=8,
            application_name="alphahome_morning_funds",
        )
    ) as db:
        with db, db.cursor() as q:
            q.execute(
                "set local lock_timeout='2s';set local statement_timeout='90s';set local timezone='Asia/Shanghai'"
            )
            q.execute(
                "select pg_try_advisory_xact_lock(hashtext('alphahome_fund_pools'))"
            )
            if not q.fetchone()[0] or identity(q) != plan["target"]:
                raise ValueError("owner_changed")
            for name, obj in sorted(plan["groups"].items()):
                q.execute(f"lock table tushare.{name} in share row exclusive mode")
                if fingerprint(scopes(q, name)) != obj["contract"]:
                    raise ValueError("schema_changed")
                current = baseline(q, name, day)
                if fingerprint(current) == obj["candidate"]:
                    inserted[name] = 0
                    continue
                if fingerprint(current) != obj["before"] or receipt.exists():
                    raise ValueError("unexpected_write")
                inserted[name] = insert(
                    q, name, day, get(root, obj["before"]), get(root, obj["candidate"])
                )
            if any(inserted.values()):
                save(receipt, dict(state="pending", plan=key, inserted=inserted))
    with snapshot() as q:
        if identity(q) != plan["target"] or not all(
            fingerprint(baseline(q, n, day)) == s["candidate"]
            for n, s in plan["groups"].items()
        ):
            raise ValueError("commit_uncertain")
    result = dict(state="verified", plan=key, inserted=inserted, checked=now())
    if any(inserted.values()) or not receipt.exists():
        save(receipt, result)
    return result
