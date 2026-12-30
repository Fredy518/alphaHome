"""Targeted, append-only recovery of late consolidated statement disclosures."""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
import json
import re

import pandas as pd

from .financial_quality import STATEMENTS


def admissible(payload, code, period, publication, prior, as_of, metric, benchmark):
    """Late dates must be explicit in both feeds. Never change an earlier key."""
    if not (period <= prior < publication <= as_of):
        return False
    if payload.get("ts_code") != code or not re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", code):
        return False
    if (payload.get("end_date"), payload.get("f_ann_date")) != (
        period.isoformat(),
        publication.isoformat(),
    ):
        return False
    if (
        str(payload.get("report_type")) not in {"1", "1.0"}
        or str(payload.get("update_flag")) != "1"
    ):
        return False
    if (
        not payload.get("ann_date")
        or not period <= date.fromisoformat(payload["ann_date"]) <= publication
    ):
        return False
    amount = payload.get(metric)
    if amount is None or benchmark is None:
        return False
    a, b = Decimal(str(amount)), Decimal(str(benchmark))
    return a.is_finite() and b.is_finite() and abs(a - b) <= Decimal("0.01")


def payload_from_row(row):
    result = {}
    for key, value in row.items():
        if pd.isna(value):
            value = None
        elif key.endswith("_date"):
            value = pd.Timestamp(value).date().isoformat()
        elif hasattr(value, "item"):
            value = value.item()
        result[key] = value
    return result


async def append_verified(conn, kind, payload, prior, as_of):
    """Caller supplies a single transaction for the rows and receipt. No upsert."""
    name, metric, reference = STATEMENTS[kind]
    table = "tushare.fina_" + name
    code = payload["ts_code"]
    end = date.fromisoformat(payload["end_date"])
    pub = date.fromisoformat(payload["f_ann_date"])
    source = f'"tushare"."fina_{name}"'
    await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", source)
    values = await conn.fetch(
        """SELECT metric_value FROM tinysoft.fina_pit_ext
           WHERE ts_code=$1 AND report_date=$2 AND ann_date=$3 AND source_table_id=$4
             AND metric_name=$5 FOR SHARE""",
        code,
        end,
        pub,
        kind,
        reference,
    )
    if len(values) != 1 or not admissible(
        payload, code, end, pub, prior, as_of, metric, values[0]["metric_value"]
    ):
        return "evidence_review"
    cols = await conn.fetch(
        """SELECT attname FROM pg_attribute WHERE attrelid=to_regclass($1)
           AND attnum>0 AND NOT attisdropped AND attname<>'update_time' ORDER BY attnum""",
        table,
    )
    names = [r["attname"] for r in cols]
    if set(names) | {"update_flag"} != set(payload) or not all(
        re.fullmatch(r"[a-z_][a-z0-9_]*", f) for f in names
    ):
        raise ValueError("financial revision schema mismatch")
    # Both identifiers and business values must agree on replay.
    body = json.dumps(payload, ensure_ascii=False, allow_nan=False)
    states = await conn.fetch(
        f"""
        SELECT t.f_ann_date, greatest(t.ann_date,t.f_ann_date) available,
               (to_jsonb(t)-'update_time')=(to_jsonb(r)-'update_time') identical,
               t.comp_type=r.comp_type AND t.report_type=r.report_type compatible
        FROM {table} t CROSS JOIN jsonb_populate_record(NULL::{table},$1::jsonb) r
        WHERE t.ts_code=$2 AND t.end_date=$3 ORDER BY available DESC FOR SHARE OF t
    """,
        body,
        code,
        end,
    )
    for row in states:
        if row["f_ann_date"] == pub:
            if row["identical"]:
                return "already_present"
            return "same_key_review"
    if not states or states[0]["available"] != prior or not states[0]["compatible"]:
        return "baseline_changed"
    fields = ",".join(f'"{n}"' for n in names)
    saved = await conn.fetchval(
        f"""
        WITH added AS (
            INSERT INTO {table} ({fields})
            SELECT {fields} FROM jsonb_populate_record(NULL::{table}, $1::jsonb)
            ON CONFLICT (ts_code,end_date,f_ann_date) DO NOTHING RETURNING *
        ), evidence AS (
            SELECT jsonb_build_object('ts_code',ts_code,'end_date',end_date,
                     'f_ann_date',f_ann_date) AS business_key,
                   (to_jsonb(a)-'update_time') || jsonb_build_object('update_flag','1') AS payload
            FROM added a
        )
        INSERT INTO tushare.financial_source_observation
          (source_table,business_key,writer_timezone,payload_hash,payload,observation_role)
        SELECT $2,business_key,current_setting('TimeZone'),md5(payload::text),payload,
               'incoming_received' FROM evidence RETURNING observation_id
    """,
        body,
        source,
    )
    if saved is None:
        raise RuntimeError("financial version changed during admission")
    return "inserted"


async def recover_recent(db, requests, factory, as_of, stop_event=None):
    """Run only after a complete successful financial collection. Bound recurring API use."""
    tasks, rows, deferred = {}, [], []
    by_api = {s[0] + "_vip": k for k, s in STATEMENTS.items()}
    # Preserve room for non-core revisions when repeated date-only mismatches
    # exceed the work budget. Rotate over a stable ordering across days.
    queues = ([], [])
    for r in requests:
        pub = date.fromisoformat(r["expected_publication"])
        if not as_of - timedelta(days=30) <= pub <= as_of:
            deferred.append(r)
            continue
        queues[int(r["reason"] == "match")].append(r)
    budget = 60
    first = min(len(queues[0]), max(45, budget - len(queues[1])))
    selected = []
    for group, slots in zip(queues, (first, budget - first)):
        if not group:
            continue
        group.sort(
            key=lambda r: (
                r["expected_publication"],
                r["ts_code"],
                r["period"],
                r["api"],
            )
        )
        offset = (as_of.toordinal() * slots) % len(group)
        rotated = group[offset:] + group[:offset]
        selected.extend(rotated[:slots])
        deferred.extend(rotated[slots:])
    for r in selected:
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError()
        kind = by_api[r["api"]]
        label = "tushare_fina_" + STATEMENTS[kind][0]
        if label not in tasks:
            tasks[label] = await factory.create_task_instance(
                label, update_type="smart"
            )
        task = tasks[label]
        if task.db is not db:
            raise ValueError("wrong database in late disclosure replay")
        params = {k: r[k] for k in ("ts_code", "period", "report_type")}
        frame = await task.fetch_batch(params, stop_event=stop_event)
        item = dict(r, status="no_exact_version")
        rows.append(item)
        if frame is None or frame.empty:
            continue
        if (
            len(frame) >= task.page_size
            or set(frame.ts_code) != {r["ts_code"]}
            or set(pd.to_datetime(frame.end_date).dt.strftime("%Y%m%d"))
            != {r["period"]}
        ):
            item["status"] = "unexpected_response"
            continue
        part = frame.loc[pd.to_datetime(frame.f_ann_date).dt.date == pub].copy()
        if len(part) != 1:
            if len(part):
                item["status"] = "ambiguous"
            continue
        checked = await task._process_validate_stream_frame(
            part, params=params, stop_event=stop_event, runtime_kwargs={}
        )
        if not checked["validation"] or len(checked["data"]) != 1:
            item["status"] = "invalid"
            continue
        payload = payload_from_row(checked["data"].iloc[0])
        if (
            payload.get("ts_code") != r["ts_code"]
            or payload.get("f_ann_date") != pub.isoformat()
            or payload.get("end_date") != date.fromisoformat(r["period"]).isoformat()
        ):
            raise ValueError("late statement identity drift")
        item["pending"] = (kind, payload, date.fromisoformat(r["old_publication"]))
    if any("pending" in r for r in rows):
        async with db.transaction() as conn:
            for row in rows:
                if stop_event and stop_event.is_set():
                    raise asyncio.CancelledError()
                if "pending" in row:
                    row["status"] = await append_verified(
                        conn, *row.pop("pending"), as_of
                    )
    return dict(
        counts=dict(Counter(r["status"] for r in rows)),
        reviewed=rows,
        deferred=len(deferred),
    )
