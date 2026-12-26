"""Closed-month WSS snapshots. Keep Tokyo on its own exchange calendar."""

import asyncio
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from alphahome.common.collection_retry import NonRetryableCollectionError
from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.wind import wind_excel
from alphahome.fetchers.tasks.macro.global_allocation_daily import DailyWindowTask

SH = ZoneInfo("Asia/Shanghai")
FIRST_END = date(2026, 12, 31)
BUDGET = {"bond_risk": 4, "global_value": 6, "global_value_ext": 9, "global_value_jp": 3}
CACHE = Path.home() / ".alphahome" / "wind_p0" / "cache"

# Do not mistake the latest available row of a lagging feed for a month-end.
DATES = """
WITH domestic AS (
    SELECT max(cal_date) FILTER (WHERE is_open=1) AS d FROM rawdata.others_calendar
    WHERE exchange='SSE' AND cal_date BETWEEN $1::date AND $2::date
    HAVING count(DISTINCT cal_date) = extract(day FROM $2::date)
), overseas AS (
    SELECT max(h.date) AS d
    FROM rawdata.global_exchange_sessions h JOIN rawdata.global_exchange_sessions u USING(date)
    WHERE h.series_id='XHKG' AND u.series_id='XNYS' AND h.date BETWEEN $1 AND $2
    AND (SELECT count(DISTINCT series_id) FROM rawdata.global_exchange_sessions
         WHERE series_id IN ('XNYS','XHKG') AND date >= $2)=2
), tokyo AS (
    SELECT max(date) AS d FROM rawdata.global_exchange_sessions
    WHERE series_id='XTKS' AND date BETWEEN $1 AND $2
    AND EXISTS (SELECT 1 FROM rawdata.global_exchange_sessions
                WHERE series_id='XTKS' AND date >= $2)
)
SELECT domestic.d AS bond_risk,
    CASE WHEN (SELECT count(DISTINCT ts_code) FROM rawdata.index_global
        WHERE ts_code IN ('HSI','SPX') AND trade_date=overseas.d AND close>0)=2
        THEN overseas.d END AS global_value,
    CASE WHEN EXISTS (SELECT 1 FROM rawdata.global_reference_indices
                      WHERE series_id='^NDX' AND date=overseas.d AND value>0)
          AND EXISTS (SELECT 1 FROM rawdata.index_global
                      WHERE ts_code='HKTECH' AND trade_date=overseas.d AND close>0)
          AND EXISTS (SELECT 1 FROM rawdata.global_asset_history
                      WHERE series_id='HSCEI.HI' AND date=overseas.d AND value>0)
        THEN overseas.d END AS global_value_ext,
    CASE WHEN EXISTS (SELECT 1 FROM rawdata.index_global
                      WHERE ts_code='N225' AND trade_date=tokyo.d AND close>0)
        THEN tokyo.d END AS global_value_jp
FROM domestic CROSS JOIN overseas CROSS JOIN tokyo
"""
STATE = """
SELECT count(*) AS n,
       (SELECT obs_date FROM wind.p0_request WHERE profile=$1 AND month_end=$2) AS claimed
FROM wind.p0_observation WHERE profile=$1 AND obs_date=$3
"""
CLAIM = """
INSERT INTO wind.p0_request(profile,month_end,obs_date,expected_values)
SELECT $1::text,$2::date,$3::date,$4::smallint
WHERE NOT EXISTS (SELECT 1 FROM wind.p0_observation WHERE profile=$1 AND obs_date=$3)
ON CONFLICT DO NOTHING RETURNING obs_date
"""
INSERT = """
INSERT INTO wind.p0_observation
(profile,obs_date,code,field,value,unit,source,observed_at,provider_updated)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
"""


def now_sh():
    return datetime.now(SH)


def last_month(now):
    return now.astimezone(SH).date().replace(day=1) - timedelta(days=1)


def check_definition(definitions, group, stamp):
    plan = wind_excel.snapshot_plan(group, stamp)
    expected = {(v["code"], v["field"], v["unit"], plan["api"]) for v in plan["cells"]}
    actual = {
        (d["code"], d["field"], d["unit"], d["api"])
        for d in definitions
        if d["profile"] == group
    }
    if (
        actual != expected
        or len(expected) != BUDGET[group]
        or plan["values"] != BUDGET[group]
    ):
        raise RuntimeError(f"{group} 字段定义或预算发生变化，已阻止取数")


@task_register()
class WindP0Observation(DailyWindowTask):
    name = "wind_p0_observation"
    table_name = "p0_observation"
    data_source = "wind"
    description = "Wind P0 债券风险与六只海外指数估值（每月最多22个单值，EDB由共享归档提供）"
    primary_keys = ["profile", "obs_date", "code", "field"]
    date_column = "obs_date"
    default_start_date = "20261201"
    default_max_retries = 1
    default_concurrent_limit = 1
    default_stream_batches = True
    default_stream_update_types = (UpdateTypes.SMART,)
    default_continue_on_stream_batch_failure = True
    default_stream_save_batch_size = 1
    allow_partial_batch_save = False

    async def _determine_date_range(self):
        self._smart_skip_reason = None
        self._plan_review_issues = []
        self._plan_review_items = []
        self._plan_states = {}
        end = last_month(now_sh())
        return {
            "start_date": end.replace(day=1).strftime("%Y%m%d"),
            "end_date": end.strftime("%Y%m%d"),
        }

    async def get_batch_list(self, **kwargs):
        self._plan_review_issues = []
        self._plan_review_items = []
        self._plan_states = {}
        if kwargs.get("update_type", self.update_type) != UpdateTypes.SMART:
            self._smart_skip_reason = "仅允许智能增量，禁用全量和历史回补"
            return []
        now = now_sh()
        end = last_month(now)
        if end < FIRST_END:
            self._smart_skip_reason = "尚未到首个采集月，首期为2026年12月，次月检查"
            return []
        await self._ensure_table_exists()
        dates = dict(await self.db.fetch_one(DATES, end.replace(day=1), end))
        definitions = await self.db.fetch("SELECT * FROM wind.p0_definition")
        batches, skipped = [], []
        for group, budget in BUDGET.items():
            stamp = dates[group]
            if stamp is None:
                self._plan_states[group] = "waiting_upstream"
                skipped.append(f"{group} 等待日历或收盘价")
                continue
            check_definition(definitions, group, stamp)
            state = await self.db.fetch_one(STATE, group, end, stamp)
            if state["n"] == budget:
                self._plan_states[group] = "committed"
                skipped.append(f"{group} 已入库")
                continue
            key = CACHE / f"{group}_{stamp}"
            cached = key.with_suffix(".json").is_file()
            if (
                state["n"]
                or (state["claimed"] and state["claimed"] != stamp)
                or (
                    not cached
                    and (state["claimed"] or key.with_suffix(".sent").exists())
                )
            ):
                issue = f"{group} {stamp} 不完整或已有请求记录，停止重取，请核查"
                self.logger.warning(issue)
                self._plan_states[group] = "claimed_unfinished"
                self._plan_review_issues.append(issue)
                self._plan_review_items.append(
                    {"task": self.name, "key": f"{group}:{stamp.isoformat()}", "message": issue}
                )
                skipped.append(issue)
                continue
            self._plan_states[group] = "cached_recovery" if cached else "pending"
            batches.append(
                dict(profile=group, month_end=end, obs_date=stamp, cached=cached)
            )
        if not batches:
            self._smart_skip_reason = "，".join(skipped)
        return batches

    async def fetch_batch(self, params, stop_event=None):
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        group, stamp, end = params["profile"], params["obs_date"], params["month_end"]
        now = now_sh()
        if (
            self.update_type != UpdateTypes.SMART
            or end != last_month(now)
            or end < FIRST_END
            or not end.replace(day=1) <= stamp <= end
            or group not in BUDGET
        ):
            raise ValueError("P0 采集窗口无效")
        budget = 0
        if not params["cached"]:
            budget = BUDGET[group]
            # Independently committed before the Excel call. No deletion on failure.
            if not await self.db.fetch_one(CLAIM, group, end, stamp, budget):
                raise NonRetryableCollectionError(f"{group} 已有数据或请求，不重复调用")
            try:
                data = await asyncio.to_thread(
                    wind_excel.snapshot, group, stamp, cache_dir=CACHE, max_values=budget
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise NonRetryableCollectionError(
                    f"{group} {stamp} 已消耗配额占位后取数失败 ({type(exc).__name__}): {exc}"
                ) from exc
        else:
            data = await asyncio.to_thread(
                wind_excel.snapshot, group, stamp, cache_dir=CACHE, max_values=budget
            )
        if (
            len(data) != BUDGET[group]
            or set(data["group"]) != {group}
            or set(data.date) != {stamp.isoformat()}
        ):
            raise ValueError("快照日期、分组或条数错误")
        return data.rename(columns={"group": "profile", "api": "source"}).assign(
            obs_date=stamp
        )

    async def _save_to_database(self, data, stop_event=None, **kwargs):
        # One transaction per complete snapshot. Never upsert over a first observation.
        rows = []
        for (group, stamp), frame in data.groupby(["profile", "obs_date"]):
            plan = wind_excel.snapshot_plan(group, stamp)
            keys = {(c["code"], c["field"], c["unit"]) for c in plan["cells"]}
            if len(frame) != BUDGET[group] or keys != set(
                zip(frame.code, frame.field, frame.unit)
            ):
                raise ValueError(f"{group} 快照缺项或口径变化")
            for r in frame.itertuples(index=False):
                published = getattr(r, "provider_updated", None)
                rows.append(
                    (
                        group,
                        stamp,
                        r.code,
                        r.field,
                        float(r.value),
                        r.unit,
                        r.source,
                        datetime.fromisoformat(r.observed_at),
                        None if pd.isna(published) else str(published),
                    )
                )
        if not rows or len(rows) != len(data):
            raise ValueError("快照缺失分组或日期")
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        async with self.db.transaction() as conn:
            await conn.executemany(INSERT, rows)
        return len(rows)
