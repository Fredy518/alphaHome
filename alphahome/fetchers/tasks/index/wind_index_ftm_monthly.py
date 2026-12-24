"""One SMART month-end snapshot, at most 47 indices by three WSS fields."""

import asyncio
from datetime import date, datetime, timedelta
from pathlib import Path

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.wind.index_ftm import (
    CODES,
    FIELDS,
    SH,
    BROAD,
    SW_L1,
    assemble,
    get_cells,
    keys_for,
)
from alphahome.fetchers.tasks.macro.global_allocation_daily import DailyWindowTask

CACHE = Path.home() / ".alphahome" / "wind_index_ftm" / "cache"
FIRST = date(2026, 12, 1)
DUE = """
WITH months AS (
 SELECT (date_trunc('month',cal_date)+interval '1 month - 1 day')::date AS month_end,
        max(cal_date) FILTER(WHERE is_open=1) AS trade_date, count(distinct cal_date) AS days
 FROM rawdata.others_calendar
 WHERE exchange='SSE' AND cal_date >= $1 AND cal_date <= $2 GROUP BY 1
)
SELECT month_end, trade_date FROM months
WHERE days=extract(day from month_end) AND trade_date<=$3
ORDER BY month_end DESC LIMIT 1
"""

STATE = """
SELECT ARRAY(SELECT ts_code FROM wind.index_ftm_monthly WHERE trade_date=$2) AS present,
      (SELECT requested_codes FROM wind.index_ftm_monthly_request WHERE month_end=$1 AND trade_date=$2) AS claimed,
      EXISTS(SELECT 1 FROM wind.index_ftm_monthly_request WHERE month_end=$1 AND trade_date<>$2) AS moved
"""
CLAIM = """
INSERT INTO wind.index_ftm_monthly_request(month_end,trade_date,requested_codes)
SELECT $1::date,$2::date,$3::text[] WHERE
 (SELECT array_agg(u.ts_code::text ORDER BY u.ts_code) FROM wind.index_ftm_universe u
   WHERE NOT EXISTS(SELECT 1 FROM wind.index_ftm_monthly m
     WHERE m.trade_date=$2 AND m.ts_code=u.ts_code)) =
 (SELECT array_agg(code ORDER BY code) FROM unnest($3::text[]) AS v(code))
ON CONFLICT DO NOTHING RETURNING month_end
"""
INSERT = """INSERT INTO wind.index_ftm_monthly
 (trade_date,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at)
 VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING"""


def latest_window(now):
    now = now.astimezone(SH)
    day = now.date()
    first = day.replace(day=1)
    prior = first - timedelta(days=1)
    month_end = (first + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    return (
        max(FIRST, prior.replace(day=1)),
        month_end,
        day if now.hour >= 18 else day - timedelta(days=1),
    )


def now_sh():
    return datetime.now(SH)


def validate_scope(rows):
    actual = {r["ts_code"]: r["category"] for r in rows}
    if (
        len(rows) != 47
        or len(BROAD) != 16
        or len(SW_L1) != 31
        or len(actual) != 47
        or actual != {c: ("broad" if c in BROAD else "sw_l1") for c in CODES}
    ):
        raise ValueError("指数清单与正式库不一致，停止调用 Wind")


@task_register()
class WindIndexFtmMonthly(DailyWindowTask):
    name = "wind_index_ftm_monthly"
    table_name = "index_ftm_monthly"
    data_source = "wind"
    domain = "index"
    description = "16个宽基和31个申万一级行业月末盈利预期（每月最多141个单值）"
    primary_keys = ["trade_date", "ts_code"]
    date_column = "trade_date"
    default_start_date = "20261201"
    default_max_retries = 1
    default_concurrent_limit = 1
    schema_def = {
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        "ts_code": {"type": "VARCHAR(16)", "constraints": "NOT NULL"},
        **{
            key: {"type": "DOUBLE PRECISION", "constraints": "NOT NULL"}
            for key in FIELDS
        },
        "ftm_pe": {"type": "DOUBLE PRECISION"},
        "observed_at": {"type": "TIMESTAMPTZ", "constraints": "NOT NULL"},
    }

    async def get_batch_list(self, **kwargs):
        if (
            self.update_type != UpdateTypes.SMART
            or kwargs.get("update_type", self.update_type) != UpdateTypes.SMART
        ):
            self._smart_skip_reason = "常态任务仅允许智能增量"
            return []
        candidate = await self.db.fetch_one(DUE, *latest_window(now_sh()))
        if not candidate:
            self._smart_skip_reason = "尚无可用的已收盘月末快照"
            return []
        stamp, end = candidate["trade_date"], candidate["month_end"]
        validate_scope(
            await self.db.fetch("SELECT ts_code,category FROM wind.index_ftm_universe")
        )
        state = await self.db.fetch_one(STATE, end, stamp)
        present = set(state["present"])
        if state["moved"] or not present.issubset(CODES):
            raise RuntimeError("指数范围或交易日与原记录冲突")
        if len(present) == len(CODES):
            self._smart_skip_reason = "该月47只指数均已保存"
            return []
        missing = [c for c in CODES if c not in present]
        codes = state["claimed"]
        path = CACHE / f"{stamp}.json"
        if codes is not None:
            if not path.exists() or not set(missing).issubset(codes):
                raise RuntimeError(f"{stamp} 已发起请求且回执不可用，不重复调用 Wind")
        elif path.exists() or path.with_suffix(".sent").exists():
            raise RuntimeError("数据库和本地请求记录不一致，停止取数")
        return [
            dict(
                month_end=end,
                trade_date=stamp,
                codes=codes or missing,
                cached=codes is not None,
                missing=missing,
            )
        ]

    async def fetch_batch(self, params, stop_event=None):
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        stamp, end = params["trade_date"], params["month_end"]
        codes = params["codes"]
        keys = keys_for(stamp, codes)
        if self.update_type != UpdateTypes.SMART or end < FIRST:
            raise ValueError("常态任务不能回填历史")
        await self._ensure_table_exists(stop_event=stop_event)
        if not await self.db.rawdata_mapping_matches(
            self.table_name, "wind", self.table_name
        ):
            raise RuntimeError("rawdata.index_ftm_monthly 未指向 Wind，停止取数")
        due = await self.db.fetch_one(DUE, *latest_window(now_sh()))
        if not due or due["month_end"] != end or due["trade_date"] != stamp:
            raise ValueError("不是当前到期月份")
        if not params["cached"] and not await self.db.fetch_one(
            CLAIM, end, stamp, list(codes)
        ):
            raise RuntimeError("当月已发起请求或缺口已变化，不重复调用 Wind")
        cells = await asyncio.to_thread(
            get_cells, CACHE / f"{stamp}.json", keys, send=not params["cached"]
        )
        rows, issues = assemble(stamp, codes, cells)
        return [r for r in rows if r[1] in params["missing"]], issues

    async def execute(self, stop_event=None, **kwargs):
        # A committed claim protects quota even if Excel, the database or this process fails.
        if (
            self.update_type != UpdateTypes.SMART
            or kwargs.get("update_type", self.update_type) != UpdateTypes.SMART
        ):
            return dict(
                status="expected_skip", task=self.name, rows=0, reason="仅允许智能增量"
            )
        try:
            await self._ensure_table_exists(stop_event=stop_event)
            batches = await self.get_batch_list(**kwargs)
            if not batches:
                return dict(
                    status="expected_no_data",
                    task=self.name,
                    rows=0,
                    reason=self._smart_skip_reason,
                )
            job = batches[0]
            rows, issues = await self.fetch_batch(job, stop_event)
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError
            async with self.db.transaction() as conn:
                if rows:
                    await conn.executemany(INSERT, rows)
                saved = await conn.fetch(
                    """SELECT ts_code,estpe_fy1,west_netprofit_fy1,
                        west_netprofit_ftm,ftm_pe,observed_at FROM wind.index_ftm_monthly WHERE trade_date=$1""",
                    job["trade_date"],
                )
                existing = {r["ts_code"]: tuple(r.values()) for r in saved}
                for r in rows:
                    if existing.get(r[1]) != r[1:]:
                        raise ValueError(f"{r[1]} 回读不一致")
                missing = sorted(set(CODES) - set(existing))
                if missing and not set(missing).issubset(issues):
                    raise RuntimeError("存在未经核验的缺失代码")
            if missing:
                msg = f"原值不完整，保留有效指数，不自动重取。待核查 {issues}"
                self.logger.warning(msg)
                return dict(
                    status="partial_success" if rows else "error",
                    task=self.name,
                    rows=len(rows),
                    error=msg,
                    reason=msg,
                )
            return dict(
                status="success",
                task=self.name,
                rows=len(rows),
                reason=f"{job['trade_date']} 已核验47只指数",
            )
        except Exception as exc:
            self.logger.exception("月末盈利预期采集失败")
            return dict(status="error", task=self.name, rows=0, error=str(exc))
