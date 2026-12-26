"""Issuer-published monthly valuations. Each provider can publish on a different day."""

import asyncio
from datetime import datetime, timedelta
import pandas as pd

from alphahome.common.collection_retry import NonRetryableCollectionError
from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.issuer_valuation import COLUMNS, SH, SOURCES, download
from alphahome.fetchers.tasks.macro.global_allocation_daily import DailyWindowTask

TABLE = "issuer.global_index_valuation_monthly"
COMMITTED = f"SELECT series_id FROM {TABLE} WHERE series_id=$1 AND month_end=$2"
EXISTING = f"""SELECT series_id FROM {TABLE} WHERE month_end=$1
UNION SELECT series_id FROM issuer.valuation_attempt
WHERE month_end=$1 AND check_date=(now() AT TIME ZONE 'Asia/Shanghai')::date"""
PLAN_STATE = f"""SELECT s.series_id,
       (g.series_id IS NOT NULL) AS committed,
       (a.series_id IS NOT NULL) AS claimed,
       a.outcome AS attempt_outcome,
       a.observed_as_of AS observed_as_of
FROM unnest($2::text[]) AS s(series_id)
LEFT JOIN {TABLE} g
  ON g.series_id = s.series_id AND g.month_end = $1
LEFT JOIN issuer.valuation_attempt a
  ON a.series_id = s.series_id
 AND a.month_end = $1
 AND a.check_date = (now() AT TIME ZONE 'Asia/Shanghai')::date"""
PLAN_STATE_LEGACY = f"""SELECT s.series_id,
       (g.series_id IS NOT NULL) AS committed,
       (a.series_id IS NOT NULL) AS claimed,
       NULL::text AS attempt_outcome,
       NULL::date AS observed_as_of
FROM unnest($2::text[]) AS s(series_id)
LEFT JOIN {TABLE} g
  ON g.series_id = s.series_id AND g.month_end = $1
LEFT JOIN issuer.valuation_attempt a
  ON a.series_id = s.series_id
 AND a.month_end = $1
 AND a.check_date = (now() AT TIME ZONE 'Asia/Shanghai')::date"""
MARK_ATTEMPT_OUTCOME = """UPDATE issuer.valuation_attempt
SET outcome = $3, observed_as_of = $4, completed_at = now()
WHERE series_id = $1 AND month_end = $2
  AND check_date = (now() AT TIME ZONE 'Asia/Shanghai')::date"""
CLAIM = f"""INSERT INTO issuer.valuation_attempt(series_id,month_end)
SELECT $1::text,$2::date WHERE NOT EXISTS
(SELECT 1 FROM {TABLE} WHERE series_id=$1 AND month_end=$2)
ON CONFLICT DO NOTHING RETURNING series_id"""
INSERT = f"""INSERT INTO {TABLE} ({",".join(COLUMNS)})
VALUES ({",".join("$" + str(i + 1) for i in range(len(COLUMNS)))})
ON CONFLICT (series_id,month_end) DO NOTHING RETURNING series_id"""


def _is_missing_outcome_column_error(exc: BaseException) -> bool:
    message = str(exc).lower()
    return (
        type(exc).__name__ == "UndefinedColumnError"
        or ("outcome" in message and "does not exist" in message)
        or ("observed_as_of" in message and "does not exist" in message)
        or ("completed_at" in message and "does not exist" in message)
    )


def cutoff():
    return datetime.now(SH).date().replace(day=1) - timedelta(days=1)


@task_register()
class IssuerValuationMonthly(DailyWindowTask):
    name = "issuer_global_index_valuation_monthly"
    table_name = "global_index_valuation_monthly"
    data_source = "issuer"
    description = "STOXX 欧洲600 与三只 MSCI 官方月末估值和前瞻 PE"
    primary_keys = ["series_id", "month_end"]
    date_column = "month_end"
    default_start_date = "20230901"
    default_max_retries = 1
    default_concurrent_limit = 1
    default_stream_batches = True
    default_stream_update_types = (UpdateTypes.SMART,)
    default_continue_on_stream_batch_failure = True
    default_stream_save_batch_size = 1
    allow_partial_batch_save = False

    async def _fetch_plan_state(self, end):
        series_list = list(SOURCES)
        try:
            return await self.db.fetch(PLAN_STATE, end, series_list)
        except Exception as exc:
            if _is_missing_outcome_column_error(exc):
                self.logger.warning(
                    "issuer.valuation_attempt 缺少 outcome/observed_as_of/completed_at 列，"
                    "按旧库模式对未入库占位保守拦截"
                )
                return await self.db.fetch(PLAN_STATE_LEGACY, end, series_list)
            raise

    async def _mark_attempt_outcome(self, series, end, outcome, observed_as_of, conn=None):
        if conn is not None:
            try:
                if hasattr(conn, "transaction"):
                    async with conn.transaction():
                        await conn.execute(
                            MARK_ATTEMPT_OUTCOME, series, end, outcome, observed_as_of
                        )
                else:
                    await conn.execute(
                        MARK_ATTEMPT_OUTCOME, series, end, outcome, observed_as_of
                    )
            except Exception as exc:
                if _is_missing_outcome_column_error(exc):
                    self.logger.warning(
                        "issuer.valuation_attempt 尚未迁移完成证据列，跳过写入 outcome=%s",
                        outcome,
                    )
                    return
                raise
            return
        try:
            await self.db.execute(
                MARK_ATTEMPT_OUTCOME, series, end, outcome, observed_as_of
            )
        except Exception as exc:
            if _is_missing_outcome_column_error(exc):
                self.logger.warning(
                    "issuer.valuation_attempt 尚未迁移完成证据列，跳过写入 outcome=%s",
                    outcome,
                )
                return
            raise

    async def _determine_date_range(self):
        self._smart_skip_reason = None
        self._batch_outcomes = {}
        self._plan_review_issues = []
        self._plan_review_items = []
        self._plan_states = {}
        end = cutoff()
        return {
            "start_date": end.replace(day=1).strftime("%Y%m%d"),
            "end_date": end.strftime("%Y%m%d"),
        }

    async def get_batch_list(self, **kwargs):
        self._plan_review_issues = []
        self._plan_review_items = []
        self._plan_states = {}
        if kwargs.get("update_type", self.update_type) != UpdateTypes.SMART:
            self._smart_skip_reason = "仅允许按月智能增量，历史资料须先独立核验"
            return []
        await self._ensure_table_exists()
        end = cutoff()
        rows = await self._fetch_plan_state(end)
        by_series = {r["series_id"]: r for r in rows}
        jobs = []
        for series in SOURCES:
            state = by_series.get(series)
            if state and state.get("committed"):
                self._plan_states[series] = "committed"
            elif state and state.get("claimed") and state.get("attempt_outcome") == "vendor_no_new_data":
                self._plan_states[series] = "vendor_no_new_data"
            elif state and state.get("claimed"):
                self._plan_states[series] = "claimed_unfinished"
                issue = (
                    f"{series} {end} 今日已有占位但未入库，缺少完成证据，停止重取，请核查"
                )
                self.logger.warning(issue)
                self._plan_review_issues.append(issue)
                self._plan_review_items.append(
                    {"task": self.name, "key": f"{series}:{end.isoformat()}", "message": issue}
                )
            else:
                self._plan_states[series] = "pending"
                jobs.append(dict(series_id=series, month_end=end))
        if not jobs:
            if self._plan_review_issues:
                self._smart_skip_reason = None
            else:
                self._smart_skip_reason = f"{end} 四份月报均已入库或供应商已确认尚无新月报"
        return jobs

    async def fetch_batch(self, params, stop_event=None):
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        series, end = params["series_id"], params["month_end"]
        if (
            self.update_type != UpdateTypes.SMART
            or series not in SOURCES
            or end != cutoff()
        ):
            raise ValueError("不在本次应收月份或范围")
        if not hasattr(self, "_batch_outcomes") or self._batch_outcomes is None:
            self._batch_outcomes = {}
        if not await self.db.fetch_one(CLAIM, series, end):
            if await self.db.fetch_one(COMMITTED, series, end):
                self._batch_outcomes[series] = "already_committed"
                self.logger.info("%s %s 已入库，跳过重复抓取", series, end)
                self._smart_skip_reason = self._smart_skip_reason or f"{end} 月报已入库"
                return pd.DataFrame()
            self._batch_outcomes[series] = "claimed_unfinished"
            raise NonRetryableCollectionError(
                f"{series} {end} 今日已有未完成占位，未入库，禁止重复请求"
            )
        try:
            row = await asyncio.to_thread(download, series)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._batch_outcomes[series] = "claimed_unfinished"
            raise NonRetryableCollectionError(
                f"{series} {end} 已占位但下载失败 ({type(exc).__name__}): {exc}"
            ) from exc
        if row["series_id"] != series or row["month_end"] > end:
            raise ValueError("月报代码或观察月份错误")
        if row["month_end"] < end:
            self._batch_outcomes[series] = "vendor_no_new_data"
            await self._mark_attempt_outcome(
                series, end, "vendor_no_new_data", row["as_of"]
            )
            self.logger.info(
                "%s 尚未发布 %s，已见资料截至 %s", series, end, row["as_of"]
            )
            self._smart_skip_reason = "月报尚未更新，次日复查"
            return pd.DataFrame()
        self._batch_outcomes[series] = "fetched"
        return pd.DataFrame([row], columns=COLUMNS)

    async def _save_to_database(self, data, stop_event=None, **kwargs):
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        if data.empty:
            return 0
        if (
            set(data.month_end) != {cutoff()}
            or data.duplicated(self.primary_keys).any()
        ):
            raise ValueError("重复或越界的官方快照")
        count = 0
        async with self.db.transaction() as conn:
            for row in data.to_dict("records"):
                values = [None if pd.isna(row[k]) else row[k] for k in COLUMNS]
                inserted = bool(await conn.fetchrow(INSERT, *values))
                count += int(inserted)
                if inserted:
                    await self._mark_attempt_outcome(
                        row["series_id"],
                        row["month_end"],
                        "committed",
                        row["as_of"],
                        conn=conn,
                    )
        return count
