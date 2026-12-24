"""Issuer-published monthly valuations. Each provider can publish on a different day."""

import asyncio
from datetime import datetime, timedelta
import pandas as pd

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.issuer_valuation import COLUMNS, SH, SOURCES, download
from alphahome.fetchers.tasks.macro.global_allocation_daily import DailyWindowTask

TABLE = "issuer.global_index_valuation_monthly"
EXISTING = f"""SELECT series_id FROM {TABLE} WHERE month_end=$1
UNION SELECT series_id FROM issuer.valuation_attempt
WHERE month_end=$1 AND check_date=(now() AT TIME ZONE 'Asia/Shanghai')::date"""
CLAIM = f"""INSERT INTO issuer.valuation_attempt(series_id,month_end)
SELECT $1::text,$2::date WHERE NOT EXISTS
(SELECT 1 FROM {TABLE} WHERE series_id=$1 AND month_end=$2)
ON CONFLICT DO NOTHING RETURNING series_id"""
INSERT = f"""INSERT INTO {TABLE} ({",".join(COLUMNS)})
VALUES ({",".join("$" + str(i + 1) for i in range(len(COLUMNS)))})
ON CONFLICT (series_id,month_end) DO NOTHING RETURNING series_id"""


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

    async def _determine_date_range(self):
        self._smart_skip_reason = None
        end = cutoff()
        return {
            "start_date": end.replace(day=1).strftime("%Y%m%d"),
            "end_date": end.strftime("%Y%m%d"),
        }

    async def get_batch_list(self, **kwargs):
        if kwargs.get("update_type", self.update_type) != UpdateTypes.SMART:
            self._smart_skip_reason = "仅允许按月智能增量，历史资料须先独立核验"
            return []
        await self._ensure_table_exists()
        end = cutoff()
        known = {r["series_id"] for r in await self.db.fetch(EXISTING, end)}
        jobs = [dict(series_id=s, month_end=end) for s in SOURCES if s not in known]
        if not jobs:
            self._smart_skip_reason = f"{end} 四份月报均已入库或今日已检查"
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
        if not await self.db.fetch_one(CLAIM, series, end):
            return pd.DataFrame()
        row = await asyncio.to_thread(download, series)
        if row["series_id"] != series or row["month_end"] > end:
            raise ValueError("月报代码或观察月份错误")
        if row["month_end"] < end:
            self.logger.info(
                "%s 尚未发布 %s，已见资料截至 %s", series, end, row["as_of"]
            )
            self._smart_skip_reason = "月报尚未更新，次日复查"
            return pd.DataFrame()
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
                count += int(bool(await conn.fetchrow(INSERT, *values)))
        return count
