"""Consume published macro archives for P1 and the eleven shared P0 EDB indicators."""

import asyncio
from datetime import date

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.wind import shared_archive as shared
from alphahome.fetchers.tasks.macro.global_allocation_daily import DailyWindowTask


@task_register()
class WindP1Observation(DailyWindowTask):
    name = "wind_p1_observation"
    table_name = "p1_observation"
    data_source = "wind"
    description = "Wind 共享归档增量入库（5 条 P1 与 11 条 P0，仅使用本地文件）"
    primary_keys = ["code", "obs_date"]
    date_column = "obs_date"
    default_start_date = "20140101"
    default_max_retries = 1
    default_concurrent_limit = 1

    async def get_batch_list(self, **kwargs):
        if kwargs.get("update_type", self.update_type) != UpdateTypes.SMART:
            return []
        known = await self.db.fetch(
            "SELECT archive_file,sha256 FROM wind.shared_archive"
        )
        return await asyncio.to_thread(
            shared.pending_files,
            shared.directory(),
            {r["archive_file"]: r["sha256"] for r in known},
        )

    async def prepare_params(self, batch):
        return {"path": batch}

    async def fetch_batch(self, params, stop_event=None):
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        defs = await shared.definitions(self.db)
        return await asyncio.to_thread(shared.read_archive, params["path"], defs)

    async def execute(self, stop_event=None, **kwargs):
        # A publication spans two fact tables, the review queue and a receipt.
        # Keep its integrity checks and the whole commit together, never split by row count.
        if (
            self.update_type != UpdateTypes.SMART
            or kwargs.get("update_type", self.update_type) != UpdateTypes.SMART
        ):
            return {
                "status": "expected_skip",
                "rows": 0,
                "reason": "共享归档仅支持智能增量",
            }
        total = 0
        reviewed = 0
        try:
            await self._ensure_table_exists()
            paths = await self.get_batch_list()
            for path in paths:
                pack = await self.fetch_batch(
                    await self.prepare_params(path), stop_event
                )
                if stop_event and stop_event.is_set():
                    raise asyncio.CancelledError
                async with self.db.transaction() as conn:
                    result = await shared.ingest(conn, pack)
                total += result["p0"] + result["p1"]
                reviewed += result["review"]
                self.logger.info("共享归档 %s 入库结果 %s", pack.filename, result)
            end = await self.db.fetch_one(
                "SELECT min(archive_end) AS cutoff,count(*) AS n FROM wind.shared_coverage"
            )
            if end["n"] != 16 or end["cutoff"] is None:
                raise RuntimeError("共享指标未完整部署")
            cutoff = end["cutoff"]
            status = f"共享文件最早截止日 {cutoff}，未调用 Wind"
            if (date.today() - cutoff).days > 35:
                self.logger.warning(
                    "共享归档已超过35天未完整刷新，请检查宏观周期观察的上游回执"
                )
                status += "，上游已超过35天未完整刷新"
            if reviewed:
                self.logger.warning(
                    "%s 条零值或修订保存在 wind.shared_review", reviewed
                )
                status += f"，{reviewed} 条进入核验表"
            return {
                "status": "success" if paths else "expected_no_data",
                "task": self.name,
                "rows": total,
                "review_rows": reviewed,
                "reason": status,
            }
        except Exception as exc:
            self.logger.exception("共享归档验证或导入失败")
            return {
                "status": "partial_success" if total else "error",
                "task": self.name,
                "rows": total,
                "error": str(exc),
            }
