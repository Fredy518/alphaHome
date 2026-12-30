"""CSRC fund filings and status events, Tushare document 537."""

from datetime import timedelta

import pandas as pd

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.tushare.tushare_task import TushareTask


@task_register()
class TushareFundCsrcNew(TushareTask):
    name = "tushare_fund_csrc_new"
    description = "公募基金申报和审批进度（含变更注册）"
    domain = "fund"
    api_name = "csrc_fund_new"
    table_name = "fund_csrc_new"
    daily_update_cadence = "daily"
    date_column = "report_date"
    default_start_date = "20160701"
    primary_keys = ["report_date", "title", "status_date", "status"]
    default_page_size = 3000
    default_max_pages = 1
    default_concurrent_limit = 3
    reject_conflicting_primary_keys = True
    skip_unchanged_upserts = True
    schema_def = {
        "title": {"type": "TEXT", "constraints": "NOT NULL"},
        "company": {"type": "TEXT"},
        "fund_name": {"type": "TEXT"},
        "type": {"type": "TEXT", "comment": "供应商标签，含交易所字样的普通指数产品须核实 ETF 分类"},
        "report_date": {"type": "DATE", "constraints": "NOT NULL"},
        "status": {"type": "TEXT", "constraints": "NOT NULL"},
        "status_date": {"type": "DATE", "constraints": "NOT NULL", "comment": "原始进度日期，早于申报日的异常须隔离"},
        "report_category": {"type": "TEXT"},
        "has_license": {"type": "SMALLINT", "comment": "供应商当前标记，不能用作历史获批依据"},
    }
    fields = list(schema_def)
    indexes = [{"name": "idx_fund_csrc_new_status_date", "columns": "status_date"}]

    async def get_batch_list(self, start_date, end_date, **kwargs):
        # The endpoint filters only by filing date. Later decisions (even after
        # four years) can also change has_license on the original filing row.
        if self.update_type == UpdateTypes.SMART:
            self._has_history_table = await self.db.table_exists(self)
            start_date = self.default_start_date
        first, last = pd.Timestamp(start_date), pd.Timestamp(end_date)
        batches = []
        while first <= last:
            end = min(first + timedelta(days=59), last)
            batches.append(dict(start_date=first.strftime("%Y%m%d"), end_date=end.strftime("%Y%m%d")))
            first = end + timedelta(days=1)
        return batches

    async def fetch_batch(self, params, stop_event=None):
        # Split saturated windows instead of paging through tied filing dates.
        try:
            frame = await super().fetch_batch(params, stop_event)
        except RuntimeError as exc:
            if "pagination guard reached" not in str(exc) or params["start_date"] == params["end_date"]:
                raise
            first, last = pd.Timestamp(params["start_date"]), pd.Timestamp(params["end_date"])
            middle = first + timedelta(days=(last - first).days // 2)
            chunks = [
                dict(start_date=params["start_date"], end_date=middle.strftime("%Y%m%d")),
                dict(start_date=(middle + timedelta(days=1)).strftime("%Y%m%d"), end_date=params["end_date"]),
            ]
            parts = [await self.fetch_batch(chunk, stop_event) for chunk in chunks]
            return pd.concat([p for p in parts if p is not None], ignore_index=True) if any(
                p is not None for p in parts
            ) else None
        if self.update_type == UpdateTypes.SMART and getattr(self, "_has_history_table", True):
            await self.check_existing_keys(frame, params)
        if frame is None or frame.empty:
            return None
        if set(frame.columns) != set(self.fields) or frame[self.primary_keys].isna().any().any():
            raise ValueError("incomplete fund filing response")
        if not frame.report_date.between(pd.Timestamp(params["start_date"]), pd.Timestamp(params["end_date"])).all():
            raise ValueError("unexpected filing date")
        if any(frame[col].str.strip().eq("").any() for col in ("title", "status")):
            raise ValueError("empty fund filing identity")
        frame["has_license"] = pd.to_numeric(frame.has_license, errors="raise")
        if not frame.has_license.dropna().isin([0, 1]).all():
            raise ValueError("invalid license flag")
        if frame.duplicated(self.primary_keys).any():
            raise ValueError("repeated filing event in a single interval")
        return frame

    async def check_existing_keys(self, frame, params):
        """Do not silently retain withdrawn events on an apparently successful refresh."""
        rows = await self.db.fetch(
            f"SELECT report_date, title, status_date, status FROM {self.get_full_table_name()} "
            "WHERE report_date BETWEEN $1 AND $2",
            pd.Timestamp(params["start_date"]).date(), pd.Timestamp(params["end_date"]).date(),
        )
        if not rows:
            return
        seen = set()
        if frame is not None and not frame.empty:
            seen = set(zip(frame.report_date.dt.date, frame.title, frame.status_date.dt.date, frame.status))
        missing = sum(tuple(row) not in seen for row in rows)
        if missing:
            raise ValueError(f"missing {missing} previously observed filing events in {params}")
