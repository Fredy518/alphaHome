"""Maintain DR007 weighted daily rates without the frozen Excel workbook.

Only repo_daily / DR007.IB / weight is accepted. close, FR007 and FDR007
are different observations and must never fill a missing weighted rate.
Bank-market dates are retained, including working weekends; equity-calendar
alignment belongs to the consumer. Availability is a close-date proxy, not
evidence of historical ingestion or a vendor vintage.
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from ....common.task_system.task_decorator import task_register
from ...sources.tushare.batch_utils import generate_natural_day_batches
from ...sources.tushare.tushare_task import TushareTask


@task_register()
class TushareMacroDR007Task(TushareTask):
    domain = "macro"
    name = "tushare_macro_dr007"
    description = "DR007 存款类机构7天质押式回购日加权利率（Tushare）"
    table_name = "macro_dr007"
    primary_keys = ["trade_date"]
    date_column = "trade_date"
    default_start_date = "20141215"
    default_concurrent_limit = 2
    default_page_size = 2000
    smart_lookback_days = 10
    # A full baseline is small; validate it before saving any rows.
    default_stream_batches = False

    api_name = "repo_daily"
    fields = ["ts_code", "trade_date", "repo_maturity", "weight", "close"]
    column_mapping = {"weight": "dr007_pct", "close": "close_pct"}
    schema_def = {
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        "ts_code": {"type": "VARCHAR(16)", "constraints": "NOT NULL"},
        "repo_maturity": {"type": "VARCHAR(16)", "constraints": "NOT NULL"},
        "dr007_pct": {"type": "NUMERIC(12,6)", "constraints": "NOT NULL"},
        "close_pct": {"type": "NUMERIC(12,6)"},
        "availability_date_proxy": {"type": "DATE", "constraints": "NOT NULL"},
        "availability_method": {"type": "VARCHAR(64)", "constraints": "NOT NULL"},
        "source_vendor": {"type": "VARCHAR(16)", "constraints": "NOT NULL"},
        "source_api": {"type": "VARCHAR(32)", "constraints": "NOT NULL"},
        "source_field": {"type": "VARCHAR(16)", "constraints": "NOT NULL"},
        "evidence_status": {"type": "VARCHAR(64)", "constraints": "NOT NULL"},
    }

    async def get_batch_list(self, **kwargs):
        requested_code = kwargs.get("ts_code")
        if requested_code not in (None, "DR007.IB"):
            raise ValueError("DR007 task only accepts DR007.IB")
        start = pd.Timestamp(kwargs.get("start_date") or self.default_start_date)
        yesterday = datetime.now(ZoneInfo("Asia/Shanghai")).date() - timedelta(days=1)
        end = min(pd.Timestamp(kwargs.get("end_date") or yesterday), pd.Timestamp(yesterday))
        if start > end:
            return []
        return await generate_natural_day_batches(
            start_date=start.strftime("%Y%m%d"),
            end_date=end.strftime("%Y%m%d"),
            batch_size=365,
            ts_code="DR007.IB",
            logger=self.logger,
        )

    def process_data(self, data, **kwargs):
        if data is None or data.empty:
            return data
        required = {"trade_date", "ts_code", "repo_maturity", "dr007_pct"}
        if missing := required - set(data.columns):
            raise ValueError(f"DR007 response missing required fields: {sorted(missing)}")
        frame = data.copy()
        if not frame["ts_code"].eq("DR007.IB").all() or not frame["repo_maturity"].eq("DR007").all():
            raise ValueError("DR007 response contains a different instrument")
        frame["trade_date"] = pd.to_datetime(frame["trade_date"], errors="coerce").dt.normalize()
        if frame["trade_date"].isna().any() or frame["trade_date"].duplicated().any():
            raise ValueError("DR007 dates must be valid and unique")
        yesterday = pd.Timestamp(datetime.now(ZoneInfo("Asia/Shanghai")).date() - timedelta(days=1))
        if (frame["trade_date"] > yesterday).any():
            raise ValueError("DR007 response includes an unfinished or future day")
        for bound, compare in (("start_date", "lt"), ("end_date", "gt")):
            value = kwargs.get(bound) or getattr(self, f"_effective_{bound}", None)
            if value and getattr(frame["trade_date"], compare)(pd.Timestamp(value)).any():
                raise ValueError("DR007 response outside requested date range")
        frame["dr007_pct"] = pd.to_numeric(frame["dr007_pct"], errors="coerce")
        if not frame["dr007_pct"].between(0, 100).all():
            raise ValueError("DR007 weight must be present and between 0 and 100 percent")
        if "close_pct" not in frame:
            frame["close_pct"] = None
        frame["close_pct"] = pd.to_numeric(frame["close_pct"], errors="raise")
        frame["availability_date_proxy"] = frame["trade_date"]
        frame["availability_method"] = "market_close_date_proxy"
        frame["source_vendor"] = "tushare"
        frame["source_api"] = self.api_name
        frame["source_field"] = "weight"
        frame["evidence_status"] = "vendor_daily_snapshot_not_historical_vintage"
        return frame[list(self.schema_def)].sort_values("trade_date").reset_index(drop=True)
