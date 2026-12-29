"""Historical option sensitivities, top positions and exchange member rankings."""

from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.tushare.tushare_task import TushareTask
from alphahome.fetchers.tools.calendar import get_trade_days_between
from .exchange_session import complete_latest


def _schema(text, numbers, ranks=False):
    return {
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        **{name: {"type": "TEXT"} for name in text.split()},
        **({"rank_no": {"type": "INTEGER"}} if ranks else {}),
        **{name: {"type": "NUMERIC(28,12)"} for name in numbers.split()},
    }


class _OptionHistory(TushareTask):
    domain = "option"
    date_column = "trade_date"
    default_start_date = "20150209"
    default_page_size = 2800
    default_max_pages = 1
    default_concurrent_limit = 4
    default_stream_save_batch_size = 50000
    default_stream_update_types = (UpdateTypes.FULL, UpdateTypes.MANUAL, UpdateTypes.SMART)
    daily_update_cadence = "daily"
    smart_lookback_days = 8
    skip_unchanged_upserts = True
    reject_conflicting_primary_keys = True
    sessions_per_request = 1

    async def get_batch_list(self, start_date, end_date, **kwargs):
        if self.update_type != UpdateTypes.MANUAL:
            # Never accept an incomplete intraday contract/rank cross-section.
            ceiling = date.today() - timedelta(days=int(datetime.now().hour < 20))
            end_date = min(end_date, ceiling.strftime("%Y%m%d"))
        start_date = max(start_date, self.default_start_date)
        if start_date > end_date:
            return []
        days = sorted(set(await get_trade_days_between(start_date, end_date, db_manager=self.db)))
        self.sessions = days
        step = self.sessions_per_request
        return [
            {"start_date": days[i], "end_date": days[i:i+step][-1]}
            for i in range(0, len(days), step)
        ]

    async def fetch_batch(self, params, stop_event=None):
        lo, hi = params["start_date"], params["end_date"]
        # opt_factor ignores trade_date and multi-day calls can return only
        # the first session. Always send identical start_date and end_date.
        if self.api_name == "opt_factor" and lo != hi:
            raise ValueError("opt_factor must request one session")
        days = [day for day in self.sessions if lo <= day <= hi]
        try:
            frame = await super().fetch_batch(params, stop_event)
        except RuntimeError as exc:
            if "pagination guard reached" not in str(exc) or len(days) < 2:
                raise
            middle = len(days) // 2
            parts = [await self.fetch_batch({"start_date": part[0], "end_date": part[-1]}, stop_event)
                     for part in (days[:middle], days[middle:])]
            return pd.concat(parts, ignore_index=True)
        if self.update_type == UpdateTypes.SMART:
            frame = await complete_latest(self, days, frame)
        if frame is None or frame.empty:
            raise ValueError(f"{self.api_name} has no rows for {lo}..{hi}")
        if set(frame) != set(self.fields):
            raise ValueError(f"{self.api_name} unexpected columns")
        if set(frame.trade_date.dt.strftime("%Y%m%d")) != set(days):
            raise ValueError(f"{self.api_name} incomplete or unexpected dates {lo}..{hi}")
        data = self.validate_payload(frame)
        if self.update_type == UpdateTypes.SMART and await self.db.table_exists(self):
            # Upserts cannot remove a withdrawn contract or member rank.
            # Fail instead of reporting success against a stale retained key.
            keys = self.primary_keys
            previous = await self.db.fetch(
                f"SELECT {', '.join(keys)} FROM {self.get_full_table_name()} "
                "WHERE trade_date BETWEEN $1 AND $2",
                pd.Timestamp(lo).date(), pd.Timestamp(hi).date(),
            )
            if previous:
                current = data[keys].copy()
                current["trade_date"] = current.trade_date.dt.date
                seen = set(current.itertuples(index=False, name=None))
                if any(tuple(row) not in seen for row in previous):
                    raise ValueError(f"{self.api_name} lost previously observed keys {lo}..{hi}")
        return data

    @classmethod
    def validate_payload(cls, frame):
        if frame[cls.primary_keys].isna().any().any() or frame.duplicated(cls.primary_keys).any():
            raise ValueError(f"{cls.api_name} null or duplicate keys")
        for col, spec in cls.schema_def.items():
            if spec["type"] == "TEXT":
                if col in cls.primary_keys and frame[col].str.strip().eq("").any():
                    raise ValueError(f"empty {col}")
            elif spec["type"].startswith(("NUMERIC", "INTEGER")):
                values = pd.to_numeric(frame[col], errors="raise")
                if not np.isfinite(values.dropna()).all():
                    raise ValueError(f"{cls.api_name} non-finite {col}")
                if col == "rank_no" and ((values % 1 != 0) | (values < 0)).any():
                    raise ValueError("invalid rank")
                frame[col] = values
        if frame.duplicated(cls.primary_keys).any():
            raise ValueError("repeated normalized key")
        return frame


@task_register()
class TushareOptionFactor(_OptionHistory):
    name = "tushare_option_factor"
    table_name = "option_factor"
    api_name = "opt_factor"
    description = "沪深期权合约每日风险指标"
    primary_keys = ["trade_date", "ts_code"]
    schema_def = _schema("ts_code contract_name contract_id symbol call_put", "delta gamma theta vega rho")
    fields = list(schema_def)
    indexes = [{"name": "idx_option_factor_contract", "columns": "ts_code, trade_date"}]


@task_register()
class TushareOptionOiOrg(_OptionHistory):
    name = "tushare_option_oi_org"
    table_name = "option_oi_org"
    api_name = "opt_oi_org"
    description = "沪深期权活跃标的机构持仓排名"
    primary_keys = ["trade_date", "ts_code", "call_put", "rank_no"]
    sessions_per_request = 25
    schema_def = _schema("ts_code underlying_name exchange call_put org_name",
                         "total_hold_vol hold_vol vol_ratio", ranks=True)
    schema_def["vol_ratio"]["comment"] = "持仓占比，百分数。仅覆盖披露的头部机构"
    fields = list(schema_def)


@task_register()
class TushareOptionRankOrg(_OptionHistory):
    name = "tushare_option_rank_org"
    table_name = "option_rank_org"
    api_name = "opt_rank_org"
    description = "期权会员成交及持买持卖排名（含合计行）"
    default_start_date = "20191223"
    primary_keys = ["trade_date", "exchange", "stat_dim", "ts_code", "contract_type", "indicator_code", "rank_no"]
    sessions_per_request = 4
    schema_def = _schema("ts_code exchange stat_dim opt_code undl_code contract_type indicator_code member_name",
                         "indicator_value change_value", ranks=True)
    schema_def["rank_no"]["comment"] = "0 为合计行，不能再叠加到会员合计内"
    fields = list(schema_def)
