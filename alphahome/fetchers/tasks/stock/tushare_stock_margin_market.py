"""Exchange-wide margin statistics and collateral positions (Tushare 539–541)."""

from datetime import date, timedelta

import numpy as np
import pandas as pd

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.tushare.tushare_task import TushareTask
from alphahome.fetchers.tools.calendar import get_trade_days_between


# Both the single-date and bounded-range queries returned no records.
# Continue querying these dates on replays so vendor corrections can land.
DAILY_GAPS = frozenset({"20141210", "20141216"})
COLLATERAL_GAPS = frozenset({"20181225", "20201207", "20240329"})


def _metrics(names):
    return {name: {"type": "NUMERIC(26,10)"} for name in names.split()}


class _MarginTask(TushareTask):
    domain = "stock"
    daily_update_cadence = "daily"
    reject_conflicting_primary_keys = True
    skip_unchanged_upserts = True
    default_max_pages = 3

    async def has_history_table(self):
        # A new database may be populated by SMART before its first save.
        if not hasattr(self, "_has_history_table"):
            self._has_history_table = await self.db.table_exists(self)
        return self._has_history_table

    async def fetch_batch(self, params, stop_event=None):
        frame = await super().fetch_batch(params, stop_event)
        if frame is None or frame.empty:
            if self.api_name == "margin_coll":
                day = params["trade_date"]
                if day in COLLATERAL_GAPS or day in getattr(self, "pending_days", ()):
                    if not await self.has_history_table() or not await self.db.fetch_val(
                        f"SELECT EXISTS(SELECT FROM {self.get_full_table_name()} WHERE trade_date=$1)",
                        pd.Timestamp(day).date(),
                    ):
                        self.logger.warning("No collateral source rows for %s", day)
                        return None
            raise ValueError(f"missing margin data: {self.api_name} {params}")
        if set(frame.columns) != set(self.fields):
            raise ValueError(f"unexpected {self.api_name} columns")
        if frame[self.primary_keys].isna().any().any() or frame.duplicated(self.primary_keys).any():
            raise ValueError(f"invalid {self.api_name} key")
        for col, spec in self.schema_def.items():
            if spec["type"].startswith(("NUMERIC", "INTEGER")):
                values = pd.to_numeric(frame[col], errors="raise")
                if not np.isfinite(values.dropna()).all() or (values.isna() & frame[col].notna()).any():
                    raise ValueError(f"invalid {self.api_name}.{col}")
                frame[col] = values
        self.check_window(frame, params)
        if self.update_type == UpdateTypes.SMART and await self.has_history_table():
            await self.check_existing_keys(frame, params)
        return frame

    async def check_existing_keys(self, frame, params):
        # Upsert cannot remove a key withdrawn by the vendor. Escalate this
        # instead of silently leaving an apparently complete old snapshot.
        if self.api_name == "margin_coll":
            day = pd.Timestamp(params["trade_date"]).date()
            missing = await self.db.fetch_val(
                f"SELECT count(*) FROM {self.get_full_table_name()} "
                "WHERE trade_date=$1 AND NOT (ts_code=ANY($2::text[]))",
                day, frame.ts_code.tolist(),
            )
            previous = await self.db.fetch_val(
                f"SELECT count(*) FROM {self.get_full_table_name()} WHERE trade_date=("
                f"SELECT max(trade_date) FROM {self.get_full_table_name()} WHERE trade_date < $1)",
                day,
            )
            if len(frame) < 0.95 * previous:
                raise ValueError(f"collateral count fell by more than 5% on {day}")
        else:
            dates = frame[self.date_column].dt.date.tolist()
            if self.date_column == "month_end":
                lower = pd.to_datetime(params["start_month"], format="%Y%m").date()
                upper = (pd.to_datetime(params["end_month"], format="%Y%m") + pd.offsets.MonthEnd()).date()
            else:
                lower, upper = (pd.Timestamp(params[k]).date() for k in ("start_date", "end_date"))
            missing = await self.db.fetch_val(
                f"SELECT count(*) FROM {self.get_full_table_name()} "
                f"WHERE {self.date_column} BETWEEN $1 AND $2 AND NOT ({self.date_column}=ANY($3::date[]))",
                lower, upper, dates,
            )
        if missing:
            raise ValueError(f"{self.api_name} missing {missing} previously observed keys in {params}")

    def check_window(self, frame, params):
        lower = params.get("trade_date") or params["start_date"]
        upper = params.get("trade_date") or params["end_date"]
        if not frame.trade_date.between(pd.Timestamp(lower), pd.Timestamp(upper)).all():
            raise ValueError(f"unexpected {self.api_name} trade date")


@task_register()
class TushareStockMarginMarketDaily(_MarginTask):
    name = "tushare_stock_margin_mkt_d"
    table_name = "stock_margin_mkt_d"
    api_name = "margin_mkt_d"
    description = "两融市场每日统计（余额、参与人数、维持担保比例）"
    default_start_date = "20120927"
    date_column = "trade_date"
    primary_keys = ["trade_date"]
    default_page_size = 4000
    smart_lookback_days = 45
    schema_def = {
        "trade_date": {"type": "DATE", "constraints": "NOT NULL", "comment": "统计日，非披露时间"},
        **_metrics("fin_balance sec_balance total_balance balance_ratio fin_buy_amt "
                   "sec_sell_amt total_trade_amt trade_amt_ratio broker_num branch_num "
                   "individual_investor_num institution_investor_num trading_investor_num "
                   "debt_investor_num collateral_sec_mcap collateral_cash collateral_total maintenance_ratio"),
    }
    schema_def["maintenance_ratio"]["comment"] = "平均维持担保比例，原值 249.12 表示 249.12%"
    schema_def["individual_investor_num"]["comment"] = "个人投资者数量（万名）"
    fields = list(schema_def)

    def check_window(self, frame, params):
        super().check_window(frame, params)
        if frame[["fin_balance", "sec_balance", "total_balance"]].isna().any().any():
            raise ValueError("missing daily balance")
        if (frame.fin_balance + frame.sec_balance - frame.total_balance).abs().gt(0.100001).any():
            raise ValueError("inconsistent daily balance")

    async def get_batch_list(self, start_date, end_date, **kwargs):
        # At most 8 calendar years per request, below the 4000 row cap.
        first, last = pd.Timestamp(start_date), pd.Timestamp(end_date)
        batches = []
        while first <= last:
            end = min(first + pd.DateOffset(years=8) - timedelta(days=1), last)
            batches.append(dict(start_date=first.strftime("%Y%m%d"), end_date=end.strftime("%Y%m%d")))
            first = end + timedelta(days=1)
        return batches


@task_register()
class TushareStockMarginMarketMonthly(_MarginTask):
    name = "tushare_stock_margin_mkt_m"
    table_name = "stock_margin_mkt_m"
    api_name = "margin_mkt_m"
    description = "两融市场月度统计（仅已完成月份）"
    default_start_date = "20120101"
    date_column = "month_end"
    primary_keys = ["month"]
    default_page_size = 100
    smart_lookback_days = 125
    schema_def = {
        "month": {"type": "VARCHAR(6)", "constraints": "NOT NULL"},
        **_metrics("tgt_sec_cnt rzmre rq_mre_amt rzrq_mre_amt rzye rqye rzrqye broker_cnt dept_cnt "
                   "end_acct_cnt new_acct_cnt margin_stk_val margin_bond_fund margin_sec_val "
                   "margin_cash margin_other_val margin_total_val avg_maint_ratio"),
        "month_end": {"type": "DATE", "constraints": "NOT NULL", "comment": "统计月末，非披露时间"},
    }
    fields = list(schema_def)[:-1]

    async def get_batch_list(self, start_date, end_date, **kwargs):
        # The live endpoint stops at 100 months even when given a larger limit.
        upper = min(pd.Timestamp(end_date), pd.Timestamp(date.today()) - timedelta(days=1))
        months = pd.date_range(pd.Timestamp(start_date), upper, freq=pd.offsets.MonthEnd())
        return [
            dict(start_month=months[i].strftime("%Y%m"), end_month=months[i:i+60][-1].strftime("%Y%m"))
            for i in range(0, len(months), 60)
        ]

    def check_window(self, frame, params):
        month = frame["month"].astype(str)
        if not (month.str.fullmatch(r"\d{6}") & month.between(params["start_month"], params["end_month"])).all():
            raise ValueError("unexpected margin month")
        frame["month"] = month
        frame["month_end"] = pd.to_datetime(month, format="%Y%m") + pd.offsets.MonthEnd(0)
        if frame[["rzye", "rqye", "rzrqye"]].isna().any().any():
            raise ValueError("missing monthly balance")
        if (frame.rzye + frame.rqye - frame.rzrqye).abs().gt(0.100001).any():
            raise ValueError("inconsistent monthly balance")


@task_register()
class TushareStockMarginCollateral(_MarginTask):
    name = "tushare_stock_margin_coll"
    table_name = "stock_margin_coll"
    api_name = "margin_coll"
    description = "沪深北两融担保证券明细（万股、亿元、%）"
    default_start_date = "20150428"
    date_column = "trade_date"
    primary_keys = ["trade_date", "ts_code"]
    smart_lookback_days = 10
    default_page_size = 6000
    default_concurrent_limit = 4
    default_stream_save_batch_size = 50000
    default_stream_update_types = (UpdateTypes.FULL, UpdateTypes.MANUAL, UpdateTypes.SMART)
    schema_def = {
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        "ts_code": {"type": "VARCHAR(24)", "constraints": "NOT NULL"},
        "seq_no": {"type": "INTEGER", "comment": "源序号，历史存在重复"},
        "name": {"type": "TEXT"},
        **_metrics("pre_qty change_qty qty guar_mcap total_mcap guar_ratio"),
    }
    fields = list(schema_def)
    indexes = [{"name": "idx_stock_margin_coll_security", "columns": "ts_code, trade_date"}]

    async def get_batch_list(self, start_date, end_date, **kwargs):
        days = sorted(await get_trade_days_between(start_date, end_date, db_manager=self.db))
        # A current session may still be trading and T-1 may not yet be published.
        self.pending_days = set()
        if self.update_type in (UpdateTypes.SMART, UpdateTypes.FULL):
            today = date.today().strftime("%Y%m%d")
            days = [day for day in days if day < today]
            if days and str(end_date).replace("-", "") >= today:
                self.pending_days.add(days[-1])
        return [{"trade_date": day} for day in days]

    def check_window(self, frame, params):
        super().check_window(frame, params)
        if frame.ts_code.str.strip().eq("").any():
            raise ValueError("blank collateral security code")
        # seq_no has both duplicates and holes (e.g. 2016-11-01). Only
        # (trade_date, ts_code) identifies a security in the response.
        if (frame.seq_no.dropna() % 1 != 0).any():
            raise ValueError("non-integer collateral sequence")
