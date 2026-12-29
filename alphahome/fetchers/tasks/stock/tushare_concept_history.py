"""Dated concept membership. Never expand a current list over past dates."""

import asyncio
from datetime import date, datetime, timedelta
import json

import pandas as pd

from alphahome.common.constants import UpdateTypes
from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.tushare.tushare_task import TushareTask
from alphahome.fetchers.tools.calendar import get_trade_days_between


def pack_snapshot(api_name, code, day, members, reference=None, *, trading=True, board_name=None):
    """Pack one observed board as a replaceable map. Missing and empty are distinct."""
    if reference:
        board_name, expected = reference
    else:
        expected = None
    if not trading:
        state = "off_calendar"
    elif not members:
        state = "missing"
    elif api_name in ("ts_member", "tdx_member") and not reference:
        state = "unlisted"
    elif expected is None:
        state = "observed"
    elif expected != len(members):
        state = "count_mismatch"
    else:
        state = "matched"
    return dict(trade_date=day, ts_code=code, board_name=board_name, reported_count=expected,
                member_count=len(members) if members else None, source_status=state,
                member_map=json.dumps(members, ensure_ascii=False, separators=(",", ":")) if members else None)


def pack_rows(api_name, rows, references, trading_days):
    """All API fields are retained except for the redundant per-member board name."""
    grouped = {}
    names = {}
    for code, day, stock, name in rows:
        if not all(isinstance(item, str) and item.strip() for item in (code, day, stock)):
            raise ValueError("absent concept identity")
        key = (code, day)
        members = grouped.setdefault(key, {})
        if stock in members:
            raise ValueError(f"duplicate concept member {key} {stock}")
        if api_name == "kpl_member":
            if names.setdefault(key, name) != name:
                raise ValueError(f"conflicting board names {key}")
            name = None
        members[stock] = None if pd.isna(name) else name
    return [pack_snapshot(api_name, code, day, group, references.get((code, day)),
                          trading=day in trading_days, board_name=names.get((code, day)))
            for (code, day), group in grouped.items()]


class _ConceptHistory(TushareTask):
    domain = "stock"
    date_column = "trade_date"
    primary_keys = ["trade_date", "ts_code"]
    daily_update_cadence = "daily"
    reject_conflicting_primary_keys = True
    skip_unchanged_upserts = True
    default_start_date = "20250328"
    smart_lookback_days = 2
    default_concurrent_limit = 6
    default_stream_update_types = (UpdateTypes.FULL, UpdateTypes.MANUAL)
    default_stream_save_batch_size = 1500
    default_page_size = 3000
    schema_def = {
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        "ts_code": {"type": "TEXT", "constraints": "NOT NULL", "comment": "源概念代码"},
        "board_name": {"type": "TEXT", "comment": "仅当日板块目录或源明细所载名称"},
        "reported_count": {"type": "INTEGER", "comment": "对应日期目录公布的成分数"},
        "member_count": {"type": "INTEGER", "comment": "实际返回的唯一证券数，缺报为空"},
        "source_status": {"type": "TEXT", "constraints": "NOT NULL"},
        "member_map": {"type": "JSONB", "comment": "成分代码到原始简称的映射。开盘啦无证券简称"},
    }
    fields = ["ts_code", "trade_date", "con_code", "con_name"]

    async def _directory(self, day, stop_event):
        ts = self.api_name == "ts_member"
        frame = await self.api.query("ts_index" if ts else "tdx_index", trade_date=day,
                                     limit=2500, max_pages=3, stop_event=stop_event)
        if frame is None or frame.empty or not frame.trade_date.eq(day).all() or frame.ts_code.duplicated().any():
            raise ValueError(f"invalid {self.api_name} directory on {day}")
        if not ts:
            frame = frame.loc[frame.idx_type.eq("概念板块")]
        if frame.empty:
            raise ValueError("no listed concepts")
        cols = ["ts_code", "name", "count" if ts else "idx_count"]
        return {(code, day): (name, int(count)) for code, name, count in frame[cols].itertuples(index=False, name=None)}

    async def get_batch_list(self, start_date, end_date, stop_event=None, **kwargs):
        start_date = max(start_date, self.default_start_date)
        if self.update_type != UpdateTypes.MANUAL:
            ceiling = date.today() - timedelta(days=int(datetime.now().hour < 20))
            end_date = min(end_date, ceiling.strftime("%Y%m%d"))
        if start_date > end_date:
            return []
        days = sorted(set(await get_trade_days_between(start_date, end_date, db_manager=self.db)))
        if not days:
            return []
        self.trading_days = set(days)
        self.references = {}
        if self.api_name == "kpl_member":
            return [dict(trade_date=d) for d in days]
        if self.api_name == "ths_member":
            boards = await self.api.query("ths_index", exchange="A", type="N", limit=2500,
                                          max_pages=2, stop_event=stop_event)
            if boards.empty or not (boards.exchange.eq("A") & boards.type.eq("N")).all():
                raise ValueError("invalid THS concept directory")
            # Query only observed snapshots. The current THS label and count
            # must not be written as if they were known on a historical day.
            return [dict(ts_code=code, start_date=days[0], end_date=days[-1])
                    for code in sorted(set(boards.ts_code))]
        for i in range(0, len(days), 5):
            groups = await asyncio.gather(*(self._directory(d, stop_event) for d in days[i:i+5]))
            for group in groups:
                self.references.update(group)
        # A whole TS market day exceeds the supplier's maximum offset.
        # Walk by board and bound the estimated rows before asking for pages.
        batches = []
        pending = {}
        for (code, day), (_, count) in self.references.items():
            if code in pending and pending[code][2] + count > 70000:
                first, last, _ = pending.pop(code)
                batches.append(dict(ts_code=code, start_date=first, end_date=last))
            first, _, size = pending.get(code, (day, day, 0))
            pending[code] = first, day, size + count
        return batches + [dict(ts_code=k, start_date=v[0], end_date=v[1]) for k, v in pending.items()]

    async def _source(self, params, stop_event):
        try:
            frame = await self.api.query(self.api_name, fields=self.fields, limit=self.page_size,
                                         max_pages=100000 // self.page_size, stop_event=stop_event, **params)
        except RuntimeError as exc:
            if "pagination guard reached" not in str(exc) or "start_date" not in params:
                raise
            if params["start_date"] >= params["end_date"]:
                raise
        else:
            if frame is None or frame.empty:
                return frame
            if set(frame.columns) != set(self.fields):
                raise ValueError(f"{self.api_name} unexpected response columns")
            if not frame.duplicated(["ts_code", "trade_date", "con_code"]).any():
                return frame
            # E.g. TDX 880973 duplicated two whole dates in a long query.
            # Never drop duplicates silently. Re-query smaller intervals and
            # reject any duplicate that survives a single-session request.
            if "start_date" not in params or params["start_date"] >= params["end_date"]:
                raise ValueError(f"{self.api_name} duplicate concept member {params}")
        lo, hi = pd.Timestamp(params["start_date"]), pd.Timestamp(params["end_date"])
        middle = lo + timedelta(days=(hi-lo).days//2)
        left = dict(params, end_date=middle.strftime("%Y%m%d"))
        right = dict(params, start_date=(middle+timedelta(days=1)).strftime("%Y%m%d"))
        frames = [await self._source(part, stop_event) for part in (left, right)]
        return pd.concat(frames, ignore_index=True)

    async def fetch_batch(self, params, stop_event=None):
        frame = await self._source(params, stop_event)
        lo = params.get("trade_date") or params["start_date"]
        hi = params.get("trade_date") or params["end_date"]
        if frame is None or frame.empty:
            if self.api_name == "kpl_member":
                raise ValueError(f"no KPL snapshot on {lo}")
            records = []
        else:
            if set(frame.columns) != set(self.fields) or not frame.trade_date.between(lo, hi).all():
                raise ValueError(f"{self.api_name} bad response scope")
            if "ts_code" in params and not frame.ts_code.eq(params["ts_code"]).all():
                raise ValueError("unexpected board code")
            values = frame[self.fields].itertuples(index=False, name=None)
            records = pack_rows(self.api_name, values, self.references, self.trading_days)
        if self.references:
            observed = {rec["trade_date"] for rec in records}
            code = params["ts_code"]
            for day in self.trading_days - observed:
                if lo <= day <= hi and (code, day) in self.references:
                    records.append(pack_snapshot(self.api_name, code, day, {}, self.references[code, day]))
        if self.update_type == UpdateTypes.SMART:
            if any(r["source_status"] in {"missing", "count_mismatch"} and r["trade_date"] >= "20261225"
                   for r in records):
                raise ValueError(f"{self.api_name} directory and snapshot differ {params}")
        if not records:
            return None
        result = pd.DataFrame(records)
        result["trade_date"] = pd.to_datetime(result.trade_date, format="%Y%m%d")
        return result

    async def _save_data(self, data, stop_event=None, ensure_table=True):
        # SMART collects the entire lookback in one frame. An absent board
        # must not silently retain yesterday's successful historical version.
        if (self.update_type == UpdateTypes.SMART and getattr(self, "trading_days", None)
                and await self.db.table_exists(self)):
            dates = [pd.Timestamp(day).date() for day in self.trading_days]
            previous = await self.db.fetch(
                f"SELECT trade_date, ts_code FROM {self.get_full_table_name()} "
                "WHERE trade_date=ANY($1::date[]) AND source_status IN ('matched','observed')", dates,
            )
            valid = data[data.source_status.isin(["matched", "observed"])]
            current = set(zip(pd.to_datetime(valid.trade_date).dt.date, valid.ts_code))
            if any(tuple(row) not in current for row in previous):
                raise ValueError(f"{self.api_name} lost a previously observed board snapshot")
        return await super()._save_data(data, stop_event=stop_event, ensure_table=ensure_table)


@task_register()
class TushareStockTsMemberDaily(_ConceptHistory):
    name = "tushare_stock_ts_member_daily"
    table_name = "stock_ts_member_daily"
    description = "TS 概念逐日成分及目录核对"
    api_name = "ts_member"
    fields = ["ts_code", "trade_date", "con_code", "name"]
    default_page_size = 5000


@task_register()
class TushareStockTdxMemberDaily(_ConceptHistory):
    name = "tushare_stock_tdx_member_daily"
    table_name = "stock_tdx_member_daily"
    description = "通达信概念板块逐日成分及目录核对"
    api_name = "tdx_member"


@task_register()
class TushareStockThsMemberDaily(_ConceptHistory):
    name = "tushare_stock_ths_member_daily"
    table_name = "stock_ths_member_daily"
    description = "同花顺 A 股概念历史成分（仅源端实际返回日）"
    api_name = "ths_member"
    default_start_date = "19900101"
    default_page_size = 6000


@task_register()
class TushareStockKplMemberDaily(_ConceptHistory):
    name = "tushare_stock_kpl_member_daily"
    table_name = "stock_kpl_member_daily"
    description = "开盘啦每日概念成分"
    api_name = "kpl_member"
    default_start_date = "20261225"
    fields = ["ts_code", "trade_date", "con_code", "plate_name"]
