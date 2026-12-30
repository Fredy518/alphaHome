#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Tushare 股东增减持数据任务

接口文档: https://tushare.pro/document/2?doc_id=175
数据说明:
- 获取上市公司增减持数据，了解重要股东近期及历史上的股份增减变化
- 包含股东名称、变动数量、变动比例等信息
- 单次最大提取3000行记录，总量不限制

权限要求: 需要至少2000积分，5000积分以上无明显限制
"""

import asyncio
from datetime import date, timedelta

import pandas as pd

from ....common.holdertrade import CHECK_SQL, FIELDS, KEYS, canonical, day
from ....common.task_system.task_decorator import task_register
from ...sources.tushare.tushare_task import TushareTask


@task_register()
class TushareStockHolderTradeTask(TushareTask):
    """Calendar-day disclosure snapshots, including weekend announcements."""

    name = "tushare_stock_holdertrade"
    description = "获取股东增减持数据"
    table_name = "stock_holdertrade"
    primary_keys = KEYS
    date_column = "ann_date"  # 公告日期
    default_start_date = "19900101"
    data_source = "tushare"
    domain = "stock"
    smart_lookback_days = 7

    # --- 默认配置 ---
    default_concurrent_limit = 3
    default_page_size = 3000

    # 2. TushareTask 特有属性
    api_name = "stk_holdertrade"
    fields = FIELDS
    reject_conflicting_primary_keys = True

    # 5. 数据库表结构
    schema_def = {
        "ts_code": {"type": "VARCHAR(15)", "constraints": "NOT NULL"},
        "ann_date": {"type": "DATE", "constraints": "NOT NULL"},
        "holder_name": {"type": "VARCHAR(200)", "constraints": "NOT NULL"},
        "holder_type": {"type": "VARCHAR(10)"},
        "in_de": {"type": "VARCHAR(10)"},
        "change_vol": {"type": "NUMERIC(20,2)"},
        "change_ratio": {"type": "NUMERIC(15,6)"},
        "after_share": {"type": "NUMERIC(20,2)"},
        "after_ratio": {"type": "NUMERIC(15,6)"},
        "avg_price": {"type": "NUMERIC(15,4)"},
        "total_share": {"type": "NUMERIC(20,2)"},
        "begin_date": {"type": "DATE"},
        "close_date": {"type": "DATE"},
        "event_key": {"type": "VARCHAR(32)", "constraints": "NOT NULL " + CHECK_SQL},
    }

    # 6. 自定义索引
    indexes = [
        {"name": "idx_stock_holdertrade_ts_code", "columns": "ts_code"},
        {"name": "idx_stock_holdertrade_ann_date", "columns": "ann_date"},
        {"name": "idx_stock_holdertrade_holder_type", "columns": "holder_type"},
        {"name": "idx_stock_holdertrade_in_de", "columns": "in_de"},
        {"name": "idx_stock_holdertrade_update_time", "columns": "update_time"},
    ]

    async def _ensure_table_exists(self, stop_event=None, **kwargs):
        # Never let generic add-column DDL patch a populated three-column key.
        async with self.db.transaction() as conn:
            actual = await conn.fetchval("""
                SELECT array_agg(a.attname::text ORDER BY k.ord)
                FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(id,ord)
                JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.id
                WHERE i.indrelid=to_regclass($1) AND i.indisprimary
            """, self.get_full_table_name())
            if actual != KEYS and await conn.fetchval(
                "SELECT to_regclass($1) IS NOT NULL", self.get_full_table_name()
            ):
                raise RuntimeError("holdertrade migration required before ingestion")
        await super()._ensure_table_exists(stop_event=stop_event, **kwargs)

    async def get_batch_list(self, **kwargs):
        start = day(kwargs.get("start_date") or self.default_start_date)
        last = day(kwargs.get("end_date") or date.today())
        batches = []
        while start <= last:
            end = min(last, start + timedelta(days=82))
            batches.append(dict(start_date=f"{start:%Y%m%d}", end_date=f"{end:%Y%m%d}"))
            start = end + timedelta(days=1)
        return batches

    async def _range(self, lo, hi, stop_event):
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError()
        try:
            frame = await self.api.query(
                api_name=self.api_name, fields=FIELDS, limit=3000, max_pages=1,
                start_date=f"{lo:%Y%m%d}", end_date=f"{hi:%Y%m%d}", stop_event=stop_event,
            )
            if frame is None:
                raise ValueError("missing holdertrade response")
            if len(frame) < 3000:
                if frame.empty:
                    return pd.DataFrame(columns=FIELDS + ["event_key"])
                data = canonical(frame)
                if not data.ann_date.between(lo, hi).all():
                    raise ValueError("holdertrade announcement out of range")
                return data
        except RuntimeError as exc:
            if "pagination guard reached" not in str(exc):
                raise
        if lo == hi:
            raise ValueError(f"holdertrade saturated day {lo}")
        mid = lo + (hi - lo) // 2
        return pd.concat([
            await self._range(lo, mid, stop_event),
            await self._range(mid + timedelta(days=1), hi, stop_event),
        ], ignore_index=True)

    async def fetch_batch(self, params, stop_event=None):
        lo, hi = day(params["start_date"]), day(params["end_date"])
        data = await self._range(lo, hi, stop_event)
        # Empty replies never enter save_data. Also protect completely missing days inside a batch.
        async with self.db.transaction() as conn:
            target = self.get_full_table_name()
            if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", target):
                if await conn.fetchval(f"""
                    SELECT EXISTS (SELECT FROM {target} WHERE ann_date BETWEEN $1 AND $2
                        AND NOT (ann_date = ANY($3::date[])))""",
                    lo, hi, list(set(data.ann_date)),
                ):
                    raise ValueError("missing entire holdertrade announcement day")
        return data

    async def _save_data(self, data, *args, **kwargs):
        self.allow_partial_batch_save = False
        return await super()._save_data(canonical(data), *args, **kwargs)

    async def _save_to_database(self, data, stop_event=None, **kwargs):
        if data.empty:
            return 0
        data = canonical(data)
        target = self.get_full_table_name()
        columns = FIELDS + ["event_key"]
        cols = ",".join(columns)
        keys = ",".join(KEYS)
        amounts = FIELDS[5:11]
        updates = ",".join(f"{k}=excluded.{k}" for k in amounts)
        old = ",".join("t." + k for k in amounts)
        new = ",".join("excluded." + k for k in amounts)
        async with self.db.transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext('alphahome.holdertrade'))")
            await conn.execute(f"""CREATE TEMP TABLE ht_incoming ON COMMIT DROP
                AS SELECT {cols} FROM {target} WITH NO DATA""")
            await conn.copy_records_to_table(
                "ht_incoming", columns=columns, records=data.itertuples(index=False, name=None)
            )
            if await conn.fetchval(f"""
                SELECT EXISTS (SELECT FROM {target} t LEFT JOIN ht_incoming i USING ({keys})
                WHERE t.ann_date IN (SELECT ann_date FROM ht_incoming) AND i.event_key IS NULL)
            """):
                raise ValueError("holdertrade snapshot shrank or changed identity")
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError()
            result = await conn.execute(f"""
                INSERT INTO {target} AS t ({cols},update_time)
                SELECT {cols},localtimestamp FROM ht_incoming
                ON CONFLICT ({keys}) DO UPDATE SET {updates},update_time=excluded.update_time
                WHERE ({old}) IS DISTINCT FROM ({new})""")
            return int(result.split()[-1])


__all__ = ["TushareStockHolderTradeTask"]
