#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Tushare 大宗交易数据任务

接口文档: https://tushare.pro/document/2?doc_id=161
数据说明:
- 获取大宗交易数据
- 包含成交价、成交量、买卖方营业部等信息
- 单次最大1000条，总量不限制

权限要求: 需要至少300积分，超过5000积分频次相对较高
"""

import asyncio
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd
from typing import Dict, List

from ...sources.tushare.tushare_task import TushareTask
from ...sources.tushare.batch_utils import generate_single_date_batches
from ....common.task_system.task_decorator import task_register
from ....common.data_cleaning import normalize_database_string


PAIR = ["ts_code", "trade_date"]
VALUES = ["buyer", "seller", "price", "volume", "amount_exact", "amount"]


def number_prints(frame):
    """A slot within a complete security-day snapshot, never an exchange execution ID."""
    data = frame.copy()
    for field in ("ts_code", "buyer", "seller"):
        data[field] = data[field].map(
            lambda v: None if pd.isna(v) else normalize_database_string(v)
        )
        if field != "ts_code":
            continue
        if data[field].isna().any() or data[field].str.strip().eq("").any():
            raise ValueError("incomplete block trade identity")
    data["trade_date"] = pd.to_datetime(
        data.trade_date.astype(str), errors="raise"
    ).dt.date
    if data.trade_date.isna().any():
        raise ValueError("missing block trade date")
    if "amount_exact" not in data:
        data["amount_exact"] = data["amount"]
    for field, scale in zip(("price", "volume", "amount_exact"), (4, 4, 4)):
        if data[field].isna().any():
            raise ValueError(f"missing block trade {field}")
        values = data[field].map(lambda v: Decimal(str(v)))
        if not all(
            v.is_finite() and v > 0 and v == v.quantize(Decimal(1).scaleb(-scale))
            for v in values
        ):
            raise ValueError(f"invalid block trade {field}")
        data[field] = values
    data["amount"] = data.amount_exact.map(
        lambda v: v.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    )
    data = data.sort_values(PAIR + VALUES).reset_index(drop=True)
    data["print_no"] = data.groupby(PAIR, sort=False).cumcount() + 1
    return data


@task_register()
class TushareStockBlockTradeTask(TushareTask):
    """获取大宗交易数据 (block_trade)

    实现要求:
    - 股票代码和日期至少输入一个参数
    - 按交易日分批获取数据
    """

    # 1. 核心属性
    name = "tushare_stock_blocktrade"
    description = "获取大宗交易数据"
    table_name = "stock_blocktrade"
    primary_keys = PAIR + ["print_no"]
    allow_partial_batch_save = False
    reject_conflicting_primary_keys = True
    date_column = "trade_date"
    default_start_date = "20050101"
    data_source = "tushare"
    domain = "stock"
    smart_lookback_days = 3

    # --- 默认配置 ---
    default_concurrent_limit = 1
    default_page_size = 1000

    # 2. TushareTask 特有属性
    api_name = "block_trade"
    fields = [
        "ts_code",  # TS代码
        "trade_date",  # 交易日期
        "price",  # 成交价
        "vol",  # 成交量（万股）
        "amount",  # 成交金额
        "buyer",  # 买方营业部
        "seller",  # 卖方营业部
    ]

    # 3. 列名映射
    column_mapping: Dict[str, str] = {
        "vol": "volume",  # 成交量映射
    }

    # 4. 数据类型转换
    transformations = {
        "price": float,
        "vol": float,
        "amount": float,
    }

    # 5. 数据库表结构
    schema_def = {
        "ts_code": {"type": "VARCHAR(15)", "constraints": "NOT NULL"},
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        "price": {"type": "NUMERIC(15,4)"},
        "volume": {"type": "NUMERIC(20,4)"},  # 成交量（万股）
        "amount": {"type": "NUMERIC(20,2)"},
        "buyer": {"type": "VARCHAR(200)"},
        "seller": {"type": "VARCHAR(200)"},
        "amount_exact": {"type": "NUMERIC(22,4)", "constraints": "NOT NULL"},
        "print_no": {"type": "INTEGER", "constraints": "NOT NULL CHECK (print_no > 0)"},
    }

    # 6. 自定义索引
    indexes = [
        {"name": "idx_stock_blocktrade_ts_code", "columns": "ts_code"},
        {"name": "idx_stock_blocktrade_trade_date", "columns": "trade_date"},
        {"name": "idx_stock_blocktrade_buyer", "columns": "buyer"},
        {"name": "idx_stock_blocktrade_seller", "columns": "seller"},
        {"name": "idx_stock_blocktrade_update_time", "columns": "update_time"},
    ]

    # 7. 数据验证规则
    validations = [
        (lambda df: df["ts_code"].notna(), "股票代码不能为空"),
        (lambda df: df["trade_date"].notna(), "交易日期不能为空"),
        (lambda df: df["print_no"].gt(0), "成交序号必须为正"),
        (lambda df: (df["price"] > 0) | df["price"].isna(), "成交价必须为正"),
        (lambda df: (df["volume"] > 0) | df["volume"].isna(), "成交量必须为正"),
        (lambda df: (df["amount"] > 0) | df["amount"].isna(), "成交金额必须为正"),
    ]

    # 8. 验证模式
    validation_mode = "report"

    async def fetch_batch(self, params, stop_event=None):
        day = pd.Timestamp(str(params["trade_date"])).date()
        frame = await super().fetch_batch(params, stop_event=stop_event)
        if frame is None or frame.empty:
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError()
            if await self.db.fetch_val(
                f"SELECT EXISTS (SELECT 1 FROM {self.get_full_table_name()} WHERE trade_date=$1)",
                day,
            ):
                raise ValueError("empty block trade response for a populated day")
            return frame
        data = number_prints(frame)
        if not data.trade_date.eq(day).all():
            raise ValueError("unexpected block trade date")
        return data

    async def _save_to_database(self, data, stop_event=None, **kwargs):
        if data.empty:
            return 0
        # Validate the complete snapshot again after transformation / stream concatenation.
        frame = number_prints(data)
        keys = self.primary_keys
        cols = keys + VALUES
        if not frame[cols].equals(data.sort_values(keys)[cols].reset_index(drop=True)):
            raise ValueError("inconsistent block trade slots")
        target = self.get_full_table_name()
        async with self.db.transaction() as conn:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext('alphahome.block_trade'))"
            )
            await conn.execute(
                f"CREATE TEMP TABLE block_incoming ON COMMIT DROP AS SELECT {','.join(cols)} FROM {target} WITH NO DATA"
            )
            await conn.copy_records_to_table(
                "block_incoming",
                columns=cols,
                records=frame[cols].itertuples(index=False, name=None),
            )
            # Never silently retain stale tails or delete prints on a partial response.
            if await conn.fetchval(f"""
                SELECT EXISTS (SELECT 1 FROM {target} t
                  LEFT JOIN block_incoming i USING ({",".join(keys)})
                  WHERE t.trade_date IN (SELECT trade_date FROM block_incoming)
                  AND i.print_no IS NULL)"""):
                raise ValueError(
                    "block trade snapshot shrank; review before replacement"
                )
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError()
            result = await conn.execute(f"""
                INSERT INTO {target} AS t ({",".join(cols)},update_time)
                SELECT {",".join(cols)},localtimestamp FROM block_incoming
                ON CONFLICT ({",".join(keys)}) DO UPDATE SET
                    buyer=excluded.buyer,seller=excluded.seller,amount_exact=excluded.amount_exact,
                    price=excluded.price,volume=excluded.volume,amount=excluded.amount,
                    update_time=excluded.update_time
                WHERE (t.buyer,t.seller,t.price,t.volume,t.amount_exact,t.amount) IS DISTINCT FROM
                      (excluded.buyer,excluded.seller,excluded.price,excluded.volume,excluded.amount_exact,excluded.amount)""")
            return int(result.split()[-1])

    async def get_batch_list(self, **kwargs) -> List[Dict]:
        """生成批处理参数列表

        按交易日分批获取数据
        """
        start_date = kwargs.get("start_date")
        end_date = kwargs.get("end_date")

        current_date = datetime.now().strftime("%Y%m%d")

        self.logger.info(
            f"任务 {self.name}: 生成批处理列表 - start_date: {start_date}, end_date: {end_date}"
        )

        try:
            # 确定起止日期
            if not start_date:
                latest_db_date = await self.get_latest_date()
                if latest_db_date:
                    start_date = (latest_db_date + timedelta(days=1)).strftime("%Y%m%d")
                else:
                    start_date = self.default_start_date
                self.logger.info(f"任务 {self.name}: 使用起始日期: {start_date}")

            if not end_date:
                end_date = current_date
                self.logger.info(f"任务 {self.name}: 使用结束日期: {end_date}")

            if datetime.strptime(str(start_date), "%Y%m%d") > datetime.strptime(
                str(end_date), "%Y%m%d"
            ):
                self.logger.info(
                    f"起始日期 ({start_date}) 晚于结束日期 ({end_date})，跳过执行"
                )
                return []

            # 按交易日分批获取数据
            self.logger.info(f"按交易日分批获取大宗交易数据: {start_date} ~ {end_date}")
            return await generate_single_date_batches(
                start_date=start_date,
                end_date=end_date,
                date_field="trade_date",
                logger=self.logger,
                exchange=kwargs.get("exchange", "SSE"),
                additional_params={"fields": ",".join(self.fields or [])},
            )

        except Exception as e:
            self.logger.error(f"任务 {self.name}: 生成批次时出错: {e}", exc_info=True)
            raise


__all__ = ["TushareStockBlockTradeTask"]
