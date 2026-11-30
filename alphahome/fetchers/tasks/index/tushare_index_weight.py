from collections.abc import Iterable
from typing import Any, Dict, List, Optional
from datetime import datetime, timedelta

import pandas as pd

# 假设 TushareTask 是 Tushare 相关任务的基类。
# 如果导入路径不同，请相应调整。
from alphahome.fetchers.sources.tushare.tushare_task import TushareTask
from alphahome.common.task_system.task_decorator import task_register


@task_register()
class TushareIndexWeightTask(TushareTask):
    """
    从Tushare获取指数成分股及其权重的任务。
    API: index_weight (月度数据)
    """

    # 1. 核心属性 (类似于 tushare_index_swdaily.py)
    domain = "index"  # 业务域标识
    name = "tushare_index_weight"  # 任务标识符
    description = "获取指数成分股及权重(月度)"  # 已是中文，无需修改
    table_name = "index_weight"  # 默认数据库表名
    primary_keys = ["index_code", "con_code", "trade_date"]  # 基于Tushare的输出确定
    date_column = "trade_date"  # 用于增量逻辑的主要日期列
    default_start_date = (
        "20050101"  # 如果数据库中无数据，默认的起始日期，可根据需要调整
    )

    # --- 代码级别的默认配置 (可被 config.json 文件覆盖) ---
    default_concurrent_limit = 2 # 恢复并发数
    default_rate_limit_delay = 10 
    default_page_size = (
        6000  # TushareAPI 处理分页；index_weight 是月度数据，此限制通常不触发
    )
    max_batch_days = 366

    # 2. TushareTask 特有的属性
    api_name = "index_weight"  # Tushare API 名称
    fields = ["index_code", "con_code", "trade_date", "weight"]  # 需要获取的字段

    # 3. 列名映射 (如果API字段名与数据库列名不同)
    column_mapping = {
        # "api_field_name": "db_column_name"
        # 对于 index_weight, API 字段与期望的数据库列名一致, 因此可能为空
    }

    # 4. 数据类型转换
    transformations = {
        "weight": lambda x: pd.to_numeric(x, errors="coerce"),
        # trade_date 通常由基类的 _process_date_column 方法处理 (如果存在)
    }

    # 5. 数据库表结构
    schema_def = {
        "index_code": {"type": "VARCHAR(20)", "constraints": "NOT NULL"},
        "con_code": {"type": "VARCHAR(20)", "constraints": "NOT NULL"},
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        "weight": {"type": "NUMERIC(8,6)"},
        # update_time 通常由基类自动添加
        # 主键和 date_column 的索引通常由基类处理
    }

    # 6. 自定义索引 (如果除了主键和 date_column 外还需要其他索引)
    indexes = [
        {
            "name": "idx_tushare_index_weight_code_trade_date",
            "columns": "index_code, trade_date",
        },
        {
            "name": "idx_tushare_index_weight_update_time",
            "columns": "update_time",
        }  # 新增 update_time 索引
    ]

    # 7. 数据验证规则
    validations = [
        (lambda df: df['index_code'].notna(), "指数代码不能为空"),
        (lambda df: df['con_code'].notna(), "成分代码不能为空"),
        (lambda df: df['trade_date'].notna(), "交易日期不能为空"),
        (lambda df: df['weight'].isna() | df['weight'].between(-100, 100), "权重应在-100到100之间或为空"),
    ]

    # 构造函数：基类的 __init__ 方法期望处理 task_id, task_name, cfg, db_manager, api, logger 参数。
    # 上面定义的类属性将被基类使用。
    # 如果需要基类 TushareTask 之外的特定初始化逻辑，
    # 可以添加一个 __init__ 方法，并首先调用 super().__init__(...)。
    # 目前，我们假设基类像在 tushare_index_swdaily.py 中那样充分处理了这些。

    # 移除 _adjust_dates_for_monthly_api 方法

    # 移除 get_index_codes 方法，因为不再需要预先获取所有指数代码

    async def get_index_codes(self) -> List[str]:
        """
        使用 'etf_index' API 获取所有唯一的Tushare指数代码。
        """
        self.logger.debug(
            f"任务 {self.name} 正在从 'etf_index' API 获取所有指数代码。"
        )
        try:
            if not self.api:
                self.logger.error("TushareAPI 实例 (self.api) 不可用。")
                return []

            df_codes = await self.api.query(
                api_name="etf_index", fields=["ts_code"]
            )

            if df_codes is not None and not df_codes.empty:
                unique_codes = df_codes["ts_code"].unique().tolist()
                self.logger.info(f"成功获取 {len(unique_codes)} 个唯一指数代码。")
                return unique_codes
            else:
                self.logger.warning(
                    "从 'etf_index' API 返回的指数代码为空或DataFrame为空。"
                )
                return []
        except Exception as e:
            self.logger.error(
                f"获取任务 {self.name} 的指数代码时出错: {e}", exc_info=True
            )
            return []

    async def _determine_date_range(self) -> Optional[Dict[str, str]]:
        """
        重写此方法以实现无 look_back 的智能增量更新。
        它会从数据库中的最后日期开始，但不像通用实现那样回看N天。
        """
        self.logger.info(f"任务 {self.name}: 正在确定无 look_back 的智能增量日期范围...")
        
        last_date = await self.get_latest_date() # type: ignore
        
        today = datetime.now().date()
        latest_complete_month_end = today.replace(day=1) - timedelta(days=1)

        if last_date and last_date.year == today.year and last_date.month == today.month:
            self._smart_skip_reason = f"SMART 模式最新指数权重日期 {last_date:%Y-%m-%d} 已覆盖当前月份"
            self.logger.info(f"任务 {self.name}: 最新数据已是当前月份，跳过本次执行。")
            return None

        latest_complete_session = latest_complete_month_end
        # Monthly weights carry the final trading date, which can precede a
        # weekend/holiday month-end. Require the calendar boundary to exist.
        if last_date and last_date < latest_complete_month_end:
            calendar = await self.db.fetch_one(
                """SELECT MAX(cal_date) FILTER (WHERE is_open=1) AS last_open,
                          MAX(cal_date) AS calendar_end
                   FROM rawdata.others_calendar
                   WHERE exchange='SSE' AND cal_date BETWEEN $1 AND $2""",
                latest_complete_month_end.replace(day=1), latest_complete_month_end,
            )
            if not calendar or calendar['calendar_end'] != latest_complete_month_end or not calendar['last_open']:
                raise ValueError('index_weight_month_end_calendar_missing')
            latest_complete_session = calendar['last_open']

        if last_date and last_date >= latest_complete_session:
            self._smart_skip_reason = (
                f"SMART 模式最新指数权重日期 {last_date:%Y-%m-%d} 已覆盖最近完整月末 "
                f"{latest_complete_month_end:%Y-%m-%d} 的最后交易日 "
                f"{latest_complete_session:%Y-%m-%d}；当前月份尚未结束"
            )
            self.logger.info("任务 %s: %s", self.name, self._smart_skip_reason)
            return None

        if last_date:
            start_date = last_date + timedelta(days=1)
            end_date = datetime.now()
            self.logger.info(f"任务 {self.name}: 找到最后日期 {last_date.strftime('%Y-%m-%d')}，将从 {start_date.strftime('%Y-%m-%d')} 开始更新。")
        else:
            start_date_str = self.default_start_date
            start_date = datetime.strptime(start_date_str, "%Y%m%d")
            end_date = datetime.now()
            self.logger.info(f"任务 {self.name}: 未找到数据，将从默认起始日期 {start_date_str} 开始更新。")

        return {
            "start_date": start_date.strftime("%Y%m%d"),
            "end_date": end_date.strftime("%Y%m%d"),
        }



    async def get_batch_list(self, **kwargs: Any) -> List[Dict[str, Any]]:
        """
        按指数代码生成精确、不扩边界的日期范围批次。

        index_weight 的增量水位由数据库最新日期决定，批次规划不得把
        该范围扩展到年初或月初，否则单日增量会退化为全历史重抓。
        """
        # 参数提取和验证
        start_date_str = kwargs.get("start_date")
        end_date_str = kwargs.get("end_date")

        if not start_date_str or not end_date_str:
            self.logger.error(f"任务 {self.name}: 缺少必要的日期参数")
            return []

        # 手动补库需要能够精确指定指数，否则一次缺口修复会扩成全市场抓取。
        # 未指定时继续沿用原来的 ETF 指数全集，保持智能更新兼容性。
        index_codes = self._normalize_requested_index_codes(
            kwargs.get("index_codes"), kwargs.get("index_code")
        )
        if not index_codes:
            index_codes = self._normalize_requested_index_codes(
                self.task_specific_config.get("index_codes"),
                self.task_specific_config.get("index_code"),
            )
        if not index_codes:
            index_codes = await self.get_index_codes()
            extra_codes = self._normalize_requested_index_codes(
                self.task_specific_config.get("extra_index_codes")
            )
            index_codes = list(dict.fromkeys([*index_codes, *extra_codes]))
        if not index_codes:
            self.logger.warning(f"任务 {self.name}: 未找到指数代码以创建批处理")
            return []

        try:
            time_batches = self._split_exact_date_range(
                str(start_date_str),
                str(end_date_str),
            )
        except ValueError as exc:
            self.logger.error("任务 %s: 日期范围无效: %s", self.name, exc)
            return []

        if not time_batches:
            self.logger.warning(f"任务 {self.name}: 未生成任何时间批次")
            return []

        self.logger.info(
            "任务 %s: 生成 %d 个精确日期批次，边界 %s-%s",
            self.name,
            len(time_batches),
            start_date_str,
            end_date_str,
        )

        # 转换为任务特定的API参数批次
        batches = []
        for index_code in index_codes:
            for time_batch in time_batches:
                batches.append({
                    "index_code": index_code,
                    "start_date": time_batch["start_date"],
                    "end_date": time_batch["end_date"]
                })

        self.logger.info(
            f"任务 {self.name}: 成功生成 {len(batches)} 个批次 "
            f"({len(index_codes)} 个指数 × {len(time_batches)} 个时间批次)"
        )
        return batches

    @staticmethod
    def _normalize_requested_index_codes(
        index_codes: Any = None,
        index_code: Any = None,
    ) -> List[str]:
        """Return de-duplicated explicit index codes in caller order."""

        requested: List[Any] = []
        for value in (index_codes, index_code):
            if value is None:
                continue
            if isinstance(value, str):
                requested.extend(part for part in value.replace(";", ",").split(","))
            elif isinstance(value, Iterable):
                requested.extend(value)
            else:
                requested.append(value)

        normalized: List[str] = []
        seen: set[str] = set()
        for value in requested:
            code = str(value or "").strip().upper()
            if not code or code in seen:
                continue
            seen.add(code)
            normalized.append(code)
        return normalized

    @classmethod
    def _split_exact_date_range(
        cls,
        start_date: str,
        end_date: str,
    ) -> List[Dict[str, str]]:
        start = datetime.strptime(start_date, "%Y%m%d")
        end = datetime.strptime(end_date, "%Y%m%d")
        if start > end:
            return []

        batches: List[Dict[str, str]] = []
        cursor = start
        while cursor <= end:
            chunk_end = min(
                cursor + timedelta(days=cls.max_batch_days - 1),
                end,
            )
            batches.append(
                {
                    "start_date": cursor.strftime("%Y%m%d"),
                    "end_date": chunk_end.strftime("%Y%m%d"),
                }
            )
            cursor = chunk_end + timedelta(days=1)
        return batches
    
