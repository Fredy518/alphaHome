"""
整合数据库操作Mixin - 提供完整的数据库操作接口

该模块整合了原本的SQLOperationsMixin和DataOperationsMixin的所有功能，
提供统一的数据库操作接口，简化架构并提高维护效率。

保留了所有原有功能，确保向后兼容性。
"""

import asyncio
import time
from datetime import datetime, date
from typing import Any, Dict, List, Optional, Union

import asyncpg
import pandas as pd

from ..data_cleaning import normalize_database_string
from ..stream_commit import write_transaction
import psycopg2.extras


class BatchPerformanceMonitor:
    """批量操作性能监控器

    用于监控和记录数据库批量操作的性能指标，包括：
    - 批次大小和处理时间
    - 吞吐量计算
    - 性能趋势分析
    - 最优批次大小建议
    """

    def __init__(self, max_history: int = 100):
        """初始化性能监控器

        Args:
            max_history: 保留的历史记录最大数量
        """
        self.max_history = max_history
        self.performance_history = []
        self.total_operations = 0
        self.total_rows_processed = 0
        self.total_processing_time = 0.0

    def record_batch_performance(self, batch_size: int, processing_time: float,
                               operation_type: str = "copy_from_dataframe"):
        """记录批次性能数据

        Args:
            batch_size: 批次大小（行数）
            processing_time: 处理时间（秒）
            operation_type: 操作类型
        """
        if processing_time <= 0:
            return  # 避免除零错误

        throughput = batch_size / processing_time

        performance_record = {
            'timestamp': time.time(),
            'batch_size': batch_size,
            'processing_time': processing_time,
            'throughput': throughput,
            'operation_type': operation_type
        }

        self.performance_history.append(performance_record)

        # 限制历史记录数量
        if len(self.performance_history) > self.max_history:
            self.performance_history.pop(0)

        # 更新总计数据
        self.total_operations += 1
        self.total_rows_processed += batch_size
        self.total_processing_time += processing_time

    def get_performance_summary(self, latest_record: Dict[str, Any]) -> Dict[str, Any]:
        """获取性能摘要统计

        Args:
            latest_record: 最近一次操作的性能记录

        Returns:
            包含性能统计信息的字典
        """
        if not self.performance_history:
            return {
                'total_operations': 0,
                'total_rows_processed': 0,
                'average_throughput': 0,
                'recent_average_throughput': 0,
                'optimal_batch_size': 5000  # 初始建议值
            }

        # --- 新的动态建议逻辑 ---
        current_size = latest_record['batch_size']
        time_taken = latest_record['processing_time']
        
        if time_taken < 15:
            # 性能非常好，建议显著增加
            suggested_size = current_size * 1.5
        elif time_taken < 45:
            # 性能良好，建议适度增加
            suggested_size = current_size * 1.2
        elif time_taken > 90:
            # 性能较差，建议减少
            suggested_size = current_size * 0.75
        else:
            # 性能可接受，维持现状
            suggested_size = float(current_size)

        # 将建议值规整到最近的500倍数，并确保不小于2000
        optimal_batch_size = max(2000, round(suggested_size / 500) * 500)

        recent_records = self.performance_history[-10:]
        recent_throughput = sum(r['throughput'] for r in recent_records) / len(recent_records)

        overall_throughput = (
            self.total_rows_processed / self.total_processing_time
            if self.total_processing_time > 0 else 0
        )

        return {
            'total_operations': self.total_operations,
            'total_rows_processed': self.total_rows_processed,
            'average_throughput': overall_throughput,
            'recent_average_throughput': recent_throughput,
            'optimal_batch_size': int(optimal_batch_size),
            'recent_performance': recent_records
        }


class DatabaseOperationsMixin:
    """整合数据库操作Mixin

    职责：
    ----
    整合了基础SQL操作和高级数据操作功能，提供完整的数据库操作接口。
    这是原SQLOperationsMixin和DataOperationsMixin的整合版本，保留了所有原有功能。

    功能分层：
    --------
    **基础SQL操作层**（原SQLOperationsMixin功能）：
    - execute系列: 执行SQL语句，返回影响行数或执行状态
    - fetch系列: 执行查询，返回结果集（全部/单行/单值）
    - executemany: 批量执行相同SQL的多组参数
    - 同步模式接口: 支持同步环境的操作

    **高级数据操作层**（原DataOperationsMixin功能）：
    - copy_from_dataframe: 利用PostgreSQL COPY命令实现高速数据导入
    - upsert: 基于冲突检测的智能插入或更新操作
    - 数据预处理: 自动处理空值、特殊字符、日期格式转换
    - 临时表策略: 使用临时表提高批量操作的安全性和性能

    **性能监控层**（新增功能）：
    - 批量操作性能监控: 记录批次大小、处理时间、吞吐量
    - 性能趋势分析: 分析历史性能数据，提供优化建议
    - 智能日志记录: 详细记录关键性能指标

    设计特点：
    --------
    1. **功能完整**: 包含所有原有功能，确保向后兼容
    2. **性能优先**: 使用PostgreSQL原生COPY命令，比INSERT快10-100倍
    3. **数据安全**: 通过临时表和事务确保数据一致性
    4. **模式适配**: 同时支持异步asyncpg和同步psycopg2操作
    5. **类型智能**: 自动识别和转换日期、数值等特殊类型
    6. **性能监控**: 内置性能监控和分析功能

    迁移说明：
    --------
    该组件整合了以下原组件的功能：
    - SQLOperationsMixin: 所有基础SQL操作方法
    - DataOperationsMixin: 所有高级数据操作方法

    原组件仍然可用以确保向后兼容，但建议新代码使用此整合组件。
    """

    def __init__(self, *args, **kwargs):
        """初始化数据库操作Mixin

        初始化性能监控器和其他必要组件
        """
        super().__init__(*args, **kwargs)

        # 初始化性能监控器
        self._performance_monitor = BatchPerformanceMonitor()

        # 性能监控开关（可通过配置控制）
        self._enable_performance_monitoring = True

    # ============================================================================
    # 基础SQL操作部分（原SQLOperationsMixin的所有功能）
    # ============================================================================

    async def execute(self, query: str, *args, **kwargs):
        """执行SQL语句

        Args:
            query (str): SQL语句
            *args: SQL位置参数
            **kwargs: SQL关键字参数

        Returns:
            Any: 执行结果
        """
        # Note: This method is low-level and does not automatically resolve table names.
        # It's intended for raw SQL execution. Higher-level methods should handle resolution.
        if self.pool is None:  # type: ignore
            await self.connect()  # type: ignore

        async with self.pool.acquire() as conn:  # type: ignore
            try:
                result = await conn.execute(query, *args, **kwargs)
                return result
            except Exception as e:
                self.logger.error(  # type: ignore
                    f"SQL执行失败: {str(e)}\nSQL: {query}\n位置参数: {args}\n关键字参数: {kwargs}"
                )
                raise

    async def fetch(self, query: str, *args, **kwargs):
        """执行查询并返回所有结果

        Args:
            query (str): SQL查询语句
            *args: SQL位置参数
            **kwargs: SQL关键字参数

        Returns:
            List[asyncpg.Record]: 查询结果记录列表
        """
        if self.pool is None:  # type: ignore
            await self.connect()  # type: ignore

        async with self.pool.acquire() as conn:  # type: ignore
            try:
                result = await conn.fetch(query, *args, **kwargs)
                return result
            except Exception as e:
                self.logger.error(  # type: ignore
                    f"SQL查询失败: {str(e)}\nSQL: {query}\n位置参数: {args}\n关键字参数: {kwargs}"
                )
                raise

    async def fetch_one(self, query: str, *args, **kwargs):
        """执行查询并返回第一行结果

        Args:
            query (str): SQL查询语句
            *args: SQL位置参数
            **kwargs: SQL关键字参数

        Returns:
            Optional[asyncpg.Record]: 查询结果的第一行记录，如果没有结果则返回None
        """
        if self.pool is None:  # type: ignore
            await self.connect()  # type: ignore

        async with self.pool.acquire() as conn:  # type: ignore
            try:
                result = await conn.fetchrow(query, *args, **kwargs)
                return result
            except Exception as e:
                self.logger.error(  # type: ignore
                    f"SQL查询失败: {str(e)}\nSQL: {query}\n位置参数: {args}\n关键字参数: {kwargs}"
                )
                raise

    async def fetch_val(self, query: str, *args, **kwargs):
        """执行查询并返回第一行第一列的值

        Args:
            query (str): SQL查询语句
            *args: SQL位置参数
            **kwargs: SQL关键字参数

        Returns:
            Any: 查询结果的第一行第一列的值，如果没有结果则返回None
        """
        if self.pool is None:  # type: ignore
            await self.connect()  # type: ignore

        async with self.pool.acquire() as conn:  # type: ignore
            try:
                result = await conn.fetchval(query, *args, **kwargs)
                return result
            except Exception as e:
                self.logger.error(  # type: ignore
                    f"SQL查询失败: {str(e)}\nSQL: {query}\n位置参数: {args}\n关键字参数: {kwargs}"
                )
                raise

    # === 统一同步方法接口 ===

    def execute_sync(self, query: str, params: Optional[tuple] = None):
        """同步执行SQL语句"""
        # Note: Low-level method, no table name resolution.
        if self.mode == "async":  # type: ignore
            # 异步模式：包装异步方法
            if params:
                return self._run_sync(self.execute(query, *params))  # type: ignore
            else:
                return self._run_sync(self.execute(query))  # type: ignore
        elif self.mode == "sync":  # type: ignore
            # 同步模式：直接使用 psycopg2
            connection = self._get_sync_connection()  # type: ignore
            try:
                with connection.cursor() as cursor:
                    cursor.execute(query, params)
                    connection.commit()
                    return cursor.rowcount
            except Exception as e:
                self.logger.error(f"同步SQL执行失败: {e}\nSQL: {query}\n参数: {params}")  # type: ignore
                connection.rollback()
                raise

    def fetch_sync(self, query: str, params: Optional[tuple] = None):
        """同步执行查询并返回所有结果"""
        if self.mode == "async":  # type: ignore
            # 异步模式：包装异步方法
            if params:
                return self._run_sync(self.fetch(query, *params))  # type: ignore
            else:
                return self._run_sync(self.fetch(query))  # type: ignore
        elif self.mode == "sync":  # type: ignore
            # 同步模式：直接使用 psycopg2
            connection = self._get_sync_connection()  # type: ignore
            try:
                with connection.cursor(
                    cursor_factory=psycopg2.extras.RealDictCursor
                ) as cursor:
                    cursor.execute(query, params)
                    rows = cursor.fetchall()
                    return [dict(row) for row in rows]
            except Exception as e:
                self.logger.error(f"同步SQL查询失败: {e}\nSQL: {query}\n参数: {params}")  # type: ignore
                connection.rollback()
                raise

    def fetch_one_sync(self, query: str, params: Optional[tuple] = None):
        """同步执行查询并返回第一行结果"""
        if self.mode == "async":  # type: ignore
            # 异步模式：包装异步方法
            if params:
                return self._run_sync(self.fetch_one(query, *params))  # type: ignore
            else:
                return self._run_sync(self.fetch_one(query))  # type: ignore
        elif self.mode == "sync":  # type: ignore
            # 同步模式：直接使用 psycopg2
            connection = self._get_sync_connection()  # type: ignore
            try:
                with connection.cursor(
                    cursor_factory=psycopg2.extras.RealDictCursor
                ) as cursor:
                    cursor.execute(query, params)
                    row = cursor.fetchone()
                    return dict(row) if row else None
            except Exception as e:
                self.logger.error(f"同步SQL查询失败: {e}\nSQL: {query}\n参数: {params}")  # type: ignore
                connection.rollback()
                raise

    def fetch_val_sync(self, query: str, params: Optional[tuple] = None):
        """同步执行查询并返回第一行第一列的值"""
        if self.mode == "async":  # type: ignore
            # 异步模式：包装异步方法
            if params:
                return self._run_sync(self.fetch_val(query, *params))  # type: ignore
            else:
                return self._run_sync(self.fetch_val(query))  # type: ignore
        elif self.mode == "sync":  # type: ignore
            # 同步模式：直接使用 psycopg2
            connection = self._get_sync_connection()  # type: ignore
            try:
                with connection.cursor() as cursor:
                    cursor.execute(query, params)
                    row = cursor.fetchone()
                    return row[0] if row else None
            except Exception as e:
                self.logger.error(f"同步SQL查询失败: {e}\nSQL: {query}\n参数: {params}")  # type: ignore
                connection.rollback()
                raise

    async def executemany(
        self,
        query: str,
        args_list: List[tuple],
        stop_event: Optional[asyncio.Event] = None,
    ):
        """批量执行相同SQL的多组参数

        Args:
            query (str): SQL语句
            args_list (List[tuple]): 参数列表
            stop_event (Optional[asyncio.Event]): 停止事件

        Returns:
            Any: 执行结果
        """
        if self.pool is None:  # type: ignore
            await self.connect()  # type: ignore

        async with self.pool.acquire() as conn:  # type: ignore
            try:
                if stop_event and stop_event.is_set():
                    raise asyncio.CancelledError("批量执行在开始前被取消")

                result = await conn.executemany(query, args_list)
                return result
            except Exception as e:
                self.logger.error(  # type: ignore
                    f"批量SQL执行失败: {str(e)}\nSQL: {query}\n参数列表数量: {len(args_list)}"
                )
                raise

    # ============================================================================
    # 高级数据操作部分（原DataOperationsMixin的所有功能）
    # ============================================================================

    def _parse_date_string(self, date_str: str) -> Optional[date]:
        """解析日期字符串为Python date对象
        
        支持的格式：
        - YYYYMMDD (如: 20240101)
        - YYYY-MM-DD (如: 2024-01-01)
        - 其他pandas能识别的格式
        
        Args:
            date_str: 日期字符串
            
        Returns:
            date对象或None（如果解析失败）
        """
        if not date_str or pd.isna(date_str):
            return None
            
        try:
            # 尝试YYYYMMDD格式
            if len(date_str) == 8 and date_str.isdigit():
                return datetime.strptime(date_str, "%Y%m%d").date()
            
            # 尝试YYYY-MM-DD格式
            if len(date_str) == 10 and date_str.count('-') == 2:
                return datetime.strptime(date_str, "%Y-%m-%d").date()
            
            # 使用pandas的通用日期解析
            parsed_date = pd.to_datetime(date_str, errors='coerce')
            if pd.notna(parsed_date):
                return parsed_date.date()
                
        except Exception as e:
            self.logger.warning(f"无法解析日期字符串 '{date_str}': {e}") # type: ignore
            
        return None

    def _get_date_and_timestamp_columns_from_target(self, target: Any) -> tuple[set, set]:
        """从目标对象获取日期和时间戳列名集合
        
        Args:
            target: 目标表对象或表名
            
        Returns:
            一个元组，包含两个集合: (日期列名, 时间戳列名)
        """
        date_columns = set()
        timestamp_columns = set()
        
        # 如果target有schema_def属性，从中提取日期列
        if hasattr(target, 'schema_def') and target.schema_def:
            for col_name, col_def in target.schema_def.items():
                col_type = (
                    col_def.get("type", "").upper()
                    if isinstance(col_def, dict)
                    else str(col_def).upper()
                )
                if "TIMESTAMP" in col_type:
                    timestamp_columns.add(col_name)
                elif "DATE" in col_type:
                    date_columns.add(col_name)
        
        return date_columns, timestamp_columns

    def _get_bulk_copy_setting(self, key: str, default: int) -> int:
        """读取批量写入设置，优先使用实例属性，其次使用配置文件。"""
        raw_value = getattr(self, key, None)
        if raw_value is None:
            try:
                from ..config_manager import load_config

                config = load_config() or {}
                raw_value = config.get("database", {}).get(key, default)
            except Exception:
                raw_value = default

        try:
            value = int(raw_value)
        except (TypeError, ValueError):
            return default
        return value if value > 0 else default

    async def copy_from_dataframe(
        self,
        df: pd.DataFrame,
        target: Any,
        conflict_columns: Optional[List[str]] = None,
        update_columns: Optional[List[str]] = None,
        timestamp_column: Optional[str] = None,
        replace_existing: bool = False,
    ):
        """将DataFrame数据高效复制并可选地UPSERT到数据库表中。

        利用 PostgreSQL 的 COPY 命令和临时表实现高效数据加载。
        如果指定了 conflict_columns，则执行 UPSERT (插入或更新) 操作。

        性能监控：
        --------
        该方法内置性能监控功能，会自动记录：
        - 批次大小（DataFrame行数）
        - 处理时间（从开始到完成的总时间）
        - 吞吐量（行数/秒）
        - 操作类型（copy_from_dataframe 或 upsert）

        Args:
            df (pd.DataFrame): 要复制的DataFrame。
            target (Any): 目标表，可以是表名字符串或任务对象。
            conflict_columns (Optional[List[str]]): 用于检测冲突的列名列表。如果为None，则执行简单插入。
            update_columns (Optional[List[str]]): 发生冲突时要更新的列名列表。
                                                如果为None且conflict_columns已指定，则更新所有非冲突列。
            timestamp_column (Optional[str]): 时间戳列名。如果指定并在冲突时更新，
                                             如果其他数据列发生变化或特定条件下，该列将自动更新为当前时间。
            replace_existing (bool): 是否在同一事务中用完整 DataFrame 替换目标表。
                                     临时表加载成功后才锁表、删除旧数据并写入新快照。

        Returns:
            int: 影响的总行数 (指通过COPY命令加载到临时表的行数)。

        Raises:
            ValueError: 如果参数无效或DataFrame为空。
            Exception: 如果发生数据库操作错误。
        """
        # 性能监控：记录开始时间
        start_time = time.time()
        batch_size = len(df)
        operation_type = (
            "replace_from_dataframe"
            if replace_existing
            else "upsert" if conflict_columns else "copy_from_dataframe"
        )
        if self.pool is None: # type: ignore
            await self.connect() # type: ignore

        schema, table_name = self.resolver.get_schema_and_table(target) # type: ignore
        resolved_table_name = f'"{schema}"."{table_name}"'

        if df.empty:
            self.logger.info( # type: ignore
                f"COPY_FROM_DATAFRAME (表: {resolved_table_name}): DataFrame为空，跳过操作。"
            )
            return 0

        received_versions = df.attrs.get('received_source_versions')
        selected_flags = df.attrs.get('financial_selected_flags')
        if received_versions is not None:
            # COPY needs the values, while the archive is written once in the
            # same transaction. Do not deep-copy it for every column/chunk.
            df = pd.DataFrame(df, copy=False)
        df_columns = list(df.columns)

        # 检查时间戳列是否存在于DataFrame中
        generated_timestamp = bool(timestamp_column and timestamp_column not in df_columns)
        if generated_timestamp:
            self.logger.debug( # type: ignore
                f"COPY_FROM_DATAFRAME (表: {resolved_table_name}): 时间戳列 '{timestamp_column}' 未在DataFrame列中找到，自动添加当前时间。"
            )
            df = df.copy()
            df[timestamp_column] = datetime.now()
            df_columns = list(df.columns)

        # 获取目标表的日期列信息
        date_columns, timestamp_columns = self._get_date_and_timestamp_columns_from_target(target)

        # 创建一个唯一的临时表名
        timestamp_ms = int(datetime.now().timestamp() * 1000)
        # 从解析后的名称中获取不带schema的表名用于临时表
        simple_table_name = table_name.strip('"')
        temp_table = f"temp_{simple_table_name}_{timestamp_ms}_{id(df)}"
        copy_chunk_size = self._get_bulk_copy_setting("copy_records_chunk_size", 200000)
        copy_timeout_seconds = self._get_bulk_copy_setting("copy_records_timeout_seconds", 600)
        bulk_execute_default_timeout = 3600 if batch_size > copy_chunk_size else 600
        bulk_execute_timeout_seconds = self._get_bulk_copy_setting(
            "bulk_execute_timeout_seconds",
            bulk_execute_default_timeout,
        )

        create_temp_table_sql = f'''
        CREATE TEMPORARY TABLE "{temp_table}" (LIKE {resolved_table_name} INCLUDING DEFAULTS) ON COMMIT DROP;
        '''

        # --- 使用生成器准备记录以减少内存占用 ---
        async def _df_to_records_generator(df_internal: pd.DataFrame):
            datetime_positions = {
                index for index, dtype in enumerate(df_internal.dtypes)
                if pd.api.types.is_datetime64_any_dtype(dtype)
            }
            for row_tuple in df_internal.itertuples(index=False, name=None):
                processed_values = []
                for i, val in enumerate(row_tuple):
                    col_name = df_columns[i]
                    
                    if pd.isna(val):
                        processed_values.append(None)
                    elif isinstance(val, str):
                        # 检查是否是日期列
                        if col_name in date_columns.union(timestamp_columns):
                            # 尝试解析日期字符串
                            parsed_date = self._parse_date_string(val)
                            processed_values.append(parsed_date)
                        else:
                            # 与 BaseTask 保存前主键去重共享同一套清洗规则。
                            # 不要替换双引号，让 asyncpg 自己处理。
                            processed_values.append(normalize_database_string(val))
                    elif i in datetime_positions or isinstance(val, (datetime, pd.Timestamp)):
                        # 处理pandas datetime对象
                        if pd.isnull(val): # type: ignore
                            processed_values.append(None)
                        else:
                            # 如果是纯日期列，则截断时间
                            if col_name in date_columns:
                                processed_values.append(val.date() if hasattr(val, 'date') else val)
                            else:
                                # 对于时间戳列，保留完整的 datetime 对象 (asyncpg会处理)
                                processed_values.append(val)
                    else:
                        processed_values.append(val)
                
                record = tuple(processed_values)
                yield record

        def _parse_copy_count(copy_result: Any, fallback_count: int) -> int:
            if isinstance(copy_result, str) and copy_result.startswith('COPY '):
                return int(copy_result.split()[1])
            return copy_result if isinstance(copy_result, int) else fallback_count

        async with self.pool.acquire() as conn: # type: ignore
            async with write_transaction(self, conn):
                try:
                    # 1. 创建临时表
                    await conn.execute(create_temp_table_sql)
                    self.logger.debug(f"已创建临时表 {temp_table}") # type: ignore

                    # 2. 使用 COPY 高效加载数据到临时表
                    copy_count = 0
                    total_chunks = (batch_size + copy_chunk_size - 1) // copy_chunk_size
                    if total_chunks > 1:
                        self.logger.info(  # type: ignore
                            f"COPY_FROM_DATAFRAME (表: {resolved_table_name}): "
                            f"总行数 {batch_size}，将分 {total_chunks} 个COPY块写入临时表，"
                            f"每块最多 {copy_chunk_size} 行。"
                        )

                    for chunk_index, start_idx in enumerate(
                        range(0, batch_size, copy_chunk_size),
                        start=1,
                    ):
                        end_idx = min(start_idx + copy_chunk_size, batch_size)
                        chunk_df = df.iloc[start_idx:end_idx]
                        records_iterable = _df_to_records_generator(chunk_df)
                        copy_result = await conn.copy_records_to_table(
                            temp_table,
                            records=records_iterable,
                            columns=df_columns,
                            timeout=copy_timeout_seconds,
                        )
                        chunk_count = _parse_copy_count(copy_result, len(chunk_df))
                        copy_count += chunk_count
                        if total_chunks > 1:
                            self.logger.debug(  # type: ignore
                                f"COPY_FROM_DATAFRAME (表: {resolved_table_name}): "
                                f"已复制块 {chunk_index}/{total_chunks}，"
                                f"行范围 {start_idx}-{end_idx - 1}，"
                                f"本块 {chunk_count} 行。"
                            )

                    self.logger.debug(f"已复制 {copy_count} 条记录到 {temp_table}") # type: ignore

                    from ..source_observations import record_financial_observations
                    await record_financial_observations(
                        conn, target=target, resolved_table=resolved_table_name,
                        temp_table=temp_table, columns=df_columns,
                        primary_keys=conflict_columns,
                        timestamp_column=timestamp_column,
                        received_versions=received_versions,
                        selected_flags=selected_flags,
                    )

                    # 3. 从临时表插入/更新到目标表
                    target_col_str = ", ".join([f'"{col}"' for col in df_columns])
                    # 自动落库时间统一使用数据库时钟；客户端 datetime.now()
                    # 仅供临时 COPY 占位，不能与冲突更新的数据库时区混用。
                    # 调用方显式提供的时间戳继续原样用于新增行。
                    select_col_str = ", ".join(
                        f'CURRENT_TIMESTAMP AS "{col}"'
                        if generated_timestamp and col == timestamp_column else f'"{col}"'
                        for col in df_columns
                    )

                    if replace_existing:
                        # 完整快照替换：先把所有新数据复制到事务内临时表，成功后再短暂
                        # 锁定目标表并替换。任一步失败都会由外层事务回滚，旧快照仍可见。
                        await conn.execute(
                            f"LOCK TABLE {resolved_table_name} IN ACCESS EXCLUSIVE MODE;",
                            timeout=bulk_execute_timeout_seconds,
                        )
                        await conn.execute(
                            f"DELETE FROM {resolved_table_name};",
                            timeout=bulk_execute_timeout_seconds,
                        )
                        replace_sql = f'''
                        INSERT INTO {resolved_table_name} ({target_col_str})
                        SELECT {select_col_str} FROM "{temp_table}";
                        '''
                        await conn.execute(
                            replace_sql,
                            timeout=bulk_execute_timeout_seconds,
                        )
                    elif conflict_columns:
                        # --- UPSERT 逻辑 ---
                        conflict_col_str = ", ".join([f'"{col}"' for col in conflict_columns])

                        # 确定要更新的列
                        if update_columns is None:
                            # 如果未指定更新列，则更新所有非冲突列
                            update_columns = [col for col in df_columns if col not in conflict_columns]
                        elif update_columns and timestamp_column and timestamp_column not in conflict_columns:
                            # 调用方可能在自动补时间戳之前计算显式更新列。
                            # 更新业务值时仍须维护时间戳；不要修改调用方的列表，
                            # 也不要改变显式空列表的 DO NOTHING 语义。
                            update_columns = list(update_columns)
                            if timestamp_column not in update_columns:
                                update_columns.append(timestamp_column)

                        if update_columns:
                            # 构建更新子句，处理时间戳列的特殊逻辑
                            update_clauses = []
                            for col in update_columns:
                                if col == timestamp_column:
                                    # 时间戳列：仅当数据变化时更新
                                    non_ts_columns = [c for c in update_columns if c != timestamp_column]
                                    if non_ts_columns:
                                        # 检查非时间戳列是否有变化
                                        change_conditions = [
                                            f'{resolved_table_name}."{col}" IS DISTINCT FROM EXCLUDED."{col}"'
                                            for col in non_ts_columns
                                        ]
                                        change_condition = " OR ".join(change_conditions)
                                        update_clauses.append(
                                            f'"{col}" = CASE WHEN ({change_condition}) THEN CURRENT_TIMESTAMP ELSE {resolved_table_name}."{col}" END'
                                        )
                                    else:
                                        # 只有时间戳列需要更新，保持原值
                                        update_clauses.append(f'"{col}" = {resolved_table_name}."{col}"')
                                else:
                                    # 普通列：直接更新
                                    update_clauses.append(f'"{col}" = EXCLUDED."{col}"')

                            update_clause_str = ", ".join(update_clauses)

                            select_order = ""
                            if getattr(self, "sort_bulk_conflict_keys", False):
                                select_order = f" ORDER BY {conflict_col_str}"
                            unchanged_guard = ""
                            if (getattr(self, "skip_unchanged_upserts", False)
                                    or getattr(target, "skip_unchanged_upserts", False) is True):
                                comparison_columns = [
                                    col for col in update_columns if col != timestamp_column
                                ]
                                changes = " OR ".join(
                                    f'{resolved_table_name}."{col}" IS DISTINCT FROM EXCLUDED."{col}"'
                                    for col in comparison_columns
                                )
                                unchanged_guard = f" WHERE ({changes})" if changes else " WHERE FALSE"

                            upsert_sql = f'''
                            INSERT INTO {resolved_table_name} ({target_col_str})
                            SELECT {select_col_str} FROM "{temp_table}"{select_order}
                            ON CONFLICT ({conflict_col_str}) DO UPDATE SET
                                {update_clause_str}{unchanged_guard};
                            '''
                        else:
                            # 没有要更新的列，只执行插入（忽略冲突）
                            upsert_sql = f'''
                            INSERT INTO {resolved_table_name} ({target_col_str})
                            SELECT {select_col_str} FROM "{temp_table}"
                            ON CONFLICT ({conflict_col_str}) DO NOTHING;
                            '''

                        self.logger.debug(f"执行UPSERT: {upsert_sql[:200]}...") # type: ignore
                        await conn.execute(upsert_sql, timeout=bulk_execute_timeout_seconds)
                    else:
                        # --- 简单插入 ---
                        insert_sql = f'''
                        INSERT INTO {resolved_table_name} ({target_col_str})
                        SELECT {select_col_str} FROM "{temp_table}";
                        '''
                        self.logger.debug(f"执行INSERT: {insert_sql[:200]}...") # type: ignore
                        await conn.execute(insert_sql, timeout=bulk_execute_timeout_seconds)

                    # 性能监控：记录成功操作的性能数据
                    processing_time = time.time() - start_time

                    # 记录性能指标
                    if hasattr(self, '_performance_monitor') and self._enable_performance_monitoring:
                        self._performance_monitor.record_batch_performance(
                            batch_size=batch_size,
                            processing_time=processing_time,
                            operation_type=operation_type
                        )

                        # 获取最新的性能记录以生成建议
                        latest_record = self._performance_monitor.performance_history[-1]
                        stats = self._performance_monitor.get_performance_summary(latest_record)
                        throughput = stats['recent_average_throughput']
                        optimal_size = stats['optimal_batch_size']

                        self.logger.info(  # type: ignore
                            f"COPY_FROM_DATAFRAME (表: \"{schema}\".\"{table_name}\"): "
                            f"成功处理 {len(df)} 条记录 | "
                            f"耗时: {processing_time:.2f}s | "
                            f"吞吐量: {throughput:.0f} 行/秒 | "
                            f"建议批次大小: {optimal_size} 行"
                        )

                    return copy_count

                except Exception as e:
                    # 性能监控：记录失败操作的时间（用于分析）
                    processing_time = time.time() - start_time

                    self.logger.error( # type: ignore
                        f"COPY_FROM_DATAFRAME (表: {resolved_table_name}) 失败: {str(e)} "
                        f"| 失败前耗时: {processing_time:.2f}s | 批次大小: {batch_size} 行"
                    )
                    raise

    async def upsert(
        self,
        df: pd.DataFrame,
        target: Any,
        conflict_columns: List[str],
        update_columns: Optional[List[str]] = None,
        timestamp_column: Optional[str] = None,
    ):
        """高效的UPSERT操作（插入或更新）

        这是copy_from_dataframe的便捷包装，专门用于UPSERT操作。

        Args:
            df (pd.DataFrame): 要处理的DataFrame
            target (Any): 目标表，可以是表名字符串或任务对象
            conflict_columns (List[str]): 用于检测冲突的列名列表（必须）
            update_columns (Optional[List[str]]): 发生冲突时要更新的列名列表。
                                                如果为None，则更新所有非冲突列。
            timestamp_column (Optional[str]): 时间戳列名，用于智能更新时间戳

        Returns:
            int: 影响的行数

        Raises:
            ValueError: 如果conflict_columns为空
            Exception: 如果发生数据库操作错误
        """
        if not conflict_columns:
            raise ValueError("UPSERT操作必须指定conflict_columns")

        return await self.copy_from_dataframe(
            df=df,
            target=target,
            conflict_columns=conflict_columns,
            update_columns=update_columns,
            timestamp_column=timestamp_column,
        )

    async def replace_from_dataframe(
        self,
        df: pd.DataFrame,
        target: Any,
        timestamp_column: Optional[str] = None,
    ):
        """原子地用完整 DataFrame 替换目标表。"""
        return await self.copy_from_dataframe(
            df=df,
            target=target,
            timestamp_column=timestamp_column,
            replace_existing=True,
        )

    def get_performance_statistics(self) -> Dict[str, Any]:
        """获取数据库操作性能统计信息

        Returns:
            Dict[str, Any]: 包含性能统计信息的字典，包括：
                - total_operations: 总操作数
                - total_rows_processed: 总处理行数
                - average_throughput: 平均吞吐量（行/秒）
                - recent_average_throughput: 最近平均吞吐量
                - optimal_batch_size: 建议的最优批次大小
                - recent_performance: 最近的性能记录

        Example:
            >>> db_manager = create_async_manager(connection_string)
            >>> # ... 执行一些批量操作 ...
            >>> stats = db_manager.get_performance_statistics()
            >>> print(f"平均吞吐量: {stats['average_throughput']:.0f} 行/秒")
            >>> print(f"建议批次大小: {stats['optimal_batch_size']} 行")
        """
        if hasattr(self, '_performance_monitor'):
            return self._performance_monitor.get_performance_summary(self._performance_monitor.performance_history[-1])
        else:
            return {
                'total_operations': 0,
                'total_rows_processed': 0,
                'average_throughput': 0,
                'recent_average_throughput': 0,
                'optimal_batch_size': 5000,
                'recent_performance': [],
                'monitoring_enabled': False
            }

    def reset_performance_statistics(self):
        """重置性能统计信息

        清除所有历史性能数据，重新开始统计。
        适用于长期运行的应用程序定期清理统计数据。
        """
        if hasattr(self, '_performance_monitor'):
            self._performance_monitor = BatchPerformanceMonitor()
            if hasattr(self, 'logger'):
                self.logger.info("数据库操作性能统计信息已重置") # type: ignore

    def set_performance_monitoring(self, enabled: bool):
        """启用或禁用性能监控

        Args:
            enabled: True 启用性能监控，False 禁用
        """
        self._enable_performance_monitoring = enabled
        if hasattr(self, 'logger'):
            status = "启用" if enabled else "禁用"
            self.logger.info(f"数据库操作性能监控已{status}") # type: ignore

    async def get_all_physical_tables(self, schema_name: str) -> List[str]:
        """获取指定 schema 下的所有物理表名称。"""
        query = """
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = $1
        """
        try:
            records = await self.fetch(query, schema_name)
            return [record['tablename'] for record in records] if records else []
        except Exception as e:
            self.logger.error(f"获取 schema '{schema_name}' 的所有表时出错: {e}", exc_info=True)
            return []
