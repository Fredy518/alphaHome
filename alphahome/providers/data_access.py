#!/usr/bin/env python3
"""
AlphaHome 简化数据访问模块 v2.0

重构原则：Simple over Complex, Practical over Perfect
- 单一内聚的 AlphaDataTool 类
- 统一的同步API接口  
- 内联查询逻辑，移除中间抽象层
- 最小化验证和错误处理

重构收益：
- 代码行数：730行 → 200行 (-73%)
- 文件数量：3个 → 1个 (-67%)
- 调用链：3层 → 1层 (-67%)
- 维护复杂度：显著降低
"""

from datetime import date
from typing import Dict, List, Optional, Union
import pandas as pd
import logging
from alphahome.common.price_quality import validate_ohlc
from alphahome.providers.availability import require_historical_evidence

logger = logging.getLogger(__name__)


# ============================================================================
# 异常定义
# ============================================================================

class DataAccessError(Exception):
    """数据访问异常"""
    pass

class ValidationError(DataAccessError):
    """数据验证异常（保持向后兼容性）"""
    pass

class CacheError(DataAccessError):
    """缓存相关异常（保持向后兼容性）"""
    pass


# ============================================================================
# 核心数据访问类
# ============================================================================

class AlphaDataTool:
    """AlphaHome 统一数据访问工具
    
    基于 80/20 原则的简洁设计：
    
    核心方法（覆盖 80% 需求）：
    1. get_stock_data() - 股票行情数据
    2. get_index_weights() - 指数权重数据  
    3. get_stock_info() - 股票基本信息
    4. get_trade_dates() - 交易日历
    5. get_industry_data() - 行业分类数据
    
    扩展方法（处理 20% 特殊需求）：
    - custom_query() - 自定义SQL查询
    - get_raw_db_manager() - 直接数据库访问
    
    设计特点：
    - 单一职责：所有查询逻辑内聚在一个类中
    - 统一接口：只提供同步方法，简化API
    - 直接查询：移除中间抽象层，直接操作数据库
    - 智能容错：自动处理表名变化和数据类型转换
    """
    
    def __init__(self, db_manager, cache_manager=None):
        """初始化数据访问工具
        
        Args:
            db_manager: DBManager 实例
            cache_manager: 可选的缓存管理器（暂未使用，保持兼容性）
        """
        self.db_manager = db_manager
        self.cache_manager = cache_manager  # 保持兼容性，暂不使用
        self.logger = logger.getChild(self.__class__.__name__)
        
        # 表名缓存，避免重复检测
        self._table_cache = {}
    
    # ========================================================================
    # 核心方法 1: 股票行情数据
    # ========================================================================
    
    def get_stock_data(
        self,
        symbols: Union[str, List[str]],
        start_date: Union[str, date],
        end_date: Union[str, date],
        fields: Optional[List[str]] = None,
        adjust: bool = False
    ) -> pd.DataFrame:
        """获取股票行情数据
        
        Args:
            symbols: 股票代码或代码列表，如 '000001.SZ' 或 ['000001.SZ', '000002.SZ']
            start_date: 开始日期，如 '2024-01-01'
            end_date: 结束日期，如 '2024-12-31'
            fields: 返回字段；股票代码和交易日期始终保留
            adjust: 此入口仅支持 False（未复权）；True 会明确报错
            
        Returns:
            包含股票行情数据的 DataFrame
            
        Example:
            >>> data_tool = AlphaDataTool(db_manager)
            >>> df = data_tool.get_stock_data(['000001.SZ'], '2024-01-01', '2024-01-31')
        """
        if adjust is not False:
            raise ValidationError("get_stock_data only supports adjust=False (unadjusted); use an explicit adjustment-factor query for adjusted prices")
        available = ('ts_code', 'trade_date', 'open', 'high', 'low', 'close',
                     'pre_close', 'change', 'pct_chg', 'vol', 'amount')
        if fields is not None and (not isinstance(fields, (list, tuple))
                                   or any(not isinstance(field, str) for field in fields)
                                   or set(fields) - set(available)):
            raise ValidationError("Unsupported stock fields")
        selected = list(dict.fromkeys(['ts_code', 'trade_date', *(fields if fields is not None else available)]))
        table_name = self._get_stock_table()

        def empty_result():
            frame = pd.DataFrame(columns=selected)
            frame.attrs.update(price_adjustment='unadjusted', source_table=table_name)
            return frame
        # 标准化输入
        if isinstance(symbols, str):
            symbols = [symbols]
        if not symbols:
            return empty_result()
        
        # 构建参数化查询
        placeholders = ','.join(['%s'] * len(symbols))
        query = f"""
        SELECT
            ts_code,
            trade_date,
            open, high, low, close,
            pre_close, change, pct_chg,
            volume as vol, amount
        FROM {table_name}
        WHERE ts_code IN ({placeholders})
            AND trade_date >= %s
            AND trade_date <= %s
        ORDER BY ts_code, trade_date
        """
        
        # 执行查询
        params = tuple(symbols + [str(start_date), str(end_date)])
        try:
            result = self.db_manager.fetch_sync(query, params)
            df = pd.DataFrame(result)
            
            if df.empty:
                self.logger.warning(f"未查询到股票数据: {symbols}")
                return empty_result()
            
            # 数据类型转换
            df['trade_date'] = pd.to_datetime(df['trade_date'])
            numeric_cols = ['open', 'high', 'low', 'close', 'pre_close', 'change', 'pct_chg', 'vol', 'amount']
            for col in numeric_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors='coerce')

            validate_ohlc(df)
            
            if fields is not None:
                df = df.loc[:, selected]
            df.attrs.update(price_adjustment="unadjusted", source_table=table_name)
            self.logger.info(f"获取股票数据成功: {len(df)} 条记录")
            return df
            
        except Exception as e:
            self.logger.error(f"获取股票数据失败: {e}")
            raise DataAccessError(f"获取股票数据失败: {e}") from e
    
    # ========================================================================
    # 核心方法 2: 指数权重数据
    # ========================================================================
    
    def get_index_weights(
        self,
        index_code: str,
        start_date: Union[str, date],
        end_date: Union[str, date],
        symbols: Optional[List[str]] = None,  # 保持API兼容性
        monthly: bool = False
    ) -> pd.DataFrame:
        """获取指数权重数据
        
        Args:
            index_code: 指数代码，如 '000300.SH'
            start_date: 开始日期
            end_date: 结束日期
            symbols: 成分股代码列表（保持兼容性）
            monthly: 是否只获取月末数据
            
        Returns:
            包含指数权重数据的 DataFrame
        """
        if symbols is not None and not symbols:
            return pd.DataFrame(columns=["index_code", "con_code", "trade_date", "weight"])
        table_name = self._get_index_table()
        # Choose one snapshot for the whole index before filtering constituents.
        # A partial month ends at the latest snapshot inside the requested range.
        month_filter = "trade_date = month_last" if monthly else "TRUE"
        snapshot = (
            ", MAX(trade_date) OVER (PARTITION BY index_code, DATE_TRUNC('month', trade_date)) AS month_last"
            if monthly else ""
        )
        query = f"""
            WITH snapshots AS (
                SELECT index_code, con_code, trade_date, weight {snapshot}
                FROM {table_name}
                WHERE index_code = %s AND trade_date BETWEEN %s AND %s
            )
            SELECT index_code, con_code, trade_date, weight
            FROM snapshots WHERE {month_filter}
        """
        params = (index_code, str(start_date), str(end_date))
        if symbols is not None:
            query += " AND con_code = ANY(%s)"
            params += (list(symbols),)
        query += " ORDER BY trade_date, con_code"
        try:
            result = self.db_manager.fetch_sync(query, params)
            df = pd.DataFrame(result)
            
            if not df.empty:
                df['trade_date'] = pd.to_datetime(df['trade_date'])
                df['weight'] = pd.to_numeric(df['weight'], errors='coerce')
            
            self.logger.info(f"获取指数权重成功: {len(df)} 条记录")
            return df

        except Exception as e:
            self.logger.error(f"获取指数权重失败: {e}")
            raise DataAccessError(f"获取指数权重失败: {e}") from e

    # ========================================================================
    # 核心方法 3: 复权因子数据
    # ========================================================================

    def get_adj_factor_data(
        self,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> pd.DataFrame:
        """获取复权因子数据
        
        Args:
            symbols: 股票代码或代码列表，为空则获取所有股票
            start_date: 开始日期，格式 YYYY-MM-DD
            end_date: 结束日期，格式 YYYY-MM-DD
            
        Returns:
            包含复权因子数据的 DataFrame
        """
        query = """
        SELECT ts_code, trade_date, adj_factor
        FROM tushare.stock_adjfactor
        """
        
        conditions = []
        params = []
        
        if symbols:
            if isinstance(symbols, str):
                symbols = [symbols]
            placeholders = ','.join(['%s'] * len(symbols))
            conditions.append(f"ts_code IN ({placeholders})")
            params.extend(symbols)
        
        if start_date:
            conditions.append("trade_date >= %s")
            params.append(start_date)
            
        if end_date:
            conditions.append("trade_date <= %s")
            params.append(end_date)
        
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        
        query += " ORDER BY ts_code, trade_date"
        
        try:
            result = self.db_manager.fetch_sync(query, params)
            df = pd.DataFrame(result)
            
            if not df.empty:
                df['trade_date'] = pd.to_datetime(df['trade_date'])
                df['adj_factor'] = pd.to_numeric(df['adj_factor'], errors='coerce')
            
            self.logger.info(f"获取复权因子成功: {len(df)} 条记录")
            return df
            
        except Exception as e:
            self.logger.error(f"获取复权因子失败: {e}")
            raise DataAccessError(f"获取复权因子失败: {e}") from e

    # ========================================================================
    # 核心方法 4: 股票基本信息
    # ========================================================================

    def get_stock_info(
        self,
        symbols: Optional[Union[str, List[str]]] = None,
        fields: Optional[List[str]] = None,  # 保持兼容性
        active_only: bool = False  # 新增参数：是否只获取上市股票
    ) -> pd.DataFrame:
        """获取股票基本信息

        Args:
            symbols: 股票代码或代码列表，为空则获取所有股票
            fields: 字段列表（保持兼容性，实际忽略）
            active_only: 是否只获取上市股票（list_status='L'），默认False获取所有股票

        Returns:
            包含股票基本信息的 DataFrame
        """
        query = """
        SELECT ts_code, symbol, name, area, industry, market, list_date, list_status
        FROM tushare.stock_basic
        """
        
        # 根据 active_only 参数决定是否筛选上市状态
        if active_only:
            query += " WHERE list_status = 'L'"
            has_where = True
        else:
            has_where = False
        params = None

        if symbols:
            if isinstance(symbols, str):
                symbols = [symbols]
            placeholders = ','.join(['%s'] * len(symbols))
            if has_where:
                query += f" AND ts_code IN ({placeholders})"
            else:
                query += f" WHERE ts_code IN ({placeholders})"
            params = tuple(symbols)

        query += " ORDER BY ts_code"

        try:
            result = self.db_manager.fetch_sync(query, params)
            df = pd.DataFrame(result)

            if not df.empty and 'list_date' in df.columns:
                df['list_date'] = pd.to_datetime(df['list_date'], errors='coerce')

            self.logger.info(f"获取股票基本信息成功: {len(df)} 条记录")
            return df

        except Exception as e:
            self.logger.error(f"获取股票基本信息失败: {e}")
            raise DataAccessError(f"获取股票基本信息失败: {e}") from e

    # ========================================================================
    # 核心方法 4: 交易日历
    # ========================================================================

    def get_trade_dates(
        self,
        start_date: Union[str, date],
        end_date: Union[str, date],
        market: str = 'SSE'
    ) -> pd.DataFrame:
        """获取交易日历

        Args:
            start_date: 开始日期
            end_date: 结束日期
            market: 市场代码，默认 'SSE'

        Returns:
            包含交易日历的 DataFrame
        """
        query = """
        SELECT cal_date, is_open, pretrade_date
        FROM rawdata.others_calendar
        WHERE exchange = %s
            AND cal_date >= %s
            AND cal_date <= %s
        ORDER BY cal_date
        """

        try:
            params = (market, str(start_date), str(end_date))
            result = self.db_manager.fetch_sync(query, params)
            df = pd.DataFrame(result)

            if not df.empty:
                df['cal_date'] = pd.to_datetime(df['cal_date'])
                if 'pretrade_date' in df.columns:
                    df['pretrade_date'] = pd.to_datetime(df['pretrade_date'], errors='coerce')
                df['is_open'] = df['is_open'].astype(int)

            self.logger.info(f"获取交易日历成功: {len(df)} 条记录")
            return df

        except Exception as e:
            self.logger.error(f"获取交易日历失败: {e}")
            raise DataAccessError(f"获取交易日历失败: {e}") from e

    # ========================================================================
    # 核心方法 5: 行业分类数据
    # ========================================================================

    def get_industry_data(
        self,
        symbols: Optional[Union[str, List[str]]] = None,
        industry_type: str = 'stock_basic',
        active_only: bool = False  # 新增参数：是否只获取上市股票
    ) -> pd.DataFrame:
        """获取行业分类数据

        Args:
            symbols: 股票代码或代码列表，为空则获取所有股票
            industry_type: 仅支持 stock_basic 当前行业标签；不支持申万或历史行业口径
            active_only: 是否只获取上市股票（list_status='L'），默认False获取所有股票

        Returns:
            包含行业分类数据的 DataFrame
        """
        if industry_type != 'stock_basic':
            raise ValidationError("get_industry_data only supports industry_type='stock_basic' (current labels, not PIT or SW2021)")
        query = """
        SELECT ts_code, industry as industry_name, industry as industry_code
        FROM tushare.stock_basic
        """
        
        # 根据 active_only 参数决定是否筛选上市状态
        if active_only:
            query += " WHERE list_status = 'L'"
            has_where = True
        else:
            has_where = False
        params = None

        if symbols:
            if isinstance(symbols, str):
                symbols = [symbols]
            placeholders = ','.join(['%s'] * len(symbols))
            if has_where:
                query += f" AND ts_code IN ({placeholders})"
            else:
                query += f" WHERE ts_code IN ({placeholders})"
            params = tuple(symbols)

        query += " ORDER BY ts_code"

        try:
            result = self.db_manager.fetch_sync(query, params)
            df = pd.DataFrame(result)

            df.attrs.update(industry_standard="stock_basic", temporal_scope="current_snapshot",
                            source_table="tushare.stock_basic", industry_code_is_label=True)
            self.logger.info(f"获取行业分类数据成功: {len(df)} 条记录")
            return df

        except Exception as e:
            self.logger.error(f"获取行业分类数据失败: {e}")
            raise DataAccessError(f"获取行业分类数据失败: {e}") from e

    # ========================================================================
    # 扩展方法: 处理 20% 的特殊需求
    # ========================================================================

    def get_feature_data(self, feature: str, as_of_date: Union[str, date],
                         symbols: Optional[List[str]] = None) -> pd.DataFrame:
        """Read a qualified daily/event feature with an explicit as-of bound.

        Arbitrary SQL remains descriptive and is never automatically PIT
        certified. Sources lacking vintage evidence fail this historical API.
        Announcement-day values are not exposed before that day has ended.
        """
        require_historical_evidence(feature)
        dates={'ah_premium_daily':'trade_date', 'fund_holdings_quarterly':'ann_date',
               'stock_shareholder_concentration':'ann_date', 'stock_industry_monthly_snapshot':'obs_date'}
        if feature not in dates:
            raise ValidationError('Unsupported historical feature')
        cutoff=pd.Timestamp(as_of_date).date()
        column=dates[feature]
        operator='<' if column=='ann_date' else '<='
        projection = "*"
        if feature == "fund_holdings_quarterly":
            # LEAD sees only rows that survive the announcement cutoff. Never
            # expose the end of an interval learned from a future disclosure.
            projection = """
                ts_code, end_date, ann_date, query_start_date,
                COALESCE(LEAD(ann_date) OVER (PARTITION BY ts_code ORDER BY ann_date) - 1,
                         DATE '2099-12-31') AS query_end_date,
                fund_count, fund_count_chg, total_holding_value, holding_value_chg,
                total_holding_shares, avg_fund_ratio, max_fund_ratio, fund_count_pctl,
                fund_count_pctl_sample_count, crowd_signal, _source_table
            """
        query=f'SELECT {projection} FROM features.mv_{feature} WHERE {column} {operator} %s'
        params=[cutoff]
        if symbols:
            query+=' AND ts_code=ANY(%s)';params.append(list(symbols))
        query+=f' ORDER BY ts_code,{column}'
        frame=pd.DataFrame(self.db_manager.fetch_sync(query,tuple(params)))
        frame.attrs.update(temporal_scope='retained_public_date_reconstruction',
                           system_first_receipt_verified=False, source_vintages_verified=False,
                           as_of_date=str(cutoff))
        return frame

    def custom_query(
        self,
        query: str,
        params: Optional[Union[tuple, list]] = None,
        as_dict: bool = False
    ) -> Union[pd.DataFrame, List[Dict]]:
        """自定义SQL查询

        Args:
            query: SQL查询语句
            params: 查询参数
            as_dict: 是否返回字典列表，默认返回DataFrame

        Returns:
            查询结果
        """
        try:
            result = self.db_manager.fetch_sync(query, params)

            if as_dict:
                return result if isinstance(result, list) else [dict(row) for row in result]
            else:
                return pd.DataFrame(result)

        except Exception as e:
            self.logger.error(f"自定义查询失败: {e}")
            raise DataAccessError(f"自定义查询失败: {e}") from e

    def get_raw_db_manager(self):
        """获取原始数据库管理器

        用于需要直接访问数据库的高级用例

        Returns:
            DBManager 实例
        """
        return self.db_manager

    # ========================================================================
    # 私有辅助方法
    # ========================================================================

    def _get_stock_table(self) -> str:
        """获取股票数据表名（智能检测）"""
        if 'stock_daily' in self._table_cache:
            return self._table_cache['stock_daily']

        # 按优先级尝试表名
        candidates = [
            'tushare.stock_daily',
        ]

        for table in candidates:
            try:
                # 简单测试查询
                test_query = f"SELECT 1 FROM {table} LIMIT 1"
                self.db_manager.fetch_sync(test_query)
                self._table_cache['stock_daily'] = table
                self.logger.debug(f"使用股票表: {table}")
                return table
            except:
                continue

        # 默认表名
        default_table = 'tushare.stock_daily'
        self._table_cache['stock_daily'] = default_table
        self.logger.warning(f"未找到股票表，使用默认: {default_table}")
        return default_table

    def _get_index_table(self) -> str:
        """获取指数权重表名（智能检测）"""
        if 'index_weight' in self._table_cache:
            return self._table_cache['index_weight']

        candidates = [
            'tushare.index_weight',
            'index_weight',
        ]

        for table in candidates:
            try:
                test_query = f"SELECT 1 FROM {table} LIMIT 1"
                self.db_manager.fetch_sync(test_query)
                self._table_cache['index_weight'] = table
                self.logger.debug(f"使用指数表: {table}")
                return table
            except:
                continue

        default_table = 'tushare.index_weight'
        self._table_cache['index_weight'] = default_table
        self.logger.warning(f"未找到指数表，使用默认: {default_table}")
        return default_table

    # ========================================================================
    # 向后兼容性和工具方法
    # ========================================================================

    @property
    def is_connected(self) -> bool:
        """检查数据库连接状态"""
        try:
            return self.db_manager.test_connection()
        except:
            return False

    def __repr__(self) -> str:
        """字符串表示"""
        status = "connected" if self.is_connected else "disconnected"
        return f"AlphaDataTool({status})"


# ============================================================================
# 使用示例
# ============================================================================

def example_usage():
    """使用示例"""
    # 创建工具（假设已有 db_manager）
    # data_tool = AlphaDataTool(db_manager)

    # 获取股票数据
    # stock_data = data_tool.get_stock_data(['000001.SZ'], '2024-01-01', '2024-01-31')

    # 获取指数权重
    # weights = data_tool.get_index_weights('000300.SH', '2024-01-01', '2024-01-31')

    # 获取股票信息
    # info = data_tool.get_stock_info(['000001.SZ'])

    # 获取交易日历
    # dates = data_tool.get_trade_dates('2024-01-01', '2024-01-31')

    # 获取行业数据
    # industry = data_tool.get_industry_data(['000001.SZ'])

    # 自定义查询
    # custom = data_tool.custom_query("SELECT COUNT(*) as total FROM tushare.stock_basic")

    pass


if __name__ == "__main__":
    example_usage()
