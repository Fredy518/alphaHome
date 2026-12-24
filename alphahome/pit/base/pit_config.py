#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
PIT数据表统一配置
================

为所有PIT数据表管理器提供统一的配置管理

Author: AI Assistant
Date: 2025-08-11
"""

from typing import Dict, List, Any
from datetime import datetime, timedelta

from alphahome.common.schema_names import PIT_SCHEMA as DEFAULT_PIT_SCHEMA
from alphahome.common.schema_names import TUSHARE_SCHEMA as DEFAULT_TUSHARE_SCHEMA

class PITConfig:
    """PIT数据表统一配置"""
    
    # ===========================================
    # 数据表配置
    # ===========================================
    
    # PIT数据表列表
    PIT_TABLES = {
        'pit_income_quarterly': {
            'description': 'PIT利润表数据',
            'tushare_table': 'fina_income',
            'key_fields': ['ts_code', 'end_date', 'ann_date'],
            'data_fields': ['revenue', 'oper_cost', 'n_income_attr_p', 'operate_profit'],
            # 扩展字段（动态建表用）
            'extended_fields': {
                'n_income': 'numeric(20,4)',
                'total_profit': 'numeric(20,4)',
                'net_profit_mid': 'numeric(20,4)',
                # 正式财报原始累计值：在单季化前保留，供年度超预期计算。
                'n_income_attr_p_ytd': 'numeric(20,4)',
                'basic_eps_ytd': 'numeric(20,6)',
                'diluted_eps_ytd': 'numeric(20,6)',
                'report_source_update_time': 'timestamp without time zone',
                'report_source_row_count': 'integer',
                'report_source_value_conflict': 'boolean',
                'report_source_selection_basis': 'varchar(64)',
                'forecast_horizon_days': 'integer',
                'forecast_horizon_bucket': 'varchar(32)',
                'forecast_proxy_fields': 'varchar(32)',
                'forecast_horizon_status': 'varchar(32)',
                'is_future_target': 'boolean',
                'is_usable_forecast': 'boolean',
                'conversion_status': 'varchar(20)',
                'year': 'integer',
                'quarter': 'integer'
            },
            'has_historical_data': True,
            'supports_incremental': True,
            # express 归母净利回填历史回看窗口（单位：月）
            'INCOME_EXPRESS_FILL_LOOKBACK_MONTHS': 9
        },
        'pit_balance_quarterly': {
            'description': 'PIT资产负债表数据',
            # express 缺失字段历史回看窗口（单位：月），用于PIT填充
            'BALANCE_EXPRESS_FILL_LOOKBACK_MONTHS': 9,
            'tushare_table': 'fina_balancesheet',
            'key_fields': ['ts_code', 'end_date', 'ann_date'],
            'data_fields': ['tot_assets', 'tot_liab', 'tot_equity'],
            'has_historical_data': True,
            'supports_incremental': True,
            # 行业字段适用性：按申万一级行业屏蔽不适用字段
            'INDUSTRY_FIELD_ALLOWLIST': {
                '银行': {
                    'exclude_fields': ['total_cur_assets', 'total_cur_liab', 'inventories']
                }
            },
            # 扩展字段（动态建表用），类型需为标准SQL类型
            'extended_fields': {
                'total_cur_assets': 'numeric(20,4)',
                'total_cur_liab': 'numeric(20,4)',
                'inventories': 'numeric(20,4)'
            }
        },
        'pit_cashflow_quarterly': {
            'description': 'PIT现金流量表数据',
            'tushare_table': 'fina_cashflow',
            'key_fields': ['ts_code', 'end_date', 'ann_date'],
            'data_fields': [
                'net_profit',
                'c_fr_sale_sg',
                'n_cashflow_act',
                'c_pay_acq_const_fiolta',
                'c_paid_invest',
                'n_cashflow_inv_act',
                'c_recp_borrow',
                'n_cash_flows_fnc_act',
                'n_incr_cash_cash_equ',
                'free_cashflow',
                'im_net_cashflow_oper_act',
            ],
            'extended_fields': {
                'year': 'integer',
                'quarter': 'integer',
            },
            'has_historical_data': True,
            'supports_incremental': True,
        },
        'pit_industry_classification': {
            'description': 'PIT行业分类数据',
            'tushare_tables': ['index_swmember', 'index_cimember'],
            'key_fields': ['ts_code', 'obs_date', 'data_source'],
            'data_fields': ['industry_level1', 'industry_level2', 'industry_level3'],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True  # 月度快照模式
        },
        'pit_financial_indicators': {
            'description': 'PIT财务指标（标准版本）',
            'source_tables': ['pit_income_quarterly', 'pit_balance_quarterly'],
            'key_fields': ['ts_code', 'end_date', 'ann_date'],
            'data_fields': [
                'gpa_ttm',           # 毛利率TTM（%）
                'roe_excl_ttm',      # 净资产收益率(扣除少数股东权益)TTM
                'roa_excl_ttm',      # 总资产报酬率(扣除少数股东权益)TTM
                'revenue_yoy_growth',          # 营收同比增长率(%)
                'n_income_yoy_growth',         # 归属母公司股东的净利润同比增长率(%)
                'operate_profit_yoy_growth'    # 经营利润同比增长率(%)
            ],
            'has_historical_data': True,
            'supports_incremental': True,
            'depends_on': ['pit_income_quarterly', 'pit_balance_quarterly']
        },
        'pit_stock_fttm_monthly': {
            'description': '个股机构FTTM月末PIT快照',
            'source_tables': ['rawdata.stock_report_rc', 'rawdata.stock_dailybasic'],
            'key_fields': ['ts_code', 'org_name', 'obs_date'],
            'data_fields': ['fttm_np'],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
        },
        'pit_industry_fttm_monthly': {
            'description': '申万一级、二级行业FTTM月末PIT快照',
            'source_tables': [
                'pit.pit_stock_fttm_monthly',
                'pit.pit_industry_classification',
                'rawdata.stock_dailybasic',
                'rawdata.stock_basic',
            ],
            'key_fields': [
                'obs_date',
                'classification_source',
                'industry_level',
                'industry_code',
                'weight_basis',
            ],
            'data_fields': ['industry_fttm_np'],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
            'depends_on': ['pit_stock_fttm_monthly', 'pit_industry_classification'],
        },
        'pit_industry_fapi_monthly': {
            'description': '申万一级、二级行业相对中证800的FAPI月末PIT快照',
            'source_tables': [
                'pit.pit_stock_fttm_monthly',
                'pit.pit_industry_classification',
                'rawdata.stock_dailybasic',
                'rawdata.index_weight',
            ],
            'key_fields': [
                'obs_date',
                'classification_source',
                'industry_level',
                'industry_code',
                'benchmark_code',
                'method_version',
            ],
            'data_fields': [
                'fapi_spread_equal',
                'fapi_spread_weighted',
                'fapi_ratio_equal',
                'fapi_ratio_weighted',
                'expected_roe_equal',
                'expected_roe_weighted',
            ],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
            'depends_on': ['pit_stock_fttm_monthly', 'pit_industry_classification'],
        },
        'pit_index_fttm_monthly': {
            'description': '重要指数与全A的FTTM月末PIT快照',
            'source_tables': [
                'pit.pit_stock_fttm_monthly',
                'rawdata.index_weight',
                'rawdata.stock_dailybasic',
                'rawdata.stock_basic',
            ],
            'key_fields': [
                'obs_date',
                'universe_type',
                'universe_code',
                'weight_basis',
            ],
            'data_fields': ['index_fttm_np'],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
            'depends_on': ['pit_stock_fttm_monthly'],
        },
        'pit_etf_index_members_monthly': {
            'description': 'ETF跟踪指数成分月末PIT快照，官方权重优先、ETF持仓降级',
            'source_tables': [
                'rawdata.index_weight',
                'rawdata.fund_etf_basic',
                'rawdata.fund_etf_index',
                'rawdata.fund_portfolio',
            ],
            'key_fields': [
                'obs_date',
                'index_code',
                'ts_code',
                'method_version',
            ],
            'data_fields': [
                'weight',
                'weight_basis',
                'source_coverage_rate',
                'source_quality',
            ],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
        },
        'pit_etf_index_fapi_monthly': {
            'description': 'ETF跟踪指数相对中证800的FAPI与预期ROE月末PIT快照',
            'source_tables': [
                'pit.pit_etf_index_members_monthly',
                'pit.pit_stock_fttm_monthly',
                'rawdata.stock_dailybasic',
                'rawdata.index_weight',
            ],
            'key_fields': [
                'obs_date',
                'index_code',
                'benchmark_code',
                'method_version',
            ],
            'data_fields': [
                'fapi_spread_equal',
                'fapi_spread_weighted',
                'expected_roe_equal',
                'expected_roe_weighted',
            ],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
            'depends_on': [
                'pit_etf_index_members_monthly',
                'pit_stock_fttm_monthly',
            ],
        },
        'pit_earnings_revision_monthly': {
            'description': '指数与申万一级同机构盈利修正和广度',
            'source_tables': ['rawdata.stock_report_rc', 'rawdata.index_weight', 'rawdata.index_swmember'],
            'key_fields': ['obs_date', 'universe_type', 'universe_code'],
            'data_fields': ['revision_rate', 'revision_breadth', 'is_revision_eligible', 'revision_version'],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
        },
        'pit_stock_consensus_fy_monthly': {
            'description': '个股固定财年分析师一致预期月末PIT快照',
            'source_tables': ['rawdata.stock_report_rc'],
            'key_fields': ['obs_date', 'ts_code', 'target_year'],
            'data_fields': ['np_consensus_median', 'eps_consensus_median'],
            'has_historical_data': True,
            'supports_incremental': True,
            'snapshot_mode': True,
            'standard_data_source': False,
        },
        'pit_earnings_surprise_annual': {
            'description': '年度业绩实际值相对公告前固定财年一致预期',
            'source_tables': [
                'pit.pit_income_quarterly',
                'pit.pit_stock_consensus_fy_monthly',
            ],
            'key_fields': ['ts_code', 'end_date', 'ann_date'],
            'data_fields': ['np_surprise_abs_10k', 'np_surprise_rate'],
            'has_historical_data': True,
            'supports_incremental': True,
            'standard_data_source': False,
            'depends_on': [
                'pit_income_quarterly',
                'pit_stock_consensus_fy_monthly',
            ],
        }
    }
    
    # ===========================================
    # 执行配置
    # ===========================================
    
    # 默认批次大小
    DEFAULT_BATCH_SIZES = {
        'pit_income_quarterly': 1000,
        'pit_balance_quarterly': 1000,
        'pit_cashflow_quarterly': 1000,
        'pit_industry_classification': 1000,
        'pit_financial_indicators': 500,
        'pit_stock_fttm_monthly': 5000,
        'pit_industry_fttm_monthly': 1000,
        'pit_industry_fapi_monthly': 1000,
        'pit_index_fttm_monthly': 1000,
        'pit_etf_index_members_monthly': 5000,
        'pit_etf_index_fapi_monthly': 1000,
        'pit_stock_consensus_fy_monthly': 5000,
        'pit_earnings_revision_monthly': 1000,
        'pit_earnings_surprise_annual': 5000,
    }
    
    # 默认日期范围
    DEFAULT_DATE_RANGES = {
        'incremental_days': 7,      # 增量更新默认天数
        'backfill_start': '2010-01-01',  # 历史回填起始日期
        'max_backfill_days': 30     # 单次回填最大天数
    }
    
    # ===========================================
    # 数据质量配置
    # ===========================================
    
    # 数据质量等级
    DATA_QUALITY_LEVELS = ['high', 'normal', 'low', 'invalid']
    
    # 数据源类型
    DATA_SOURCES = {
        'tushare': 'tushare数据源',
        'manual': '手动数据源',
        'calculated': '计算数据源'
    }
    
    # ===========================================
    # 日志配置
    # ===========================================
    
    # 日志级别
    LOG_LEVELS = {
        'DEBUG': 10,
        'INFO': 20,
        'WARNING': 30,
        'ERROR': 40,
        'CRITICAL': 50
    }
    
    # 日志格式
    LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    
    # 日志文件路径模板
    LOG_FILE_TEMPLATE = 'logs/pit_{table_name}_{date}.log'
    
    # ===========================================
    # 数据库配置
    # ===========================================
    
    # 数据库schema
    PIT_SCHEMA = DEFAULT_PIT_SCHEMA
    TUSHARE_SCHEMA = DEFAULT_TUSHARE_SCHEMA
    
    # 连接池配置
    DB_POOL_CONFIG = {
        'min_connections': 1,
        'max_connections': 10,
        'connection_timeout': 30
    }
    
    # ===========================================
    # 性能配置
    # ===========================================
    
    # 并发配置
    CONCURRENCY_CONFIG = {
        'max_workers': 4,           # 最大并发数
        'chunk_size': 100,          # 数据块大小
        'timeout_seconds': 300      # 超时时间
    }
    
    # 内存配置
    MEMORY_CONFIG = {
        'max_memory_mb': 2048,      # 最大内存使用
        'gc_threshold': 1000        # 垃圾回收阈值
    }
    
    @classmethod
    def get_table_config(cls, table_name: str) -> Dict[str, Any]:
        """获取指定表的配置"""
        if table_name not in cls.PIT_TABLES:
            raise ValueError(f"未知的PIT表: {table_name}")
        return cls.PIT_TABLES[table_name]
    
    @classmethod
    def get_batch_size(cls, table_name: str) -> int:
        """获取指定表的批次大小"""
        return cls.DEFAULT_BATCH_SIZES.get(table_name, 1000)
    
    @classmethod
    def get_log_file_path(cls, table_name: str) -> str:
        """获取日志文件路径"""
        date_str = datetime.now().strftime('%Y%m%d')
        return cls.LOG_FILE_TEMPLATE.format(table_name=table_name, date=date_str)
    
    @classmethod
    def get_incremental_date_range(cls, days: int = None) -> tuple:
        """获取增量更新的日期范围"""
        if days is None:
            days = cls.DEFAULT_DATE_RANGES['incremental_days']
        
        from ..planning_time import business_date
        end_date = business_date()
        start_date = end_date - timedelta(days=days)
        
        return start_date.strftime('%Y-%m-%d'), end_date.strftime('%Y-%m-%d')
    
    @classmethod
    def get_backfill_date_range(cls, start_date: str = None, end_date: str = None) -> tuple:
        """获取历史回填的日期范围"""
        if start_date is None:
            start_date = cls.DEFAULT_DATE_RANGES['backfill_start']
        
        if end_date is None:
            from ..planning_time import business_date
            end_date = business_date().isoformat()
        
        return start_date, end_date
    
    @classmethod
    def validate_table_name(cls, table_name: str) -> bool:
        """验证表名是否有效"""
        return table_name in cls.PIT_TABLES
    
    @classmethod
    def get_table_dependencies(cls, table_name: str) -> List[str]:
        """获取表的依赖关系"""
        config = cls.get_table_config(table_name)
        return config.get('depends_on', [])
    
    @classmethod
    def get_execution_order(cls, table_names: List[str]) -> List[str]:
        """根据依赖关系确定执行顺序"""
        # 简单的拓扑排序
        ordered = []
        remaining = table_names.copy()
        
        while remaining:
            # 找到没有未满足依赖的表
            ready = []
            for table in remaining:
                deps = cls.get_table_dependencies(table)
                if all(dep in ordered or dep not in table_names for dep in deps):
                    ready.append(table)
            
            if not ready:
                # 如果没有可执行的表，说明存在循环依赖
                raise ValueError(f"检测到循环依赖: {remaining}")
            
            # 添加到执行顺序并从剩余列表中移除
            for table in ready:
                ordered.append(table)
                remaining.remove(table)
        
        return ordered
