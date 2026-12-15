"""
宏观流动性指标（月频）

社融/M1/M2 增速是大类资产配置的关键变量。
"""

from alphahome.features.storage.base_view import BaseFeatureView
from alphahome.features.registry import feature_register


@feature_register
class MacroLiquidityMonthlyMV(BaseFeatureView):
    """宏观流动性指标"""

    name = "macro_liquidity_monthly"
    description = "社融/M1/M2 增速、社融脉冲、货币结构"
    source_tables = ["rawdata.macro_sf_month", "rawdata.macro_cn_m"]
    refresh_strategy = "full"
    required_definition_marker = "calendar_comparisons"

    create_sql = """
        CREATE MATERIALIZED VIEW features.mv_macro_liquidity_monthly AS
        WITH sf AS (
            SELECT
                month,
                month_end_date,
                inc_month AS sf_month_inc,           -- 当月新增社融
                inc_cumval AS sf_cum_inc,            -- 累计新增社融
                stk_endval AS sf_stock               -- 社融存量
            FROM rawdata.macro_sf_month
        ),
        money AS (
            SELECT
                month,
                month_end_date,
                m0,
                m0_yoy,
                m1,
                m1_yoy,
                m2,
                m2_yoy
            FROM rawdata.macro_cn_m
        ),
        combined AS (
            SELECT
                COALESCE(sf.month, money.month) AS month,
                COALESCE(sf.month_end_date, money.month_end_date) AS month_end_date,
                sf.sf_month_inc,
                sf.sf_cum_inc,
                sf.sf_stock,
                money.m0,
                money.m0_yoy,
                money.m1,
                money.m1_yoy,
                money.m2,
                money.m2_yoy
            FROM sf
            FULL OUTER JOIN money ON sf.month = money.month
        ),
        dated AS (
            SELECT *, TO_DATE(month, 'YYYYMM') AS month_start FROM combined
        ),
        calendar_comparisons AS (
            SELECT c.*,
                   c.m1_yoy - c.m2_yoy AS m1_m2_spread,
                   CASE WHEN y.sf_stock > 0 THEN
                       (c.sf_stock - y.sf_stock) * 100.0 / y.sf_stock
                   END AS sf_stock_yoy,
                   CASE WHEN COUNT(c.sf_month_inc) OVER prior_year = 12 THEN
                       c.sf_month_inc / NULLIF(AVG(c.sf_month_inc) OVER prior_year, 0)
                   END AS sf_pulse,
                   c.m1_yoy - p.m1_yoy AS m1_yoy_chg,
                   c.m2_yoy - p.m2_yoy AS m2_yoy_chg
            FROM dated c
            LEFT JOIN dated p ON p.month_start = c.month_start - INTERVAL '1 month'
            LEFT JOIN dated y ON y.month_start = c.month_start - INTERVAL '1 year'
            WINDOW prior_year AS (ORDER BY c.month_start
                RANGE BETWEEN INTERVAL '12 months' PRECEDING AND INTERVAL '1 month' PRECEDING)
        )
        SELECT
            month,
            month_end_date,
            sf_month_inc,
            sf_stock,
            sf_stock_yoy,
            sf_pulse,
            m0,
            m0_yoy,
            m1,
            m1_yoy,
            m1_yoy_chg,
            m2,
            m2_yoy,
            m2_yoy_chg,
            m1_m2_spread,
            -- 流动性信号（M1-M2 剪刀差上升 + 社融脉冲 > 1）
            CASE
                WHEN m1_m2_spread IS NULL OR sf_pulse IS NULL THEN NULL
                WHEN m1_m2_spread > 0 AND sf_pulse > 1 THEN 1
                WHEN m1_m2_spread < -2 AND sf_pulse < 0.8 THEN -1
                ELSE 0
            END AS liquidity_signal,
            -- 血缘字段
            'rawdata.macro_sf_month,rawdata.macro_cn_m' AS _source_table,
            NOW() AS _processed_at,
            CURRENT_DATE AS _data_version
        FROM calendar_comparisons
    """

    def get_create_sql(self) -> str:
        return self.create_sql

    def get_post_create_sqls(self) -> list[str]:
        return [
            "CREATE INDEX IF NOT EXISTS idx_mv_macro_liquidity_monthly_month "
            "ON features.mv_macro_liquidity_monthly (month_end_date)",
        ]
