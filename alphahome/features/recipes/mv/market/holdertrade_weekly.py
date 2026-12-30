"""Disclosure weeks. The Friday label is not an availability timestamp."""

from alphahome.features.storage.base_view import BaseFeatureView
from alphahome.features.registry import feature_register


@feature_register
class HolderTradeWeeklyMV(BaseFeatureView):
    """Amounts are priced disclosure subtotals, in CNY 100 million."""

    name = "holdertrade_weekly"
    description = "股东增减持周频聚合（截至公告日已结束区间、可计价金额及覆盖率）"
    source_tables = ["tushare.stock_holdertrade"]
    refresh_strategy = "full"

    def get_create_sql(self) -> str:
        def count(where, field="*"):
            return f"count({field}) FILTER (WHERE eligible AND {where})"

        def amount(where):
            # No event = 0. Events but no usable prices = unknown.
            return (f"CASE WHEN {count(where)} = 0 THEN 0::numeric ELSE "
                    f"sum(yuan) FILTER (WHERE eligible AND {where}) * 0.00000001 END")

        measures = [
            f"{count('true')} AS record_count",
            f"{count('true', 'DISTINCT ts_code')} AS stock_count",
        ]
        sides = {"increase": "in_de='IN'", "decrease": "in_de='DE'"}
        for label, condition in sides.items():
            measures.extend([
                f"{count(condition)} AS {label}_count",
                f"{amount(condition)} AS {label}_amount",
                f"{count(condition, 'DISTINCT ts_code')} AS {label}_stock_count",
            ])
        for kind, prefix in (("G", "exec"), ("C", "corp"), ("P", "person"), (None, "large")):
            group = f"holder_type='{kind}'" if kind else "yuan > 1e8"
            for op in (count, amount):
                for label, condition in sides.items():
                    measures.append(f"{op(group + ' AND ' + condition)} AS {prefix}_{label}_{op.__name__}")
        measures.append(f"{count('true', 'DISTINCT ann_date')} AS trading_days")
        projection = ",\n            ".join(measures)
        return f"""
        CREATE MATERIALIZED VIEW features.mv_holdertrade_weekly AS
        WITH events AS (
            SELECT *, date_trunc('week',ann_date::timestamp)::date AS monday,
                CASE
                    WHEN change_vol IS NULL OR change_vol <= 0 OR close_date IS NULL
                      OR begin_date > close_date THEN 'invalid'
                    WHEN close_date > ann_date THEN 'forward'
                    ELSE 'eligible' END AS bucket,
                CASE WHEN avg_price > 0 THEN change_vol * avg_price END AS yuan
            FROM tushare.stock_holdertrade
        ), labelled AS (
            SELECT *, bucket='eligible' AS eligible FROM events
        )
        SELECT monday + 4 AS week_end,
            {projection},
            'tushare.stock_holdertrade' AS _source_table,
            NOW() AS _processed_at, CURRENT_DATE AS _data_version,
            count(*) AS disclosed_count,
            count(*) FILTER (WHERE bucket='forward') AS excluded_forward_count,
            count(*) FILTER (WHERE bucket='invalid') AS invalid_count,
            count(yuan) FILTER (WHERE eligible) AS priced_count,
            count(*) FILTER (WHERE eligible AND yuan IS NULL) AS unpriced_count,
            count(yuan) FILTER (WHERE eligible AND in_de='IN') AS priced_increase_count,
            count(yuan) FILTER (WHERE eligible AND in_de='DE') AS priced_decrease_count,
            sum(CASE WHEN in_de='IN' THEN yuan ELSE -yuan END)
                FILTER (WHERE eligible) * 0.00000001 AS net_priced_amount,
            max(ann_date) AS last_announcement,
            monday + 7 AS available_from
        FROM labelled
        GROUP BY monday
        ORDER BY week_end
        WITH DATA
        """

    def get_post_create_sqls(self) -> list[str]:
        return [
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_holdertrade_weekly_week_end ON features.mv_holdertrade_weekly (week_end)",
        ]
