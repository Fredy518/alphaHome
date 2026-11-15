"""Read-only repositories for P/G source data and eligible universes."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, List

import pandas as pd

from alphahome.common.schema_names import FACTOR_SCHEMA, PIT_SCHEMA
from alphahome.pit.disclosure import validate_public_inputs
from alphahome.pit.industry_evidence import select_latest_classification


_FINANCIAL_KEYWORDS = ("银行", "证券", "保险", "信托", "期货", "基金", "金融", "投资", "资产管理", "财务公司")


def _financial_gpa(frame):
    labels = frame["industry_level1"].fillna("").astype(str) + " " + frame["industry_level2"].fillna("").astype(str)
    return labels.apply(lambda value: any(key in value for key in _FINANCIAL_KEYWORDS))


class IndustryDataUnavailable(RuntimeError):
    """Historical industry evidence is missing or violates the as-of boundary."""


class PHistoryUnavailable(RuntimeError):
    """A known incomplete market P snapshot falls inside G's history window."""


class PFactorDataRepository:
    """Own all PIT and stock-universe reads used by P v2.0."""

    def __init__(self, context: Any, logger: logging.Logger):
        self.context = context
        self.logger = logger

    def trading_stock_codes(self, calc_date: str) -> List[str]:
        optimized_codes: List[str] = []
        try:
            optimized = self.context.query_dataframe(
                "SELECT * FROM get_trading_stocks_optimized(%s)", (calc_date,)
            )
            optimized_codes = (
                optimized["ts_code"].dropna().tolist()
                if optimized is not None and not optimized.empty
                else []
            )
        except Exception as exc:
            # The optimized helper is optional in older databases.  The
            # authoritative stock_basic query below still gives a complete,
            # reproducible fallback universe.
            self.logger.warning(
                "%s 优化股票池查询失败，使用stock_basic: %s", calc_date, exc
            )

        try:
            stock_basic = self.context.query_dataframe(
                """
                SELECT ts_code
                FROM tushare.stock_basic
                WHERE list_date <= %s
                  AND (delist_date IS NULL OR delist_date > %s)
                ORDER BY ts_code
                """,
                (calc_date, calc_date),
            )
            stock_basic_codes = (
                stock_basic["ts_code"].dropna().tolist()
                if stock_basic is not None and not stock_basic.empty
                else []
            )
        except Exception as exc:
            raise RuntimeError(f"{calc_date} stock_basic股票池查询失败") from exc

        result = sorted(set(optimized_codes) | set(stock_basic_codes))
        if not result:
            self.logger.warning("%s 未找到在交易股票数据", calc_date)
        return result

    def eligible_indicators(
        self, as_of_date: str, stock_codes: List[str]
    ) -> pd.DataFrame:
        try:
            result = self.context.query_dataframe(
                f"""
                WITH latest_indicators AS (
                    SELECT
                        pit.ts_code, pit.end_date, pit.ann_date, pit.data_source,
                        pit.gpa_ttm, pit.roe_excl_ttm, pit.roa_excl_ttm,
                        pit.net_margin_ttm, pit.operating_margin_ttm, pit.roi_ttm,
                        pit.asset_turnover_ttm, pit.equity_multiplier,
                        pit.debt_to_asset_ratio, pit.equity_ratio,
                        pit.revenue_yoy_growth, pit.n_income_yoy_growth,
                        pit.operate_profit_yoy_growth, pit.data_quality,
                        pit.calculation_status,
                        pit.source_available_date, pit.availability_basis, pit.pit_contract_version,
                        ROW_NUMBER() OVER (
                            PARTITION BY pit.ts_code
                            ORDER BY pit.ann_date DESC, pit.end_date DESC,
                                     CASE pit.data_source
                                         WHEN 'report' THEN 1
                                         WHEN 'express' THEN 2
                                         WHEN 'forecast' THEN 3
                                         ELSE 9
                                     END
                        ) AS rn
                    FROM {PIT_SCHEMA}.pit_financial_indicators pit
                    INNER JOIN tushare.stock_basic sb ON pit.ts_code = sb.ts_code
                    WHERE pit.ann_date <= %s
                      AND pit.ts_code = ANY(%s)
                      AND pit.calculation_status = 'success'
                      AND pit.data_quality IN (
                          'high', 'normal', 'outlier_high', 'outlier_low'
                      )
                      AND pit.end_date >= (%s::date - INTERVAL '10 months')
                      AND sb.list_date <= %s
                      AND (sb.delist_date IS NULL OR sb.delist_date > %s)
                )
                SELECT
                    ts_code, end_date, ann_date, data_source,
                    gpa_ttm, roe_excl_ttm, roa_excl_ttm,
                    net_margin_ttm, operating_margin_ttm, roi_ttm,
                    asset_turnover_ttm, equity_multiplier,
                    debt_to_asset_ratio, equity_ratio,
                    revenue_yoy_growth, n_income_yoy_growth,
                    operate_profit_yoy_growth, data_quality, calculation_status,
                    source_available_date, availability_basis, pit_contract_version
                FROM latest_indicators
                WHERE rn = 1
                ORDER BY ts_code
                """,
                (
                    as_of_date,
                    stock_codes,
                    as_of_date,
                    as_of_date,
                    as_of_date,
                ),
            )
            if result is not None:
                validate_public_inputs(result, as_of_date, available_column="source_available_date")
                if not result.empty and (
                    pd.to_datetime(result["source_available_date"]) > pd.to_datetime(result["ann_date"])
                ).any():
                    raise ValueError("Indicator observation precedes a consumed source event")
            return result if result is not None else pd.DataFrame()
        except Exception as exc:
            self.logger.error(
                "查询MVP预计算指标失败 (PIT时点: %s): %s", as_of_date, exc
            )
            raise RuntimeError(f"{as_of_date} P因子PIT指标查询失败") from exc

    def industry_classification(
        self, stock_codes: List[str], as_of_date: str
    ) -> pd.DataFrame:
        return self._read_industry(stock_codes, as_of_date, gpa_only=False)

    def industry_gpa_handling(self, stock_codes: List[str], as_of_date: str) -> pd.DataFrame:
        """Return the two inputs to P, without certifying any disputed industry labels."""
        result = self._read_industry(stock_codes, as_of_date, gpa_only=True)
        if result.empty:
            return result
        result = result[["ts_code", "obs_date", "source_method", "data_quality",
                         "requires_special_gpa_handling", "gpa_calculation_method"]].copy()
        result.rename(columns={"data_quality": "classification_quality"}, inplace=True)
        return result

    def _read_industry(self, stock_codes, as_of_date, *, gpa_only):
        if not stock_codes:
            return pd.DataFrame()
        try:
            result = self.context.query_dataframe(
                """SELECT r.*, c.data_quality
                FROM get_industry_classification_batch_pit_optimized(%s, %s, 'sw') r
                LEFT JOIN pit.pit_industry_classification c
                  ON c.ts_code=r.ts_code AND c.obs_date=r.obs_date
                 AND c.data_source=r.data_source""",
                (stock_codes, as_of_date),
            )
        except Exception as exc:
            self.logger.warning("优化PIT行业分类查询失败，使用成员表回退: %s", exc)
            result = pd.DataFrame()
        result = self._check_industry_evidence(
            result, stock_codes, as_of_date, "obs_date", "pit"
        )
        if not result.empty:
            result["source_table"] = f"{PIT_SCHEMA}.pit_industry_classification"
            result["source_method"] = "pit_latest"
        found = set(result["ts_code"]) if not result.empty else set()
        remaining = [code for code in stock_codes if code not in found]
        if not remaining:
            return self._require_industry_coverage(result, stock_codes, as_of_date)
        self.logger.warning("%s 有%d只股票缺少PIT行业，查询历史成员记录", as_of_date, len(remaining))
        try:
            fallback = self._fallback_industry(remaining, as_of_date, gpa_only=gpa_only)
        except IndustryDataUnavailable:
            raise
        except Exception as fallback_exc:
            raise RuntimeError(f"{as_of_date} P因子行业分类查询失败") from fallback_exc
        combined = pd.concat([result, fallback], ignore_index=True) if not result.empty else fallback
        return self._require_industry_coverage(combined, stock_codes, as_of_date)

    @staticmethod
    def _check_industry_evidence(
        frame: pd.DataFrame | None, stock_codes: List[str], as_of_date: str,
        date_column: str, source: str,
    ) -> pd.DataFrame:
        if frame is None or frame.empty:
            return pd.DataFrame()
        required = {"ts_code", "industry_level1", date_column}
        if not required.issubset(frame.columns):
            raise IndustryDataUnavailable(f"{as_of_date} industry_evidence_missing:{source}")
        dates = pd.to_datetime(frame[date_column], errors="coerce")
        if dates.isna().any() or (dates.dt.date > pd.Timestamp(as_of_date).date()).any():
            raise IndustryDataUnavailable(f"{as_of_date} industry_date_invalid:{source}:{date_column}")
        if not frame["ts_code"].isin(stock_codes).all():
            raise IndustryDataUnavailable(f"{as_of_date} industry_universe_invalid:{source}")
        if source == "pit" and "data_quality" not in frame:
            raise IndustryDataUnavailable(f"{as_of_date} industry_quality_missing:{source}")
        if "data_quality" in frame and not frame["data_quality"].isin(("normal", "high")).all():
            raise IndustryDataUnavailable(f"{as_of_date} industry_quality_invalid:{source}")
        if frame["industry_level1"].isna().any() or frame["industry_level1"].eq("").any():
            raise IndustryDataUnavailable(f"{as_of_date} industry_classification_unknown:{source}")
        return frame.copy()

    @staticmethod
    def _require_industry_coverage(
        frame: pd.DataFrame, stock_codes: List[str], as_of_date: str,
    ) -> pd.DataFrame:
        found = set(frame["ts_code"]) if not frame.empty else set()
        missing = sorted(set(stock_codes) - found)
        if missing:
            raise IndustryDataUnavailable(
                f"{as_of_date} industry_history_missing:{len(missing)}:{','.join(missing[:20])}"
            )
        if not frame.empty:
            if frame["ts_code"].duplicated().any():
                raise IndustryDataUnavailable(f"{as_of_date} industry_duplicate_rows")
            required = {"requires_special_gpa_handling", "gpa_calculation_method"}
            if not required.issubset(frame.columns) or frame[list(required)].isna().any().any():
                raise IndustryDataUnavailable(f"{as_of_date} industry_handling_unknown")
        return frame

    def _fallback_industry(
        self, stock_codes: List[str], as_of_date: str, *, gpa_only: bool = False
    ) -> pd.DataFrame:
        active = self.context.query_dataframe(
            """
            SELECT ts_code, l1_name AS industry_level1,
                   l2_name AS industry_level2, l3_name AS industry_level3,
                   l1_code AS industry_code1, l2_code AS industry_code2,
                    l3_code AS industry_code3, in_date, out_date
            FROM tushare.index_swmember
            WHERE ts_code = ANY(%s) AND l1_name IS NOT NULL
              AND in_date <= %s AND (out_date IS NULL OR out_date > %s)
            ORDER BY ts_code, in_date DESC
            """,
            (stock_codes, as_of_date, as_of_date),
        )
        collected: dict[str, dict] = {}
        consensus = {}
        active = self._check_industry_evidence(active, stock_codes, as_of_date, "in_date", "sw_active")
        if not active.empty:
            active = select_latest_classification(active, as_of_date)
            active = self._check_industry_evidence(active, stock_codes, as_of_date, "in_date", "sw_active")
            for _, row in active.iterrows():
                collected[row["ts_code"]] = {
                    **row.to_dict(), "source_method": "sw_active",
                    "source_table": "tushare.index_swmember",
                }

        remaining = [code for code in stock_codes if code not in collected]
        if remaining:
            past = self.context.query_dataframe(
                """
                SELECT
                       ts_code, l1_name AS industry_level1,
                       l2_name AS industry_level2, l3_name AS industry_level3,
                       l1_code AS industry_code1, l2_code AS industry_code2,
                       l3_code AS industry_code3, in_date, out_date
                FROM tushare.index_swmember
                WHERE ts_code = ANY(%s) AND l1_name IS NOT NULL AND in_date <= %s
                ORDER BY ts_code, in_date DESC
                """,
                (remaining, as_of_date),
            )
            past = self._check_industry_evidence(past, remaining, as_of_date, "in_date", "sw_past")
            if not past.empty:
                past = select_latest_classification(past, as_of_date, active_only=False)
                past = self._check_industry_evidence(past, remaining, as_of_date, "in_date", "sw_past")
                for _, row in past.iterrows():
                    collected[row["ts_code"]] = {
                        **row.to_dict(), "source_method": "sw_past",
                        "source_table": "tushare.index_swmember",
                    }

        # CI membership is a dated alternative only when no SW history exists.
        # Its real in_date remains the observation date; a later first SW row
        # must never be moved backward to fill the gap.
        remaining = [code for code in stock_codes if code not in collected]
        if remaining:
            ci_active = self.context.query_dataframe(
                """
                WITH active AS (
                    SELECT *, MAX(in_date) OVER (PARTITION BY ts_code) AS latest_start
                    FROM tushare.index_cimember
                    WHERE ts_code = ANY(%s) AND in_date <= %s
                      AND (out_date IS NULL OR out_date > %s)
                      AND (%s OR l1_name IS NOT NULL)
                )
                SELECT ts_code, l1_name AS industry_level1,
                       l2_name AS industry_level2, l3_name AS industry_level3,
                       l1_code AS industry_code1, l2_code AS industry_code2,
                       l3_code AS industry_code3, in_date, out_date
                FROM active WHERE in_date = latest_start
                """,
                (remaining, as_of_date, as_of_date, gpa_only),
            )
            ci_active = self._check_industry_evidence(
                ci_active, remaining, as_of_date, "in_date", "ci_active"
            )
            if not ci_active.empty:
                candidates = ci_active
                ci_active = select_latest_classification(candidates, as_of_date)
                if gpa_only:
                    for _, unresolved in ci_active.loc[ci_active.classification_ambiguous].iterrows():
                        code = unresolved.ts_code
                        rows = candidates.loc[(candidates.ts_code == code) & (candidates.in_date == unresolved.in_date)]
                        labels = rows[["industry_level1", "industry_level2"]]
                        if labels.fillna("").apply(lambda field: field.str.strip().eq("")).any().any():
                            continue
                        treatments = _financial_gpa(rows).unique()
                        if len(treatments) == 1:
                            consensus[code] = bool(treatments[0])
                            collected[code] = {**unresolved.to_dict(), "source_method": "ci_active_gpa_consensus",
                                               "source_table": "tushare.index_cimember"}
                    ci_active = ci_active.loc[~ci_active.ts_code.isin(consensus)]
                ci_active = self._check_industry_evidence(ci_active, remaining, as_of_date, "in_date", "ci_active")
                for _, row in ci_active.iterrows():
                    collected[row["ts_code"]] = {
                        **row.to_dict(), "source_method": "ci_active",
                        "source_table": "tushare.index_cimember",
                    }

        remaining = [code for code in stock_codes if code not in collected]
        if remaining:
            ci_past = self.context.query_dataframe(
                """
                SELECT
                       ts_code, l1_name AS industry_level1,
                       l2_name AS industry_level2, l3_name AS industry_level3,
                       l1_code AS industry_code1, l2_code AS industry_code2,
                       l3_code AS industry_code3, in_date, out_date
                FROM tushare.index_cimember
                WHERE ts_code = ANY(%s) AND l1_name IS NOT NULL AND in_date <= %s
                ORDER BY ts_code, in_date DESC
                """,
                (remaining, as_of_date),
            )
            ci_past = self._check_industry_evidence(
                ci_past, remaining, as_of_date, "in_date", "ci_past"
            )
            if not ci_past.empty:
                ci_past = select_latest_classification(ci_past, as_of_date, active_only=False)
                ci_past = self._check_industry_evidence(ci_past, remaining, as_of_date, "in_date", "ci_past")
                for _, row in ci_past.iterrows():
                    collected[row["ts_code"]] = {
                        **row.to_dict(), "source_method": "ci_past",
                        "source_table": "tushare.index_cimember",
                    }

        # Only genuinely missing Tushare history reaches this source. Conflicts
        # above still fail closed; an alternative must not hide ambiguity.
        remaining = [code for code in stock_codes if code not in collected]
        if remaining:
            dated_sw = self.context.query_dataframe(
                """
                SELECT ts_code, trade_date AS in_date,
                       industry_l1 AS industry_level1,
                       industry_l2 AS industry_level2,
                       industry_l3 AS industry_level3,
                       level1_code AS industry_code1,
                       level2_code AS industry_code2,
                       level3_code AS industry_code3
                FROM tinysoft.stock_industry_versioned
                WHERE ts_code = ANY(%s) AND trade_date <= %s
                  AND industry_source = 'SWHY'
                ORDER BY ts_code, trade_date DESC
                """, (remaining, as_of_date),
            )
            if not dated_sw.empty:
                dated_sw = self._check_industry_evidence(
                    dated_sw, remaining, as_of_date, "in_date", "tinysoft_sw"
                )
                dated_sw = select_latest_classification(dated_sw, as_of_date, active_only=False)
                dated_sw = self._check_industry_evidence(
                    dated_sw, remaining, as_of_date, "in_date", "tinysoft_sw"
                )
                for _, row in dated_sw.iterrows():
                    collected[row["ts_code"]] = {
                        **row.to_dict(), "source_method": "tinysoft_sw_dated",
                        "source_table": "tinysoft.stock_industry_versioned",
                    }

        if not collected:
            return self._require_industry_coverage(pd.DataFrame(), stock_codes, as_of_date)

        result = pd.DataFrame.from_records(list(collected.values()))
        result["requires_special_gpa_handling"] = _financial_gpa(result)
        for code, handling in consensus.items():
            result.loc[result.ts_code == code, "requires_special_gpa_handling"] = handling
        result["gpa_calculation_method"] = result["requires_special_gpa_handling"].map(
            {True: "null", False: "standard"}
        )
        result["data_source"] = result["source_table"].map({
            "tushare.index_swmember": "sw", "tushare.index_cimember": "ci",
            "tinysoft.stock_industry_versioned": "sw",
        })
        # Membership start is source evidence, not the requested calculation date.
        result["obs_date"] = result["in_date"]
        columns = [
            "ts_code",
            "obs_date",
            "in_date",
            "source_table",
            "source_method",
            "data_source",
            "data_quality",
            "industry_level1",
            "industry_level2",
            "industry_level3",
            "requires_special_gpa_handling",
            "gpa_calculation_method",
        ]
        for column in columns:
            if column not in result:
                result[column] = None
        return self._require_industry_coverage(result[columns], stock_codes, as_of_date)


class GFactorDataRepository:
    """Own same-day P eligibility and legal-Friday history reads for G v1.1."""

    def __init__(self, context: Any, logger: logging.Logger):
        self.context = context
        self.logger = logger

    def same_day_p_codes(self, calc_date: str) -> List[str]:
        try:
            frame = self.context.query_dataframe(
                f"""
                SELECT DISTINCT ts_code
                FROM {FACTOR_SCHEMA}.p_factor
                WHERE calc_date = %s
                ORDER BY ts_code
                """,
                (calc_date,),
            )
            if frame is not None and not frame.empty:
                return sorted(set(frame["ts_code"].dropna().tolist()))
            self.logger.error("%s 缺少同日P因子，G因子按依赖契约停止", calc_date)
            return []
        except Exception as exc:
            self.logger.error("获取 %s 同日P因子股票集合失败: %s", calc_date, exc)
            raise RuntimeError(f"{calc_date} 同日P因子股票集合查询失败") from exc

    def p_history(self, as_of_date: str, stock_codes: List[str]) -> pd.DataFrame:
        try:
            start_date = (
                datetime.strptime(as_of_date, "%Y-%m-%d") - timedelta(days=730)
            ).strftime("%Y-%m-%d")
            gaps = self.context.query_dataframe(
                f"""
                SELECT calc_date, status
                FROM {FACTOR_SCHEMA}.factor_run_date
                WHERE task_name = 'factor_p' AND is_current
                  AND calc_date BETWEEN %s AND %s
                  AND status NOT IN ('success', 'expected_no_data')
                ORDER BY calc_date
                LIMIT 1
                """,
                (start_date, as_of_date),
            )
            if gaps is not None and not gaps.empty:
                if not {"calc_date", "status"}.issubset(gaps.columns):
                    raise ValueError("P history coverage evidence is malformed")
                gap = gaps.iloc[0]
                raise PHistoryUnavailable(
                    f"{as_of_date} incomplete_P_history:{gap['calc_date']}:{gap['status']}"
                )
            result = self.context.query_dataframe(
                f"""
                SELECT ts_code, calc_date, p_score, data_source, ann_date,
                       source_available_date, availability_basis, pit_contract_version,
                       gpa, roe_excl, roa_excl,
                       revenue_yoy_growth, n_income_yoy_growth
                FROM {FACTOR_SCHEMA}.p_factor
                WHERE ts_code = ANY(%s)
                  AND calc_date BETWEEN %s AND %s
                  AND EXTRACT(ISODOW FROM calc_date) = 5
                  AND p_score IS NOT NULL
                ORDER BY ts_code, calc_date
                """,
                (stock_codes, start_date, as_of_date),
            )
            if result is not None:
                validate_public_inputs(result, as_of_date, available_column="source_available_date")
                if not result.empty and (
                    pd.to_datetime(result["source_available_date"]) > pd.to_datetime(result["calc_date"])
                ).any():
                    raise ValueError("P history includes a source event later than its snapshot")
            return result if result is not None else pd.DataFrame()
        except PHistoryUnavailable:
            raise
        except Exception as exc:
            self.logger.error(
                "查询P因子历史数据失败 (PIT时点: %s): %s", as_of_date, exc
            )
            raise RuntimeError(f"{as_of_date} G因子P历史查询失败") from exc


__all__ = ["GFactorDataRepository", "PFactorDataRepository", "PHistoryUnavailable"]
