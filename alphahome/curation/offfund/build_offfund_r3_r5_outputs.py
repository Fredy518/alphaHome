import argparse
import os
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2


from .config_loader import ROOT
ALPHADB_URL = os.environ["ALPHADB_URL"]


def resolve_data_root() -> Path:
    raw = os.environ.get("OFFFUND_DATA_ROOT")
    if not raw:
        return ROOT / "research" / "offfund"
    path = Path(raw)
    if not path.is_absolute():
        path = ROOT / path
    return path.absolute()


def resolve_score_end() -> str:
    return os.environ["OFFFUND_SCORE_END"]


def trailing_window_start(end_date: str, years: int) -> str:
    return (pd.Timestamp(end_date) - pd.DateOffset(years=years) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")


DATA_ROOT = resolve_data_root()
SCORE_END = resolve_score_end()
RET_START_3Y = trailing_window_start(SCORE_END, 3)
RET_START_1Y = trailing_window_start(SCORE_END, 1)

R0_SHARE_MAP = DATA_ROOT / "r0" / "data" / "R0_场外基金份额映射表_首版.csv"
R1_CORE = DATA_ROOT / "r1" / "data" / "R1_场外基金主样本清单_首版.csv"
R1_OBSERVE = DATA_ROOT / "r1" / "data" / "R1_场外基金观察样本清单_首版.csv"
R2_FORMAL = DATA_ROOT / "r2" / "data" / "R2_场外基金正式聚类对象清单_首版.csv"
R2_A_GROUP = DATA_ROOT / "r2" / "data" / "R2_A_场外被动权益同指数归并清单_首版.csv"
R2_B_CLUSTER = DATA_ROOT / "r2" / "data" / "R2_B_场外主动权益聚类结果_首版.csv"
R2_B_SUMMARY = DATA_ROOT / "r2" / "data" / "R2_B_场外主动权益聚类摘要_首版.csv"
R2_C_GROUP = DATA_ROOT / "r2" / "data" / "R2_C_场外债券固收加规则分组_首版.csv"
R2_D_GROUP = DATA_ROOT / "r2" / "data" / "R2_D_场外QDII_FOF_商品现金规则分组_首版.csv"

R3_DATA_DIR = DATA_ROOT / "r3" / "data"
R4_DATA_DIR = DATA_ROOT / "r4" / "data"
R5_DATA_DIR = DATA_ROOT / "r5" / "data"

ACTIVE_EQUITY_SELECTION_KEEP_PCT = float(os.environ.get("OFFFUND_ACTIVE_EQUITY_SELECTION_KEEP_PCT", "0.03"))
ACTIVE_EQUITY_SELECTION_KEEP_CAP = int(os.environ.get("OFFFUND_ACTIVE_EQUITY_SELECTION_KEEP_CAP", "20"))
ACTIVE_EQUITY_SELECTION_MIN_SCORE = float(os.environ.get("OFFFUND_ACTIVE_EQUITY_SELECTION_MIN_SCORE", "60"))
ACTIVE_EQUITY_RESIDUAL_ALPHA_WEIGHT = float(os.environ.get("OFFFUND_ACTIVE_EQUITY_RESIDUAL_ALPHA_WEIGHT", "0.20"))

RESIDUAL_ALPHA_EXCESS_WEIGHTS = {
    "bench_ann_excess_3y": 0.36,
    "peer_ann_excess_3y": 0.24,
    "bench_ann_excess_1y": 0.24,
    "peer_ann_excess_1y": 0.16,
}

TAG_COLUMNS = ["risk_source_tag", "strategy_tag", "theme_tag", "tag_confidence", "tag_source"]
TAG_REVIEW_COLUMNS = ["tag_review_tier", "tag_review_priority", "tag_review_action", "tag_evidence_summary", "tag_review_reason"]
TAG_OUTPUT_COLUMNS = TAG_COLUMNS + TAG_REVIEW_COLUMNS
FEE_OUTPUT_COLUMNS = [
    "annual_fee_bps",
    "purchase_fee_bps",
    "redemption_fee_bps",
    "fee_snapshot_date",
    "cost_model_source",
]
PUBLIC_FEE_AMOUNT_WAN = float(os.environ.get("OFFFUND_PUBLIC_FEE_AMOUNT_WAN", "1.0"))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build off-exchange fund R3-R5 outputs.")
    parser.add_argument(
        "--score-end",
        default=SCORE_END,
        help="Quarter-end or score date in YYYY-MM-DD format. Defaults to OFFFUND_SCORE_END or current frozen date.",
    )
    return parser.parse_args()


def read_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, encoding="utf-8-sig")


def write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")


def query_dataframe(sql: str, params=None) -> pd.DataFrame:
    with psycopg2.connect(ALPHADB_URL) as conn:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message="pandas only supports SQLAlchemy connectable",
                category=UserWarning,
            )
            return pd.read_sql_query(sql, conn, params=params)


def safe_float(x):
    if x is None or x == "":
        return np.nan
    try:
        return float(x)
    except Exception:
        return np.nan


def normalize_key(x) -> str:
    if x is None:
        return ""
    if pd.isna(x):
        return ""
    return str(x).strip()


def ensure_columns(df: pd.DataFrame, columns: list[str], default="") -> pd.DataFrame:
    out = df.copy()
    for column in columns:
        if column not in out.columns:
            out[column] = default
    return out


def dominant_text(sub: pd.DataFrame, column: str) -> str:
    if column not in sub.columns:
        return ""
    values = sub[column].dropna().map(normalize_key)
    values = values[values != ""]
    if values.empty:
        return ""
    return values.mode().iloc[0]


def group_tail(value) -> str:
    text = normalize_key(value)
    if "/" in text:
        return text.split("/")[-1]
    return text


def rank_score(series: pd.Series, higher_is_better: bool = True) -> pd.Series:
    values = pd.to_numeric(series, errors="coerce")
    out = pd.Series(np.nan, index=values.index, dtype=float)
    valid = values.dropna()
    n = len(valid)
    if n == 0:
        return out
    if n == 1:
        out.loc[valid.index] = 100.0
        return out
    if valid.nunique(dropna=True) <= 1:
        out.loc[valid.index] = 50.0
        return out
    ranks = valid.rank(method="average", ascending=not higher_is_better)
    scores = (n - ranks) / (n - 1) * 100.0
    out.loc[valid.index] = scores
    return out


def weighted_raw_metric(df: pd.DataFrame, weights: dict) -> pd.Series:
    num = pd.Series(0.0, index=df.index, dtype=float)
    den = pd.Series(0.0, index=df.index, dtype=float)
    for col, weight in weights.items():
        if col not in df.columns:
            continue
        values = pd.to_numeric(df[col], errors="coerce")
        valid = values.notna()
        num.loc[valid] += values.loc[valid] * float(weight)
        den.loc[valid] += float(weight)
    out = pd.Series(np.nan, index=df.index, dtype=float)
    valid_den = den > 0
    out.loc[valid_den] = num.loc[valid_den] / den.loc[valid_den]
    return out


def upper_triangle_mean(corr: pd.DataFrame) -> float:
    if corr.shape[0] < 2:
        return np.nan
    values = corr.to_numpy(dtype=float)
    tri = values[np.triu_indices_from(values, k=1)]
    tri = tri[~np.isnan(tri)]
    if tri.size == 0:
        return np.nan
    return float(tri.mean())


def cosine_similarity_vector(left, right) -> float:
    left = np.asarray(left, dtype=float)
    right = np.asarray(right, dtype=float)
    denom = np.linalg.norm(left) * np.linalg.norm(right)
    if denom == 0:
        return np.nan
    return float(np.dot(left, right) / denom)


def cosine_similarity_matrix(left: np.ndarray, right: np.ndarray) -> np.ndarray:
    if left.size == 0 or right.size == 0:
        return np.empty((left.shape[0], right.shape[0]))
    left_norm = np.linalg.norm(left, axis=1, keepdims=True)
    right_norm = np.linalg.norm(right, axis=1, keepdims=True).T
    denom = left_norm * right_norm
    denom[denom == 0] = np.nan
    sim = (left @ right.T) / denom
    return np.nan_to_num(sim, nan=-1.0)


def trailing_52w_max_drawdown(ret: pd.Series) -> float:
    ret = pd.to_numeric(ret, errors="coerce").dropna()
    if ret.empty:
        return np.nan
    nav = (1.0 + ret).cumprod()
    running_max = nav.cummax()
    dd = nav / running_max - 1.0
    return float(dd.min())


def calc_return_stats(ret: pd.Series) -> dict:
    ret = pd.to_numeric(ret, errors="coerce").dropna()
    if len(ret) < 20:
        return {
            "obs_count": len(ret),
            "ann_return": np.nan,
            "ann_vol": np.nan,
            "sharpe": np.nan,
            "max_drawdown": np.nan,
            "calmar": np.nan,
        }
    nav = (1.0 + ret).cumprod()
    total_return = nav.iloc[-1]
    ann_return = total_return ** (52.0 / len(ret)) - 1.0
    ann_vol = float(ret.std(ddof=0) * np.sqrt(52.0))
    sharpe = ann_return / ann_vol if ann_vol > 0 else np.nan
    running_max = nav.cummax()
    drawdown = nav / running_max - 1.0
    max_drawdown = float(drawdown.min())
    calmar = ann_return / abs(max_drawdown) if pd.notna(max_drawdown) and max_drawdown < 0 else np.nan
    return {
        "obs_count": len(ret),
        "ann_return": float(ann_return),
        "ann_vol": ann_vol,
        "sharpe": float(sharpe) if pd.notna(sharpe) else np.nan,
        "max_drawdown": max_drawdown,
        "calmar": float(calmar) if pd.notna(calmar) else np.nan,
    }


def weekly_nav_matrix(codes: list[str], start_date: str) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    df = query_dataframe(
        """
        with base as (
            select
                ts_code,
                nav_date::date as nav_date,
                least(
                    (date_trunc('week', nav_date::date) + interval '4 days')::date,
                    %(end_date)s::date
                ) as week_date,
                adj_nav::float8 as adj_nav,
                row_number() over (
                    partition by ts_code, date_trunc('week', nav_date::date)
                    order by nav_date desc
                ) as rn
            from tushare.fund_nav
            where ts_code = any(%(codes)s)
              and nav_date >= %(start_date)s
              and nav_date <= %(end_date)s
        )
        select ts_code, week_date, adj_nav
        from base
        where rn = 1
        order by week_date, ts_code
        """,
        {"codes": unique_codes, "start_date": start_date, "end_date": SCORE_END},
    )
    if df.empty:
        return pd.DataFrame()
    df["week_date"] = pd.to_datetime(df["week_date"])
    pivot = df.pivot(index="week_date", columns="ts_code", values="adj_nav").sort_index()
    return pivot.ffill()


def returns_from_nav(nav: pd.DataFrame) -> pd.DataFrame:
    if nav.empty:
        return nav
    return nav.pct_change().dropna(how="all")


def latest_nav_snapshot(codes: list[str]) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        select distinct on (ts_code)
            ts_code,
            nav_date::date as nav_date,
            unit_nav::float8 as unit_nav,
            adj_nav::float8 as adj_nav,
            total_netasset::float8 as total_netasset
        from tushare.fund_nav
        where ts_code = any(%(codes)s)
          and nav_date <= %(asof_date)s
        order by ts_code, nav_date desc
        """,
        {"codes": unique_codes, "asof_date": SCORE_END},
    )


def latest_share_snapshot(codes: list[str]) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        select distinct on (ts_code)
            ts_code,
            trade_date::date as trade_date,
            fd_share::float8 as fd_share
        from tushare.fund_share
        where ts_code = any(%(codes)s)
          and trade_date <= %(asof_date)s
        order by ts_code, trade_date desc
        """,
        {"codes": unique_codes, "asof_date": SCORE_END},
    )


def fetch_fund_basic(codes: list[str]) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        select
            ts_code,
            name as official_name,
            management,
            custodian,
            fund_type,
            invest_type,
            found_date::date as found_date,
            issue_amount::float8 as issue_amount,
            m_fee::float8 as m_fee,
            c_fee::float8 as c_fee,
            min_amount::float8 as min_amount,
            benchmark,
            status
        from tushare.fund_basic
        where ts_code = any(%(codes)s)
        """,
        {"codes": unique_codes},
    )


def fee_source_code(code: object) -> str:
    value = normalize_key(code)
    if not value:
        return ""
    return value.split(".")[0]


def pct_number_to_bps(value) -> float:
    if value is None or pd.isna(value):
        return np.nan
    number = safe_float(value)
    if pd.isna(number):
        return np.nan
    return float(number) * 100.0


def first_non_nan(*values) -> float:
    for value in values:
        number = safe_float(value)
        if pd.notna(number):
            return float(number)
    return np.nan


def first_text(*values) -> str:
    for value in values:
        text = normalize_key(value)
        if text:
            return text
    return ""


def holding_days_for_scenario(scenario: str) -> float:
    return scenario_horizon_years(scenario) * 365.0


def parse_holding_bounds(text: object) -> tuple[float, float]:
    value = normalize_key(text)
    lower = np.nan
    upper = np.nan
    if not value:
        return lower, upper
    numbers = [safe_float(item) for item in re.findall(r"([0-9]+(?:\.[0-9]+)?)\s*天", value)]
    numbers = [item for item in numbers if pd.notna(item)]
    if "小于" in value and numbers:
        upper = numbers[-1]
    if ("大于等于" in value or "<=持有期限" in value or "天<=持有期限" in value) and numbers:
        lower = numbers[0]
    if "持有期限<" in value and numbers:
        upper = numbers[-1]
    if len(numbers) >= 2 and ("<持有期限<" in value or "<=持有期限<" in value):
        lower = numbers[0]
        upper = numbers[1]
    return lower, upper


def holding_rule_applies(row: pd.Series, days: float) -> bool:
    lower = safe_float(row.get("condition_min_holding_days", np.nan))
    upper = safe_float(row.get("condition_max_holding_days", np.nan))
    rule_text = first_text(row.get("condition_or_name"), row.get("condition_text"))
    text_lower, text_upper = parse_holding_bounds(rule_text)
    if rule_text and (pd.notna(text_lower) or pd.notna(text_upper)):
        lower = np.nan
        upper = np.nan
    if pd.notna(text_lower):
        lower = text_lower
    if pd.notna(text_upper):
        upper = text_upper
    if pd.notna(lower) and days < lower:
        return False
    if pd.notna(upper) and days >= upper:
        return False
    return True


def amount_rule_applies(row: pd.Series, amount_wan: float) -> bool:
    lower = safe_float(row.get("condition_min_amount_wan", np.nan))
    upper = safe_float(row.get("condition_max_amount_wan", np.nan))
    if pd.notna(lower) and amount_wan < lower:
        return False
    if pd.notna(upper) and amount_wan >= upper:
        return False
    return True


def selected_rate_bps(rows: pd.DataFrame, *, amount_wan: float | None = None, holding_days: float | None = None) -> float:
    if rows.empty:
        return np.nan
    candidates = rows.copy()
    if amount_wan is not None:
        candidates = candidates[candidates.apply(lambda row: amount_rule_applies(row, amount_wan), axis=1)].copy()
    if holding_days is not None:
        candidates = candidates[candidates.apply(lambda row: holding_rule_applies(row, holding_days), axis=1)].copy()
    if candidates.empty:
        candidates = rows.copy()
    candidates["rate_bps"] = candidates["fee_value"].map(pct_number_to_bps) if "fee_value" in candidates.columns else np.nan
    if "fee_rate_pct" in candidates.columns:
        candidates["rate_bps"] = candidates["rate_bps"].fillna(candidates["fee_rate_pct"].map(pct_number_to_bps))
    candidates = candidates[candidates["rate_bps"].notna()].copy()
    if candidates.empty:
        return np.nan
    if "row_no" not in candidates.columns:
        candidates["row_no"] = 0
    return float(candidates.sort_values(["row_no", "rate_bps"]).iloc[0]["rate_bps"])


def fetch_public_fee_snapshot(codes: list[str]) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    source_codes = sorted({fee_source_code(code) for code in unique_codes if fee_source_code(code)})
    if not source_codes:
        return pd.DataFrame(columns=["fund_code"])

    overview = query_dataframe(
        """
        select distinct on (fund_code)
            fund_code,
            snapshot_date::date as overview_snapshot_date,
            management_fee_rate_pct::float8 as public_management_fee_pct,
            custodian_fee_rate_pct::float8 as public_custodian_fee_pct,
            sales_service_fee_rate_pct::float8 as public_sales_service_fee_pct,
            max_subscription_fee_rate_pct::float8 as public_max_subscription_fee_pct
        from rawdata.fund_overview_em
        where fund_code = any(%(codes)s)
        order by fund_code, snapshot_date desc
        """,
        {"codes": source_codes},
    )
    purchase = query_dataframe(
        """
        select distinct on (fund_code)
            fund_code,
            snapshot_date::date as purchase_snapshot_date,
            min_purchase_amount::float8 as public_min_purchase_amount,
            fee_rate_pct::float8 as public_purchase_limit_fee_pct,
            purchase_status as public_purchase_status,
            redemption_status as public_redemption_status
        from rawdata.fund_purchase_limit
        where fund_code = any(%(codes)s)
        order by fund_code, snapshot_date desc
        """,
        {"codes": source_codes},
    )
    xq = query_dataframe(
        """
        with latest as (
            select fund_code, max(snapshot_date) as snapshot_date
            from rawdata.fund_individual_detail_info_xq
            where fund_code = any(%(codes)s)
            group by fund_code
        )
        select
            x.fund_code,
            x.row_no,
            x.fee_type,
            x.condition_or_name,
            x.fee_value::float8 as fee_value,
            x.fee_unit_hint,
            x.condition_min_amount_wan::float8 as condition_min_amount_wan,
            x.condition_max_amount_wan::float8 as condition_max_amount_wan,
            x.condition_min_holding_days::float8 as condition_min_holding_days,
            x.condition_max_holding_days::float8 as condition_max_holding_days,
            x.snapshot_date::date as snapshot_date
        from rawdata.fund_individual_detail_info_xq x
        join latest l on x.fund_code = l.fund_code and x.snapshot_date = l.snapshot_date
        """,
        {"codes": source_codes},
    )
    fee_em = query_dataframe(
        """
        with latest as (
            select fund_code, max(snapshot_date) as snapshot_date
            from rawdata.fund_fee_em
            where fund_code = any(%(codes)s)
            group by fund_code
        )
        select
            f.fund_code,
            f.indicator,
            f.row_no,
            f.rule_type,
            f.item_name,
            f.condition_text,
            f.condition_min_amount_wan::float8 as condition_min_amount_wan,
            f.condition_max_amount_wan::float8 as condition_max_amount_wan,
            f.condition_min_holding_days::float8 as condition_min_holding_days,
            f.condition_max_holding_days::float8 as condition_max_holding_days,
            f.fee_rate_pct::float8 as fee_rate_pct,
            f.snapshot_date::date as snapshot_date
        from rawdata.fund_fee_em f
        join latest l on f.fund_code = l.fund_code and f.snapshot_date = l.snapshot_date
        """,
        {"codes": source_codes},
    )

    overview_by_code = {}
    if not overview.empty:
        overview_by_code = {normalize_key(row["fund_code"]): row for _, row in overview.iterrows()}
    purchase_by_code = {}
    if not purchase.empty:
        purchase_by_code = {normalize_key(row["fund_code"]): row for _, row in purchase.iterrows()}
    xq_by_code = {}
    if not xq.empty:
        xq_by_code = {normalize_key(code): sub.copy() for code, sub in xq.groupby("fund_code", sort=False)}
    fee_em_by_code = {}
    if not fee_em.empty:
        fee_em_by_code = {normalize_key(code): sub.copy() for code, sub in fee_em.groupby("fund_code", sort=False)}

    rows = []
    for source_code in source_codes:
        rec = {"fee_source_code": source_code}
        ov_row = overview_by_code.get(source_code)
        pu_row = purchase_by_code.get(source_code)
        xq_sub = xq_by_code.get(source_code, pd.DataFrame())
        em_sub = fee_em_by_code.get(source_code, pd.DataFrame())

        if ov_row is not None:
            rec["overview_snapshot_date"] = ov_row.get("overview_snapshot_date")
            rec["public_management_fee_bps"] = pct_number_to_bps(ov_row.get("public_management_fee_pct"))
            rec["public_custodian_fee_bps"] = pct_number_to_bps(ov_row.get("public_custodian_fee_pct"))
            rec["public_sales_service_fee_bps"] = pct_number_to_bps(ov_row.get("public_sales_service_fee_pct"))
            rec["public_max_subscription_fee_bps"] = pct_number_to_bps(ov_row.get("public_max_subscription_fee_pct"))
        if pu_row is not None:
            rec["purchase_snapshot_date"] = pu_row.get("purchase_snapshot_date")
            rec["public_min_purchase_amount"] = pu_row.get("public_min_purchase_amount")
            rec["public_purchase_limit_fee_bps"] = pct_number_to_bps(pu_row.get("public_purchase_limit_fee_pct"))
            rec["public_purchase_status"] = pu_row.get("public_purchase_status")
            rec["public_redemption_status"] = pu_row.get("public_redemption_status")

        if not xq_sub.empty:
            rec["xq_snapshot_date"] = xq_sub["snapshot_date"].max()
            buy_rows = xq_sub[xq_sub["fee_type"].fillna("").astype(str).str.contains("买|申购|认购", regex=True)].copy()
            sell_rows = xq_sub[xq_sub["fee_type"].fillna("").astype(str).str.contains("卖|赎回", regex=True)].copy()
            other_rows = xq_sub[xq_sub["fee_type"].fillna("").astype(str).str.contains("其他|运作", regex=True)].copy()
            rec["xq_purchase_fee_bps"] = selected_rate_bps(buy_rows, amount_wan=PUBLIC_FEE_AMOUNT_WAN)
            rec["xq_redemption_fee_bps_long"] = selected_rate_bps(sell_rows, holding_days=holding_days_for_scenario("long_hold"))
            rec["xq_redemption_fee_bps_short"] = selected_rate_bps(sell_rows, holding_days=holding_days_for_scenario("short_hold"))
            for label, pattern in [
                ("xq_management_fee_bps", "管理"),
                ("xq_custodian_fee_bps", "托管"),
                ("xq_sales_service_fee_bps", "销售服务"),
            ]:
                match = other_rows[other_rows["condition_or_name"].fillna("").astype(str).str.contains(pattern, regex=True)].copy()
                rec[label] = selected_rate_bps(match)

        if not em_sub.empty:
            rec["fee_em_snapshot_date"] = em_sub["snapshot_date"].max()
            purchase_rows = em_sub[em_sub["indicator"].fillna("").astype(str).str.contains("申购|认购|买入", regex=True)].copy()
            redemption_rows = em_sub[em_sub["indicator"].fillna("").astype(str).str.contains("赎回|卖出", regex=True)].copy()
            operation_rows = em_sub[em_sub["rule_type"].fillna("").astype(str).str.contains("operation", regex=True)].copy()
            rec["fee_em_purchase_fee_bps"] = selected_rate_bps(purchase_rows, amount_wan=PUBLIC_FEE_AMOUNT_WAN)
            rec["fee_em_redemption_fee_bps_long"] = selected_rate_bps(redemption_rows, holding_days=holding_days_for_scenario("long_hold"))
            rec["fee_em_redemption_fee_bps_short"] = selected_rate_bps(redemption_rows, holding_days=holding_days_for_scenario("short_hold"))
            for label, pattern in [
                ("fee_em_management_fee_bps", "管理"),
                ("fee_em_custodian_fee_bps", "托管"),
                ("fee_em_sales_service_fee_bps", "销售服务"),
            ]:
                match = operation_rows[operation_rows["item_name"].fillna("").astype(str).str.contains(pattern, regex=True)].copy()
                rec[label] = selected_rate_bps(match)
        rows.append(rec)

    out = pd.DataFrame(rows)
    code_map = pd.DataFrame({"fund_code": unique_codes})
    code_map["fee_source_code"] = code_map["fund_code"].map(fee_source_code)
    out = code_map.merge(out, on="fee_source_code", how="left")
    snapshot_cols = ["overview_snapshot_date", "purchase_snapshot_date", "xq_snapshot_date", "fee_em_snapshot_date"]
    for column in snapshot_cols:
        if column not in out.columns:
            out[column] = ""
    out["fee_snapshot_date"] = out[snapshot_cols].astype(str).replace("NaT", "").replace("nan", "").agg(lambda s: max([x for x in s if x], default=""), axis=1)
    source_flags = []
    for _, row in out.iterrows():
        flags = []
        if normalize_key(row.get("overview_snapshot_date")):
            flags.append("overview_em")
        if normalize_key(row.get("purchase_snapshot_date")):
            flags.append("purchase_limit")
        if normalize_key(row.get("xq_snapshot_date")):
            flags.append("xq_rules")
        if normalize_key(row.get("fee_em_snapshot_date")):
            flags.append("fee_em")
        source_flags.append("+".join(flags))
    out["public_fee_sources"] = source_flags
    return out


def fetch_manager_current(codes: list[str]) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        select
            ts_code,
            count(*) filter (
                where begin_date <= %(asof_date)s
                  and (end_date is null or end_date > %(asof_date)s)
            ) as active_manager_count,
            min(begin_date) filter (
                where begin_date <= %(asof_date)s
                  and (end_date is null or end_date > %(asof_date)s)
            )::date as current_team_begin_date,
            max(begin_date) filter (
                where begin_date <= %(asof_date)s
                  and (end_date is null or end_date > %(asof_date)s)
            )::date as latest_active_manager_begin_date
        from tushare.fund_manager
        where ts_code = any(%(codes)s)
        group by ts_code
        """,
        {"codes": unique_codes, "asof_date": SCORE_END},
    )


def fetch_holding_stability(codes: list[str]) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        with raw as (
            select
                ts_code,
                ann_date::date as ann_date,
                end_date::date as end_date,
                symbol,
                stk_mkv_ratio::float8 as stk_mkv_ratio,
                mkv::float8 as mkv,
                row_number() over (
                    partition by ts_code, end_date, symbol
                    order by ann_date desc nulls last, mkv desc nulls last
                ) as rn_symbol
            from tushare.fund_portfolio
            where ts_code = any(%(codes)s)
              and end_date <= %(asof_date)s
              and stk_mkv_ratio is not null
              and stk_mkv_ratio > 0
        ),
        clean as (
            select ts_code, ann_date, end_date, symbol, stk_mkv_ratio
            from raw
            where rn_symbol = 1
        ),
        periods as (
            select
                *,
                dense_rank() over (
                    partition by ts_code
                    order by end_date desc
                ) as period_rank
            from clean
        ),
        latest as (
            select ts_code, end_date, symbol, stk_mkv_ratio
            from periods
            where period_rank = 1
        ),
        prev as (
            select ts_code, end_date, symbol, stk_mkv_ratio
            from periods
            where period_rank = 2
        ),
        latest_meta as (
            select ts_code, max(end_date) as latest_end_date
            from latest
            group by ts_code
        ),
        prev_meta as (
            select ts_code, max(end_date) as prev_end_date
            from prev
            group by ts_code
        ),
        overlap as (
            select
                coalesce(l.ts_code, p.ts_code) as ts_code,
                sum(least(coalesce(l.stk_mkv_ratio, 0), coalesce(p.stk_mkv_ratio, 0))) / 100.0 as holding_overlap_raw,
                sum(coalesce(l.stk_mkv_ratio, 0)) / 100.0 as latest_top_weight_sum,
                sum(coalesce(p.stk_mkv_ratio, 0)) / 100.0 as prev_top_weight_sum,
                count(*) filter (where l.symbol is not null) as latest_symbol_count,
                count(*) filter (where p.symbol is not null) as prev_symbol_count
            from latest l
            full join prev p
              on l.ts_code = p.ts_code
             and l.symbol = p.symbol
            group by coalesce(l.ts_code, p.ts_code)
        )
        select
            o.ts_code,
            lm.latest_end_date,
            pm.prev_end_date,
            o.holding_overlap_raw,
            case
                when least(coalesce(o.latest_top_weight_sum, 0), coalesce(o.prev_top_weight_sum, 0)) > 0
                    then o.holding_overlap_raw / least(o.latest_top_weight_sum, o.prev_top_weight_sum)
                else null
            end as holding_stability_ratio,
            o.latest_top_weight_sum,
            o.prev_top_weight_sum,
            o.latest_symbol_count,
            o.prev_symbol_count
        from overlap o
        left join latest_meta lm on o.ts_code = lm.ts_code
        left join prev_meta pm on o.ts_code = pm.ts_code
        """,
        {"codes": unique_codes, "asof_date": SCORE_END},
    )


def query_stock_portfolio_periods(codes: list[str], max_periods: int = 4) -> pd.DataFrame:
    unique_codes = sorted({normalize_key(code) for code in codes if normalize_key(code)})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        with raw as (
            select
                ts_code,
                ann_date::date as ann_date,
                end_date::date as end_date,
                symbol,
                stk_mkv_ratio::float8 as stk_mkv_ratio,
                mkv::float8 as mkv,
                row_number() over (
                    partition by ts_code, end_date, symbol
                    order by ann_date desc nulls last, mkv desc nulls last
                ) as rn_symbol
            from tushare.fund_portfolio
            where ts_code = any(%(codes)s)
              and end_date <= %(asof_date)s
              and stk_mkv_ratio is not null
              and stk_mkv_ratio > 0
        ),
        clean as (
            select ts_code, end_date, symbol, stk_mkv_ratio
            from raw
            where rn_symbol = 1
        ),
        periods as (
            select
                *,
                dense_rank() over (
                    partition by ts_code
                    order by end_date desc
                ) as period_rank
            from clean
        )
        select
            p.ts_code,
            p.end_date::date as end_date,
            p.period_rank,
            p.symbol,
            p.stk_mkv_ratio::float8 as stk_mkv_ratio,
            s.industry
        from periods p
        left join tushare.stock_basic s
          on p.symbol = s.ts_code
        where p.period_rank <= %(max_periods)s
        order by p.ts_code, p.period_rank, p.symbol
        """,
        {"codes": unique_codes, "asof_date": SCORE_END, "max_periods": max_periods},
    )


def build_multi_period_industry_profiles(
    codes: list[str],
    max_periods: int = 4,
    recency_weights: dict[int, float] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.Series]:
    portfolio_df = query_stock_portfolio_periods(codes, max_periods=max_periods)
    if portfolio_df.empty:
        empty_stats = pd.DataFrame(
            columns=[
                "master_fund_code",
                "latest_portfolio_date",
                "industry_period_count",
                "disclosed_stock_count",
                "disclosed_stock_weight",
                "industry_avg_disclosed_weight",
                "industry_feature_ready",
                "industry_consecutive_similarity",
                "industry_latest_hist_similarity",
                "industry_latest_vs_stable_similarity",
                "industry_style_stability_ratio",
                "industry_style_drift_flag",
            ]
        )
        return empty_stats, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.Series(dtype=float)
    if recency_weights is None:
        recency_weights = {1: 0.40, 2: 0.30, 3: 0.20, 4: 0.10}
    portfolio_df["industry"] = portfolio_df["industry"].fillna("未映射")
    portfolio_df["stk_mkv_ratio"] = pd.to_numeric(portfolio_df["stk_mkv_ratio"], errors="coerce")
    total_weight = portfolio_df.groupby(["ts_code", "end_date"])["stk_mkv_ratio"].sum().replace(0, np.nan)
    portfolio_df["weight_norm"] = portfolio_df.set_index(["ts_code", "end_date"]).index.map(total_weight)
    portfolio_df["weight_norm"] = np.where(
        portfolio_df["weight_norm"].isna(),
        np.nan,
        portfolio_df["stk_mkv_ratio"] / portfolio_df["weight_norm"],
    )
    period_stats = portfolio_df.groupby(["ts_code", "end_date", "period_rank"], as_index=False).agg(
        disclosed_stock_count=("symbol", "nunique"),
        disclosed_stock_weight=("stk_mkv_ratio", "sum"),
    )
    period_stats["recency_weight_raw"] = period_stats["period_rank"].map(recency_weights).fillna(1.0 / max_periods)
    period_stats["disclosure_weight_raw"] = np.sqrt(period_stats["disclosed_stock_weight"].clip(lower=20.0, upper=100.0) / 100.0)
    period_stats["period_weight_raw"] = period_stats["recency_weight_raw"] * period_stats["disclosure_weight_raw"]
    period_weight_sum = period_stats.groupby("ts_code")["period_weight_raw"].transform("sum").replace(0.0, np.nan)
    period_stats["period_weight"] = period_stats["period_weight_raw"] / period_weight_sum

    period_matrix = portfolio_df.pivot_table(
        index=["ts_code", "period_rank"],
        columns="industry",
        values="weight_norm",
        aggfunc="sum",
        fill_value=0.0,
    ).sort_index()
    period_weight = period_stats.set_index(["ts_code", "period_rank"])["period_weight"]
    period_matrix = period_matrix.reindex(period_weight.index).fillna(0.0)
    stable_matrix = period_matrix.mul(period_weight, axis=0).groupby(level=0).sum()

    if 1 in period_matrix.index.get_level_values("period_rank"):
        latest_matrix = period_matrix.xs(1, level="period_rank", drop_level=True).copy()
    else:
        latest_matrix = pd.DataFrame(columns=period_matrix.columns)
    latest_matrix = latest_matrix.reindex(columns=period_matrix.columns, fill_value=0.0)
    stable_matrix = stable_matrix.reindex(columns=period_matrix.columns, fill_value=0.0)
    latest_matrix.index.name = "master_fund_code"
    stable_matrix.index.name = "master_fund_code"

    stats_rows = []
    for code, sub in period_stats.groupby("ts_code"):
        sub = sub.sort_values("period_rank").copy()
        available_ranks = sub["period_rank"].astype(int).tolist()
        vectors = {}
        for rank in available_ranks:
            idx = (code, rank)
            if idx in period_matrix.index:
                vectors[rank] = period_matrix.loc[idx].to_numpy(dtype=float)
        latest_vec = vectors.get(1)
        stable_vec = stable_matrix.loc[code].to_numpy(dtype=float) if code in stable_matrix.index else None

        consecutive_similarity = []
        latest_hist_similarity = []
        for left_rank, right_rank in zip(available_ranks, available_ranks[1:]):
            left_vec = vectors.get(left_rank)
            right_vec = vectors.get(right_rank)
            if left_vec is not None and right_vec is not None:
                consecutive_similarity.append(cosine_similarity_vector(left_vec, right_vec))
        if latest_vec is not None:
            for rank in available_ranks[1:]:
                hist_vec = vectors.get(rank)
                if hist_vec is not None:
                    latest_hist_similarity.append(cosine_similarity_vector(latest_vec, hist_vec))
        latest_vs_stable = cosine_similarity_vector(latest_vec, stable_vec) if latest_vec is not None and stable_vec is not None else np.nan
        consecutive_mean = float(np.nanmean(consecutive_similarity)) if consecutive_similarity else np.nan
        latest_hist_mean = float(np.nanmean(latest_hist_similarity)) if latest_hist_similarity else np.nan
        style_stability = float(np.nanmean([consecutive_mean, latest_hist_mean, latest_vs_stable]))
        latest_row = sub[sub["period_rank"] == 1].iloc[0]
        style_drift_flag = int(
            len(available_ranks) >= 2
            and (
                (pd.notna(style_stability) and style_stability < 0.68)
                or (pd.notna(latest_vs_stable) and latest_vs_stable < 0.65)
            )
        )
        stats_rows.append(
            {
                "master_fund_code": code,
                "latest_portfolio_date": latest_row["end_date"],
                "industry_period_count": len(available_ranks),
                "disclosed_stock_count": latest_row["disclosed_stock_count"],
                "disclosed_stock_weight": latest_row["disclosed_stock_weight"],
                "industry_avg_disclosed_weight": sub["disclosed_stock_weight"].mean(),
                "industry_feature_ready": int(latest_row["disclosed_stock_count"] >= 5 and len(available_ranks) >= 2),
                "industry_consecutive_similarity": consecutive_mean,
                "industry_latest_hist_similarity": latest_hist_mean,
                "industry_latest_vs_stable_similarity": latest_vs_stable,
                "industry_style_stability_ratio": style_stability,
                "industry_style_drift_flag": style_drift_flag,
            }
        )

    stats_df = pd.DataFrame(stats_rows)
    period_weight.index.names = ["master_fund_code", "period_rank"]
    return stats_df, latest_matrix, stable_matrix, period_matrix, period_weight


def compute_similarity_top_matches(left_matrix: pd.DataFrame, right_matrix: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    if left_matrix.empty or right_matrix.empty:
        size = left_matrix.shape[0]
        return (
            np.full(size, -1, dtype=int),
            np.full(size, np.nan),
            np.full(size, np.nan),
            np.full(size, np.nan),
        )
    similarity = cosine_similarity_matrix(
        left_matrix.to_numpy(dtype=float),
        right_matrix.to_numpy(dtype=float),
    )
    top_idx = similarity.argmax(axis=1)
    top_sim = similarity[np.arange(similarity.shape[0]), top_idx]
    if similarity.shape[1] >= 2:
        sorted_sim = np.sort(similarity, axis=1)
        second_sim = sorted_sim[:, -2]
    else:
        second_sim = np.full(similarity.shape[0], np.nan)
    sim_gap = top_sim - second_sim
    return top_idx, top_sim, second_sim, sim_gap


def compress_path(values: list[str]) -> list[str]:
    out: list[str] = []
    for value in values:
        value = normalize_key(value)
        if value and (not out or out[-1] != value):
            out.append(value)
    return out


def path_has_reversal(path_values: list[str]) -> int:
    compressed = compress_path(path_values)
    seen = set()
    for value in compressed:
        if value in seen:
            return 1
        seen.add(value)
    return 0


def months_between(left, right) -> float:
    if pd.isna(left) or pd.isna(right):
        return np.nan
    left = pd.Timestamp(left)
    right = pd.Timestamp(right)
    return float((right.year - left.year) * 12 + (right.month - left.month) + (right.day - left.day) / 30.0)


def family_corr_floor(family: str) -> float:
    if family == "被动权益":
        return 0.95
    if family == "主动权益":
        return 0.55
    if family == "债券类":
        return 0.45
    if family == "固收+":
        return 0.40
    if family == "QDII":
        return 0.60
    if family == "FOF":
        return 0.65
    if family == "商品":
        return 0.85
    return 0.50


def load_r1_benchmark_features() -> pd.DataFrame:
    frames = []
    for path in [R1_CORE, R1_OBSERVE]:
        if path.exists():
            frames.append(read_csv(path))
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True, sort=False)
    keep_cols = [
        "master_fund_code",
        "benchmark",
        "bench_domestic_equity_weight",
        "bench_overseas_equity_weight",
        "bench_bond_weight",
        "bench_commodity_weight",
        "bench_cash_weight",
        "r1_hard_class_lv1",
        "r1_hard_class_lv2",
    ]
    existing = [c for c in keep_cols if c in df.columns]
    out = df[existing].drop_duplicates(["master_fund_code"]).copy()
    if "benchmark" in out.columns:
        out = out.rename(columns={"benchmark": "benchmark_raw"})
    for col in [
        "bench_domestic_equity_weight",
        "bench_overseas_equity_weight",
        "bench_bond_weight",
        "bench_commodity_weight",
        "bench_cash_weight",
    ]:
        if col not in out.columns:
            out[col] = 0.0
        out[col] = pd.to_numeric(out[col], errors="coerce")
    return out


def calc_relative_stats(ret: pd.Series, ref: pd.Series) -> dict:
    ret = pd.to_numeric(ret, errors="coerce")
    ref = pd.to_numeric(ref, errors="coerce")
    aligned = pd.concat([ret.rename("ret"), ref.rename("ref")], axis=1).dropna()
    if len(aligned) < 20:
        return {
            "obs_count": len(aligned),
            "ann_excess": np.nan,
            "tracking_error": np.nan,
            "info_ratio": np.nan,
            "beat_prob": np.nan,
        }
    excess = aligned["ret"] - aligned["ref"]
    ann_excess = float(excess.mean() * 52.0)
    tracking_error = float(excess.std(ddof=0) * np.sqrt(52.0))
    info_ratio = ann_excess / tracking_error if tracking_error > 0 else np.nan
    beat_prob = float((excess > 0).mean())
    return {
        "obs_count": len(aligned),
        "ann_excess": ann_excess,
        "tracking_error": tracking_error,
        "info_ratio": float(info_ratio) if pd.notna(info_ratio) else np.nan,
        "beat_prob": beat_prob,
    }


def aggregate_proxy_return(returns: pd.DataFrame, codes: list[str]) -> pd.Series:
    use_codes = [normalize_key(code) for code in codes if normalize_key(code) in returns.columns]
    if not use_codes or returns.empty:
        return pd.Series(dtype=float)
    return returns[use_codes].median(axis=1, skipna=True).dropna()


def build_internal_proxy_returns(universe: pd.DataFrame, returns_1y: pd.DataFrame, returns_3y: pd.DataFrame) -> tuple[dict[str, pd.Series], dict[str, pd.Series]]:
    universe = universe.copy()
    universe["object_family"] = universe["object_family"].map(normalize_key)
    universe["object_subgroup"] = universe["object_subgroup"].map(normalize_key)
    universe["object_label"] = universe["object_label"].map(normalize_key)

    def codes_for(mask: pd.Series) -> list[str]:
        return universe.loc[mask, "master_fund_code"].dropna().map(normalize_key).unique().tolist()

    domestic_codes = codes_for((universe["object_family"] == "被动权益") & (universe["object_subgroup"] == "宽基"))
    overseas_codes = codes_for(
        (universe["object_family"] == "QDII")
        & universe["object_label"].str.contains("宽基", regex=False)
        & ~universe["object_label"].str.contains("债", regex=False)
    )
    bond_codes = codes_for(
        ((universe["object_family"] == "被动权益") & (universe["object_subgroup"] == "债券指数"))
        | (universe["object_family"] == "债券类")
    )
    commodity_codes = codes_for(universe["object_family"] == "商品")
    cash_codes = codes_for(
        (universe["object_family"] == "现金管理")
        | ((universe["object_family"] == "被动权益") & (universe["object_subgroup"] == "同业存单指数"))
    )

    proxy_3y = {
        "domestic_equity": aggregate_proxy_return(returns_3y, domestic_codes),
        "overseas_equity": aggregate_proxy_return(returns_3y, overseas_codes),
        "bond": aggregate_proxy_return(returns_3y, bond_codes),
        "commodity": aggregate_proxy_return(returns_3y, commodity_codes),
        "cash": aggregate_proxy_return(returns_3y, cash_codes),
    }
    proxy_1y = {
        key: aggregate_proxy_return(returns_1y, codes)
        for key, codes in [
            ("domestic_equity", domestic_codes),
            ("overseas_equity", overseas_codes),
            ("bond", bond_codes),
            ("commodity", commodity_codes),
            ("cash", cash_codes),
        ]
    }
    return proxy_1y, proxy_3y


def extract_label_tail(label: str) -> str:
    label = normalize_key(label)
    return label.split("/", 1)[1] if "/" in label else label


def blend_return_series(primary: pd.Series, secondary: pd.Series, primary_weight: float = 0.70) -> pd.Series:
    if primary.empty and secondary.empty:
        return pd.Series(dtype=float)
    if primary.empty:
        return secondary.copy()
    if secondary.empty:
        return primary.copy()
    frame = pd.concat([primary.rename("primary"), secondary.rename("secondary")], axis=1).sort_index()
    numer = pd.Series(0.0, index=frame.index)
    denom = pd.Series(0.0, index=frame.index)
    for column, weight in [("primary", primary_weight), ("secondary", 1.0 - primary_weight)]:
        valid = frame[column].notna().astype(float)
        numer = numer.add(frame[column].fillna(0.0) * weight, fill_value=0.0)
        denom = denom.add(valid * weight, fill_value=0.0)
    return numer.divide(denom.replace(0.0, np.nan)).dropna()


def build_specialized_proxy_library(
    universe: pd.DataFrame,
    returns_1y: pd.DataFrame,
    returns_3y: pd.DataFrame,
    broad_proxy_1y: dict[str, pd.Series],
    broad_proxy_3y: dict[str, pd.Series],
) -> tuple[dict[str, pd.Series], dict[str, pd.Series]]:
    universe = universe.copy()
    universe["object_family"] = universe["object_family"].map(normalize_key)
    universe["object_subgroup"] = universe["object_subgroup"].map(normalize_key)
    universe["object_label"] = universe["object_label"].map(normalize_key)
    universe["label_tail"] = universe["object_label"].map(extract_label_tail)

    proxy_1y: dict[str, pd.Series] = {}
    proxy_3y: dict[str, pd.Series] = {}

    def add_proxy(key: str, codes: list[str]) -> None:
        codes = [normalize_key(code) for code in codes if normalize_key(code)]
        if len(codes) < 2:
            return
        s1 = aggregate_proxy_return(returns_1y, codes)
        s3 = aggregate_proxy_return(returns_3y, codes)
        if s1.empty and s3.empty:
            return
        proxy_1y[key] = s1
        proxy_3y[key] = s3

    passive = universe[
        (universe["object_family"] == "被动权益")
        & ~universe["object_subgroup"].isin(["债券指数", "同业存单指数"])
    ].copy()
    passive["search_text"] = (passive["object_label"].fillna("") + " " + passive["master_fund_name"].fillna("")).map(normalize_key)

    active_keyword_map = {
        "active_theme_semiconductor": ["半导体", "芯片", "通信", "电子", "TMT", "互联网科技"],
        "active_theme_pharma": ["医药", "医疗", "生物", "创新药", "医药卫生"],
        "active_theme_consumer": ["白酒", "酒", "消费", "食品饮料", "消费龙头"],
        "active_theme_new_energy": ["新能源", "光伏", "电池", "电力", "新材料", "有色", "小金属", "稀有金属", "新能源汽车", "高端装备", "机器人"],
        "active_theme_value_finance": ["银行", "金融", "红利", "价值", "高股息", "央企", "国企红利"],
    }
    for key, keywords in active_keyword_map.items():
        codes = passive.loc[passive["search_text"].map(lambda x, kws=keywords: any(k in x for k in kws)), "master_fund_code"].tolist()
        add_proxy(key, codes)

    qdii = universe[universe["object_family"] == "QDII"].copy()
    if not qdii.empty:
        qdii["is_tool_like"] = qdii["object_label"].map(lambda x: x.startswith("QDII指数/") or x.startswith("QDII工具/")).astype(int)
        for tail, tail_df in qdii.groupby("label_tail"):
            tool_codes = tail_df.loc[tail_df["is_tool_like"] == 1, "master_fund_code"].tolist()
            all_codes = tail_df["master_fund_code"].tolist()
            add_proxy(f"qdii_tail::{tail}", tool_codes if len(tool_codes) >= 2 else all_codes)

        region_keywords = ["美股", "港股", "全球", "中概/大中华", "日本", "亚洲", "新兴市场"]
        for region in region_keywords:
            region_df = qdii[qdii["label_tail"].str.contains(region, regex=False)].copy()
            if region_df.empty:
                continue
            tool_codes = region_df.loc[region_df["is_tool_like"] == 1, "master_fund_code"].tolist()
            all_codes = region_df["master_fund_code"].tolist()
            add_proxy(f"qdii_region::{region}", tool_codes if len(tool_codes) >= 2 else all_codes)

        for bond_key, mask in {
            "qdii_bond::global": qdii["label_tail"].str.contains("全球债", regex=False),
            "qdii_bond::usd": qdii["label_tail"].str.contains("美元债", regex=False),
            "qdii_bond::asia_usd": qdii["label_tail"].str.contains("亚洲美元债", regex=False),
            "qdii_bond::em_usd": qdii["label_tail"].str.contains("新兴市场美元债", regex=False),
        }.items():
            add_proxy(bond_key, qdii.loc[mask, "master_fund_code"].tolist())

    fof_weight_map = {
        "目标风险保守": {"bond": 0.85, "domestic_equity": 0.10, "overseas_equity": 0.03, "cash": 0.02},
        "目标风险稳健": {"bond": 0.70, "domestic_equity": 0.20, "overseas_equity": 0.05, "cash": 0.05},
        "目标风险平衡": {"bond": 0.50, "domestic_equity": 0.40, "overseas_equity": 0.05, "cash": 0.05},
        "目标风险积极": {"bond": 0.25, "domestic_equity": 0.65, "overseas_equity": 0.05, "cash": 0.05},
        "目标日期2030s": {"bond": 0.60, "domestic_equity": 0.32, "overseas_equity": 0.03, "commodity": 0.02, "cash": 0.03},
        "目标日期2040s": {"bond": 0.45, "domestic_equity": 0.45, "overseas_equity": 0.05, "commodity": 0.02, "cash": 0.03},
        "目标日期2050+": {"bond": 0.30, "domestic_equity": 0.58, "overseas_equity": 0.07, "commodity": 0.02, "cash": 0.03},
        "养老其他": {"bond": 0.60, "domestic_equity": 0.25, "overseas_equity": 0.05, "commodity": 0.03, "cash": 0.07},
        "普通FOF": {"bond": 0.45, "domestic_equity": 0.40, "overseas_equity": 0.10, "cash": 0.05},
    }
    for tail, weights in fof_weight_map.items():
        proxy_1y[f"fof_label::{tail}"] = weighted_proxy_series(weights, broad_proxy_1y)
        proxy_3y[f"fof_label::{tail}"] = weighted_proxy_series(weights, broad_proxy_3y)

    return proxy_1y, proxy_3y


def build_active_holding_proxy_library(
    universe: pd.DataFrame,
    returns_1y: pd.DataFrame,
    returns_3y: pd.DataFrame,
    min_similarity: float = 0.35,
    min_gap: float = 0.03,
    min_style_stability: float = 0.60,
    min_latest_stable_similarity: float = 0.65,
) -> tuple[pd.DataFrame, dict[str, pd.Series], dict[str, pd.Series]]:
    active = universe[universe["object_family"].map(normalize_key) == "主动权益"][
        ["master_fund_code", "master_fund_name", "object_label", "object_subgroup"]
    ].drop_duplicates(["master_fund_code"]).copy()
    passive = universe[
        (universe["object_family"].map(normalize_key) == "被动权益")
        & (universe["object_subgroup"].map(normalize_key).isin(["行业", "主题", "SmartBeta"]))
    ][
        ["object_id", "object_label", "object_subgroup", "master_fund_code"]
    ].drop_duplicates(["object_id", "master_fund_code"]).copy()
    if active.empty or passive.empty:
        return pd.DataFrame(), {}, {}

    all_codes = sorted(set(active["master_fund_code"].tolist()) | set(passive["master_fund_code"].tolist()))
    stats_df, latest_matrix, stable_matrix, period_matrix, period_weight = build_multi_period_industry_profiles(all_codes)
    if latest_matrix.empty or stable_matrix.empty:
        return pd.DataFrame(), {}, {}

    all_industries = stable_matrix.columns.union(latest_matrix.columns)
    latest_matrix = latest_matrix.reindex(columns=all_industries, fill_value=0.0)
    stable_matrix = stable_matrix.reindex(columns=all_industries, fill_value=0.0)

    active_meta = active.merge(stats_df, on="master_fund_code", how="left")
    passive_meta = passive.merge(stats_df, on="master_fund_code", how="left")

    active_meta = active_meta[active_meta["industry_feature_ready"] == 1].copy()
    passive_meta = passive_meta[passive_meta["industry_feature_ready"] == 1].copy()
    if active_meta.empty or passive_meta.empty:
        return pd.DataFrame(), {}, {}

    active_latest_matrix = latest_matrix.reindex(active_meta["master_fund_code"]).fillna(0.0)
    active_stable_matrix = stable_matrix.reindex(active_meta["master_fund_code"]).fillna(0.0)
    passive_latest_matrix = latest_matrix.reindex(passive_meta["master_fund_code"]).fillna(0.0)
    passive_stable_matrix = stable_matrix.reindex(passive_meta["master_fund_code"]).fillna(0.0)

    passive_profiles = passive_meta[["object_id", "object_label", "object_subgroup"]].drop_duplicates("object_id").copy()
    passive_stable_profile_matrix = passive_meta[["object_id", "master_fund_code"]].merge(
        passive_stable_matrix.reset_index(),
        on="master_fund_code",
        how="left",
    )
    passive_stable_profile_matrix = passive_stable_profile_matrix.groupby("object_id")[all_industries.tolist()].median()
    passive_latest_profile_matrix = passive_meta[["object_id", "master_fund_code"]].merge(
        passive_latest_matrix.reset_index(),
        on="master_fund_code",
        how="left",
    )
    passive_latest_profile_matrix = passive_latest_profile_matrix.groupby("object_id")[all_industries.tolist()].median()
    passive_profiles = passive_profiles.merge(passive_stable_profile_matrix.reset_index(), on="object_id", how="inner")
    if passive_profiles.empty or passive_stable_profile_matrix.empty:
        return pd.DataFrame(), {}, {}

    stable_profile_frame = passive_stable_profile_matrix.reindex(passive_profiles["object_id"]).fillna(0.0)
    latest_profile_frame = passive_latest_profile_matrix.reindex(passive_profiles["object_id"]).fillna(0.0)
    passive_info = passive_profiles[["object_id", "object_label", "object_subgroup"]].reset_index(drop=True)
    stable_top_idx, stable_top_sim, stable_second_sim, stable_sim_gap = compute_similarity_top_matches(
        active_stable_matrix,
        stable_profile_frame,
    )
    latest_top_idx, latest_top_sim, latest_second_sim, latest_sim_gap = compute_similarity_top_matches(
        active_latest_matrix,
        latest_profile_frame,
    )

    active_period_matrix = period_matrix[
        period_matrix.index.get_level_values(0).isin(active_meta["master_fund_code"].tolist())
    ].copy()
    active_period_matrix.index.names = ["master_fund_code", "period_rank"]
    active_period_matrix = active_period_matrix.reindex(columns=all_industries, fill_value=0.0)
    period_top_idx, period_top_sim, period_second_sim, period_sim_gap = compute_similarity_top_matches(
        active_period_matrix,
        stable_profile_frame,
    )
    period_match_df = active_period_matrix.reset_index()[["master_fund_code", "period_rank"]].copy()
    period_match_df["path_object_id"] = passive_info.loc[period_top_idx, "object_id"].values
    period_match_df["path_object_label"] = passive_info.loc[period_top_idx, "object_label"].values
    period_match_df["path_similarity"] = period_top_sim
    period_match_df["path_second_similarity"] = period_second_sim
    period_match_df["path_similarity_gap"] = period_sim_gap
    period_match_df = period_match_df.merge(
        period_weight.rename("period_weight").reset_index(),
        on=["master_fund_code", "period_rank"],
        how="left",
    )

    match_df = active_meta[["master_fund_code", "master_fund_name", "object_label"]].copy()
    match_df["industry_proxy_object_id"] = passive_info.loc[stable_top_idx, "object_id"].values
    match_df["industry_proxy_object_label"] = passive_info.loc[stable_top_idx, "object_label"].values
    match_df["industry_proxy_object_subgroup"] = passive_info.loc[stable_top_idx, "object_subgroup"].values
    match_df["industry_proxy_similarity"] = stable_top_sim
    match_df["industry_proxy_second_similarity"] = stable_second_sim
    match_df["industry_proxy_similarity_gap"] = stable_sim_gap
    match_df["industry_proxy_latest_object_id"] = passive_info.loc[latest_top_idx, "object_id"].values
    match_df["industry_proxy_latest_object_label"] = passive_info.loc[latest_top_idx, "object_label"].values
    match_df["industry_proxy_latest_similarity"] = latest_top_sim
    match_df["industry_proxy_latest_second_similarity"] = latest_second_sim
    match_df["industry_proxy_latest_similarity_gap"] = latest_sim_gap
    match_df["industry_proxy_consistent_flag"] = (
        match_df["industry_proxy_object_id"].map(normalize_key) == match_df["industry_proxy_latest_object_id"].map(normalize_key)
    ).astype(int)
    match_df["industry_proxy_key"] = match_df["industry_proxy_object_id"].map(lambda x: f"active_object::{normalize_key(x)}")
    match_df["industry_proxy_source"] = "active_holding_stable_proxy"
    match_df = match_df.merge(
        active_meta[
            [
                "master_fund_code",
                "latest_portfolio_date",
                "industry_period_count",
                "disclosed_stock_count",
                "disclosed_stock_weight",
                "industry_avg_disclosed_weight",
                "industry_consecutive_similarity",
                "industry_latest_hist_similarity",
                "industry_latest_vs_stable_similarity",
                "industry_style_stability_ratio",
                "industry_style_drift_flag",
            ]
        ],
        on="master_fund_code",
        how="left",
    )
    path_rows = []
    for code, sub in period_match_df.groupby("master_fund_code"):
        sub = sub.sort_values("period_rank", ascending=False).copy()
        path_ids = sub["path_object_id"].map(normalize_key).tolist()
        path_labels = sub["path_object_label"].map(normalize_key).tolist()
        compressed_ids = compress_path(path_ids)
        compressed_labels = compress_path(path_labels)
        transition_count = sum(
            1 for left, right in zip(path_ids, path_ids[1:]) if normalize_key(left) != normalize_key(right)
        )
        reversal_flag = path_has_reversal(path_ids)
        latest_row = sub.sort_values("period_rank").iloc[0]
        latest2_df = sub[sub["period_rank"].isin([1, 2])].sort_values("period_rank")
        latest2_consistent = int(
            len(latest2_df) >= 2
            and normalize_key(latest2_df["path_object_id"].iloc[0]) == normalize_key(latest2_df["path_object_id"].iloc[1])
        )
        dominant_support = sub.groupby(sub["path_object_id"].map(normalize_key))["period_weight"].sum().sort_values(ascending=False)
        dominant_object_id = normalize_key(dominant_support.index[0]) if not dominant_support.empty else ""
        dominant_share = float(dominant_support.iloc[0]) if not dominant_support.empty else np.nan
        stable_object_id = normalize_key(
            match_df.loc[match_df["master_fund_code"] == code, "industry_proxy_object_id"].iloc[0]
        ) if code in match_df["master_fund_code"].values else ""
        latest_object_id = normalize_key(latest_row["path_object_id"])
        stable_support = float(sub.loc[sub["path_object_id"].map(normalize_key) == stable_object_id, "period_weight"].sum()) if stable_object_id else 0.0
        latest_support = float(sub.loc[sub["path_object_id"].map(normalize_key) == latest_object_id, "period_weight"].sum()) if latest_object_id else 0.0
        path_avg_similarity = float(np.average(sub["path_similarity"], weights=sub["period_weight"])) if len(sub) else np.nan
        if reversal_flag == 0 and transition_count == 0:
            coherence_score = 1.00
        elif reversal_flag == 0 and transition_count == 1:
            coherence_score = 0.90
        elif reversal_flag == 0 and transition_count == 2:
            coherence_score = 0.75
        elif reversal_flag == 0:
            coherence_score = 0.60
        else:
            coherence_score = 0.25
        stable_style_flag = int(
            stable_object_id != ""
            and stable_object_id == latest_object_id
            and stable_support >= 0.55
            and reversal_flag == 0
        )
        directed_migration_flag = int(
            stable_object_id != ""
            and latest_object_id != ""
            and stable_object_id != latest_object_id
            and latest2_consistent == 1
            and latest_support >= 0.55
            and reversal_flag == 0
            and safe_float(latest_row["path_similarity"]) >= 0.70
        )
        oscillation_flag = int(
            stable_style_flag == 0
            and directed_migration_flag == 0
            and (
                reversal_flag == 1
                or (transition_count >= 3 and latest2_consistent == 0)
            )
        )
        migration_target_object_id = latest_object_id if directed_migration_flag == 1 else stable_object_id
        migration_target_label = normalize_key(latest_row["path_object_label"]) if directed_migration_flag == 1 else (
            normalize_key(
                match_df.loc[match_df["master_fund_code"] == code, "industry_proxy_object_label"].iloc[0]
            ) if code in match_df["master_fund_code"].values else ""
        )
        migration_target_support = latest_support if directed_migration_flag == 1 else stable_support
        migration_resolution_score = 100.0 * float(
            np.nanmean(
                [
                    path_avg_similarity,
                    migration_target_support,
                    coherence_score,
                    latest_support,
                ]
            )
        )
        path_rows.append(
            {
                "master_fund_code": code,
                "industry_path_object_ids": ">".join(path_ids),
                "industry_path_object_labels": ">".join(path_labels),
                "industry_path_compressed_ids": ">".join(compressed_ids),
                "industry_path_compressed_labels": ">".join(compressed_labels),
                "industry_path_unique_count": len(set([x for x in path_ids if x])),
                "industry_path_transition_count": transition_count,
                "industry_path_reversal_flag": reversal_flag,
                "industry_path_latest_object_id": latest_object_id,
                "industry_path_latest_object_label": normalize_key(latest_row["path_object_label"]),
                "industry_path_latest_similarity": latest_row["path_similarity"],
                "industry_path_latest_gap": latest_row["path_similarity_gap"],
                "industry_path_latest2_consistent_flag": latest2_consistent,
                "industry_path_dominant_object_id": dominant_object_id,
                "industry_path_dominant_share": dominant_share,
                "industry_path_stable_support": stable_support,
                "industry_path_latest_support": latest_support,
                "industry_path_avg_similarity": path_avg_similarity,
                "industry_path_coherence_score": coherence_score,
                "industry_path_stable_style_flag": stable_style_flag,
                "industry_path_directed_migration_flag": directed_migration_flag,
                "industry_path_oscillation_flag": oscillation_flag,
                "industry_migration_proxy_object_id": migration_target_object_id,
                "industry_migration_proxy_object_label": migration_target_label,
                "industry_migration_proxy_key": f"active_object::{migration_target_object_id}" if migration_target_object_id else "",
                "industry_migration_proxy_support": migration_target_support,
                "industry_migration_resolution_score": migration_resolution_score,
                "industry_migration_proxy_eligible": int(
                    directed_migration_flag == 1
                    and migration_target_support >= 0.55
                    and safe_float(latest_row["path_similarity"]) >= 0.70
                    and coherence_score >= 0.75
                ),
            }
        )
    path_df = pd.DataFrame(path_rows)
    match_df = match_df.merge(path_df, on="master_fund_code", how="left")
    consistency_ok = (
        (match_df["industry_proxy_consistent_flag"] == 1)
        | match_df["industry_latest_vs_stable_similarity"].isna()
        | (match_df["industry_latest_vs_stable_similarity"] >= min_latest_stable_similarity)
    )
    stability_ok = (
        match_df["industry_style_stability_ratio"].isna()
        | (match_df["industry_style_stability_ratio"] >= min_style_stability)
        | (match_df["industry_proxy_consistent_flag"] == 1)
    )
    strict_gap_ok = (
        match_df["industry_proxy_similarity_gap"].isna()
        | (match_df["industry_proxy_similarity_gap"] >= min_gap)
    )
    relaxed_gap_ok = (
        (match_df["industry_proxy_similarity"] >= 0.80)
        & (match_df["industry_style_stability_ratio"] >= 0.85)
        & (match_df["industry_proxy_similarity_gap"] >= 0.015)
    )
    match_df["industry_proxy_eligible"] = (
        (match_df["industry_proxy_similarity"] >= min_similarity)
        & (strict_gap_ok | relaxed_gap_ok)
        & consistency_ok
        & stability_ok
    ).astype(int)

    proxy_1y: dict[str, pd.Series] = {}
    proxy_3y: dict[str, pd.Series] = {}
    eligible_objects = pd.unique(
        pd.concat(
            [
                match_df.loc[match_df["industry_proxy_eligible"] == 1, "industry_proxy_object_id"],
                match_df.loc[match_df["industry_migration_proxy_eligible"] == 1, "industry_migration_proxy_object_id"],
            ],
            ignore_index=True,
        ).dropna()
    ).tolist()
    passive_group = passive.groupby("object_id")["master_fund_code"].apply(list).to_dict()
    for object_id in eligible_objects:
        codes = passive_group.get(object_id, [])
        key = f"active_object::{normalize_key(object_id)}"
        proxy_1y[key] = aggregate_proxy_return(returns_1y, codes)
        proxy_3y[key] = aggregate_proxy_return(returns_3y, codes)

    return match_df, proxy_1y, proxy_3y


def select_active_proxy_key(row: pd.Series) -> str:
    text = f"{extract_label_tail(row.get('object_label'))} {normalize_key(row.get('benchmark_raw'))}"
    if any(k in text for k in ["半导体", "芯片", "通信", "电子", "TMT"]):
        return "active_theme_semiconductor"
    if any(k in text for k in ["医药", "医疗", "生物", "创新药"]):
        return "active_theme_pharma"
    if any(k in text for k in ["白酒", "消费", "食品饮料", "酒"]):
        return "active_theme_consumer"
    if any(k in text for k in ["新能源", "光伏", "电池", "电力", "新材料", "有色", "小金属", "稀有金属", "高端装备", "机器人"]):
        return "active_theme_new_energy"
    if any(k in text for k in ["银行", "金融", "红利", "价值", "高股息", "央企", "国企红利"]):
        return "active_theme_value_finance"
    return ""


def select_specialized_benchmark_proxy(
    row: pd.Series,
    broad_proxy_1y: dict[str, pd.Series],
    broad_proxy_3y: dict[str, pd.Series],
    specialized_proxy_1y: dict[str, pd.Series],
    specialized_proxy_3y: dict[str, pd.Series],
    active_holding_match: dict[str, dict],
    active_holding_proxy_1y: dict[str, pd.Series],
    active_holding_proxy_3y: dict[str, pd.Series],
) -> tuple[pd.Series, pd.Series, str, str]:
    family = normalize_key(row.get("object_family"))
    label_tail = extract_label_tail(row.get("object_label"))
    weights, weight_source = normalized_benchmark_weights(row)
    broad_1y = weighted_proxy_series(weights, broad_proxy_1y)
    broad_3y = weighted_proxy_series(weights, broad_proxy_3y)
    specialized_1y = pd.Series(dtype=float)
    specialized_3y = pd.Series(dtype=float)
    specialized_key = ""
    specialized_source = ""

    if family == "主动权益":
        code = normalize_key(row.get("master_fund_code"))
        match = active_holding_match.get(code, {})
        if int(match.get("industry_migration_proxy_eligible", 0)) == 1:
            specialized_key = normalize_key(match.get("industry_migration_proxy_key"))
            specialized_source = "active_holding_migration_proxy"
            specialized_1y = active_holding_proxy_1y.get(specialized_key, pd.Series(dtype=float))
            specialized_3y = active_holding_proxy_3y.get(specialized_key, pd.Series(dtype=float))
        elif int(match.get("industry_proxy_eligible", 0)) == 1:
            specialized_key = normalize_key(match.get("industry_proxy_key"))
            specialized_source = "active_holding_stable_proxy"
            specialized_1y = active_holding_proxy_1y.get(specialized_key, pd.Series(dtype=float))
            specialized_3y = active_holding_proxy_3y.get(specialized_key, pd.Series(dtype=float))
        if specialized_key == "":
            active_key = select_active_proxy_key(row)
            if active_key in specialized_proxy_1y or active_key in specialized_proxy_3y:
                specialized_key = active_key
                specialized_source = "active_label_proxy"
    elif family == "QDII":
        candidate_keys = []
        if label_tail:
            candidate_keys.append(f"qdii_tail::{label_tail}")
            if "_" in label_tail:
                candidate_keys.append(f"qdii_region::{label_tail.split('_', 1)[0]}")
        if "全球债" in label_tail:
            candidate_keys.append("qdii_bond::global")
        if "亚洲美元债" in label_tail:
            candidate_keys.append("qdii_bond::asia_usd")
        if "新兴市场美元债" in label_tail:
            candidate_keys.append("qdii_bond::em_usd")
        elif "美元债" in label_tail:
            candidate_keys.append("qdii_bond::usd")
        for key in candidate_keys:
            if key in specialized_proxy_1y or key in specialized_proxy_3y:
                specialized_key = key
                specialized_source = "qdii_label_proxy" if key.startswith("qdii_tail::") else "qdii_region_proxy"
                break
    elif family == "FOF":
        key = f"fof_label::{label_tail}"
        if key in specialized_proxy_1y or key in specialized_proxy_3y:
            specialized_key = key
            specialized_source = "fof_label_proxy"

    if specialized_key and specialized_1y.empty and specialized_3y.empty:
        specialized_1y = specialized_proxy_1y.get(specialized_key, pd.Series(dtype=float))
        specialized_3y = specialized_proxy_3y.get(specialized_key, pd.Series(dtype=float))

    if not specialized_1y.empty or not specialized_3y.empty:
        final_1y = blend_return_series(specialized_1y, broad_1y, 0.70)
        final_3y = blend_return_series(specialized_3y, broad_3y, 0.70)
        final_source = f"{specialized_source}+{weight_source}" if weight_source else specialized_source
        return final_1y, final_3y, final_source, specialized_key

    final_source = "broad_proxy_parsed" if weight_source == "parsed" else "broad_proxy_family_default"
    return broad_1y, broad_3y, final_source, ""


def fallback_benchmark_weights(row: pd.Series) -> dict[str, float]:
    family = normalize_key(row.get("object_family"))
    subgroup = normalize_key(row.get("object_subgroup"))
    label = normalize_key(row.get("object_label"))
    if family == "被动权益":
        if subgroup == "债券指数":
            return {"bond": 1.0}
        if subgroup == "同业存单指数":
            return {"cash": 1.0}
        return {"domestic_equity": 1.0}
    if family == "主动权益":
        return {"domestic_equity": 1.0}
    if family == "债券类":
        return {"bond": 1.0}
    if family == "固收+":
        return {"domestic_equity": 0.20, "bond": 0.75, "cash": 0.05}
    if family == "QDII":
        if subgroup == "海外债/美元债" or "债" in label:
            return {"bond": 1.0}
        return {"overseas_equity": 1.0}
    if family == "FOF":
        return {"domestic_equity": 0.25, "bond": 0.55, "overseas_equity": 0.15, "cash": 0.05}
    if family == "商品":
        return {"commodity": 1.0}
    if family == "现金管理":
        return {"cash": 1.0}
    return {"domestic_equity": 0.5, "bond": 0.5}


def normalized_benchmark_weights(row: pd.Series) -> tuple[dict[str, float], str]:
    def nonnegative_weight(value) -> float:
        x = safe_float(value)
        return x if pd.notna(x) and x > 0 else 0.0

    weights = {
        "domestic_equity": nonnegative_weight(row.get("bench_domestic_equity_weight")),
        "overseas_equity": nonnegative_weight(row.get("bench_overseas_equity_weight")),
        "bond": nonnegative_weight(row.get("bench_bond_weight")),
        "commodity": nonnegative_weight(row.get("bench_commodity_weight")),
        "cash": nonnegative_weight(row.get("bench_cash_weight")),
    }
    total = sum(weights.values())
    if total > 0:
        return {k: v / total for k, v in weights.items() if v > 0}, "parsed"
    fallback = fallback_benchmark_weights(row)
    fallback_total = sum(fallback.values())
    return ({k: v / fallback_total for k, v in fallback.items() if v > 0} if fallback_total > 0 else {}), "family_default"


def weighted_proxy_series(weights: dict[str, float], proxy_returns: dict[str, pd.Series]) -> pd.Series:
    usable = {k: proxy_returns.get(k, pd.Series(dtype=float)) for k, w in weights.items() if w > 0 and not proxy_returns.get(k, pd.Series(dtype=float)).empty}
    if not usable:
        return pd.Series(dtype=float)
    frame = pd.concat(usable, axis=1).sort_index()
    numer = pd.Series(0.0, index=frame.index)
    denom = pd.Series(0.0, index=frame.index)
    for key, series in usable.items():
        weight = weights[key]
        valid = frame[key].notna().astype(float)
        numer = numer.add(frame[key].fillna(0.0) * weight, fill_value=0.0)
        denom = denom.add(valid * weight, fill_value=0.0)
    return numer.divide(denom.replace(0.0, np.nan)).dropna()


def compute_aum_estimate(nav_latest: pd.DataFrame, share_latest: pd.DataFrame) -> pd.DataFrame:
    nav = nav_latest.copy()
    share = share_latest.copy()
    if nav.empty and share.empty:
        return pd.DataFrame(columns=["ts_code", "aum_est", "aum_source", "aum_share_proxy"])
    if not nav.empty:
        nav["unit_nav"] = nav["unit_nav"].map(safe_float)
        nav["total_netasset"] = nav["total_netasset"].map(safe_float)
    if not share.empty:
        share["fd_share"] = share["fd_share"].map(safe_float)
    merged = nav.merge(share[["ts_code", "trade_date", "fd_share"]], on="ts_code", how="outer")
    merged["aum_share_proxy"] = merged["fd_share"] * merged["unit_nav"] * 10000.0
    merged["aum_est"] = merged["total_netasset"]
    merged.loc[merged["aum_est"].isna(), "aum_est"] = merged.loc[merged["aum_est"].isna(), "aum_share_proxy"]
    merged["aum_source"] = np.where(
        merged["total_netasset"].notna(),
        "fund_nav_total_netasset",
        np.where(merged["aum_share_proxy"].notna(), "fund_share_x_unit_nav", "missing"),
    )
    return merged[["ts_code", "aum_est", "aum_source", "aum_share_proxy"]].copy()


def ramp_score(value: float, low_bad: float, low_good: float, high_good: float | None = None, high_bad: float | None = None) -> float:
    x = safe_float(value)
    if pd.isna(x):
        return 50.0
    if high_good is None or high_bad is None:
        if x <= low_bad:
            return 20.0
        if x >= low_good:
            return 100.0
        return 20.0 + (x - low_bad) / max(low_good - low_bad, 1e-9) * 80.0
    if x <= low_bad:
        return 20.0
    if x < low_good:
        return 20.0 + (x - low_bad) / max(low_good - low_bad, 1e-9) * 80.0
    if x <= high_good:
        return 100.0
    if x < high_bad:
        return 100.0 - (x - high_good) / max(high_bad - high_good, 1e-9) * 45.0
    return 55.0


def aum_piecewise_score(aum_value: float, family: str, subgroup: str) -> float:
    aum_yi = safe_float(aum_value) / 1e8 if pd.notna(safe_float(aum_value)) else np.nan
    family = normalize_key(family)
    subgroup = normalize_key(subgroup)
    if family == "主动权益":
        return ramp_score(aum_yi, 2.0, 8.0, 40.0, 120.0)
    if family == "固收+":
        return ramp_score(aum_yi, 3.0, 10.0, 80.0, 220.0)
    if family == "QDII":
        return ramp_score(aum_yi, 2.0, 8.0, 60.0, 180.0)
    if family == "FOF":
        return ramp_score(aum_yi, 2.0, 10.0, 80.0, 220.0)
    if family == "商品":
        return ramp_score(aum_yi, 2.0, 6.0, 25.0, 80.0)
    if family == "债券类":
        return ramp_score(aum_yi, 3.0, 15.0, 120.0, 350.0)
    if family == "现金管理":
        return ramp_score(aum_yi, 10.0, 50.0)
    if family == "被动权益":
        if subgroup == "债券指数":
            return ramp_score(aum_yi, 3.0, 15.0)
        if subgroup == "同业存单指数":
            return ramp_score(aum_yi, 8.0, 30.0)
        return ramp_score(aum_yi, 3.0, 12.0)
    return ramp_score(aum_yi, 3.0, 10.0, 50.0, 150.0)


def style_drift_penalty(
    stability_ratio: float,
    drift_watch_flag: float,
    family: str,
    industry_style_stability_ratio: float = np.nan,
    industry_latest_vs_stable_similarity: float = np.nan,
    industry_proxy_consistent_flag: float = np.nan,
    industry_style_drift_flag: float = np.nan,
    industry_migration_resolution_score: float = np.nan,
    industry_path_directed_migration_flag: float = np.nan,
    industry_path_oscillation_flag: float = np.nan,
) -> float:
    family = normalize_key(family)
    overlap = safe_float(stability_ratio)
    if family not in {"主动权益", "固收+", "QDII", "FOF"}:
        return 0.0
    penalty = 0.0
    if pd.isna(overlap):
        penalty = 4.0
    elif overlap >= 0.75:
        penalty = 0.0
    elif overlap >= 0.60:
        penalty = 3.0
    elif overlap >= 0.45:
        penalty = 7.0
    elif overlap >= 0.30:
        penalty = 12.0
    else:
        penalty = 18.0
    if safe_float(drift_watch_flag) == 1:
        penalty += 8.0
    if family == "主动权益":
        industry_stability = safe_float(industry_style_stability_ratio)
        latest_vs_stable = safe_float(industry_latest_vs_stable_similarity)
        proxy_consistent = safe_float(industry_proxy_consistent_flag)
        industry_drift = safe_float(industry_style_drift_flag)

        if pd.isna(industry_stability):
            penalty += 2.0
        elif industry_stability >= 0.82:
            penalty += 0.0
        elif industry_stability >= 0.72:
            penalty += 2.0
        elif industry_stability >= 0.62:
            penalty += 5.0
        elif industry_stability >= 0.52:
            penalty += 8.0
        else:
            penalty += 12.0

        if pd.notna(latest_vs_stable):
            if latest_vs_stable < 0.55:
                penalty += 6.0
            elif latest_vs_stable < 0.65:
                penalty += 3.0

        if pd.notna(proxy_consistent) and proxy_consistent == 0:
            penalty += 2.0
        if pd.notna(industry_drift) and industry_drift == 1:
            penalty += 4.0
        migration_score = safe_float(industry_migration_resolution_score)
        directed_flag = safe_float(industry_path_directed_migration_flag)
        oscillation_flag = safe_float(industry_path_oscillation_flag)
        if pd.notna(migration_score):
            if migration_score >= 85:
                penalty -= 2.0
            elif migration_score < 65:
                penalty += 2.0
        if pd.notna(directed_flag) and directed_flag == 1:
            penalty -= 2.0
        if pd.notna(oscillation_flag) and oscillation_flag == 1:
            penalty += 4.0
        penalty = max(penalty, 0.0)
        return min(penalty, 30.0)
    return min(penalty * 0.8, 18.0)


def score_template_variant(row: pd.Series) -> str:
    family = normalize_key(row.get("object_family"))
    risk = normalize_key(row.get("risk_source_tag"))
    strategy = normalize_key(row.get("strategy_tag"))
    theme = normalize_key(row.get("theme_tag"))
    if family == "现金管理" or risk in {"现金管理", "同业存单"}:
        return "cash_like_stability_v1"
    if family == "债券类":
        if risk in {"短久期", "中短久期"}:
            return "bond_short_duration_v1"
        if risk == "信用债":
            return "bond_credit_conservative_v1"
        if risk in {"利率债", "政策金融债"}:
            return "bond_rate_duration_v1"
        return "bond_core_pure_v1"
    if family == "固收+":
        if risk in {"可转债增强", "中权益固收+", "平衡固收+"}:
            return "fixed_income_plus_high_beta_v1"
        if risk in {"超低权益固收+", "低权益固收+", "二级债增强"}:
            return "fixed_income_plus_low_beta_v1"
        return "fixed_income_plus_balanced_v1"
    if family == "主动权益":
        if strategy == "量化主动":
            return "active_equity_quant_theme_v1"
        if risk == "主动权益轮动" or theme == "板块轮动":
            return "active_equity_rotation_v1"
        return "active_equity_theme_peer_v1"
    if family == "被动权益":
        if strategy == "指数增强":
            return "passive_index_enhanced_v1"
        if strategy in {"行业指数", "主题指数", "Smart Beta"}:
            return "passive_thematic_beta_v1"
        return "passive_broad_beta_v1"
    if family == "QDII":
        if risk == "海外债":
            return "qdii_overseas_bond_v1"
        if risk in {"海外REITs", "商品/REITs"}:
            return "qdii_real_asset_v1"
        return "qdii_overseas_equity_v1"
    if family == "FOF":
        if strategy == "目标日期FOF":
            return "fof_target_date_v1"
        if strategy == "目标风险FOF":
            return "fof_target_risk_v1"
        return "fof_allocation_v1"
    if family == "商品":
        return "commodity_tool_v1"
    return f"{family or 'unknown'}_default_v1"


def selection_template_reason(row: pd.Series) -> str:
    risk = normalize_key(row.get("risk_source_tag")) or "未标注风险来源"
    strategy = normalize_key(row.get("strategy_tag")) or "未标注策略"
    theme = normalize_key(row.get("theme_tag")) or "无明确主题"
    variant = normalize_key(row.get("score_template_variant"))
    return f"{risk}/{strategy}/{theme} 使用 {variant} 模板，在同对象组内比较"


def weighted_sum(sub: pd.DataFrame, weights: dict[str, float], default: float = 50.0) -> pd.Series:
    score = pd.Series(0.0, index=sub.index, dtype=float)
    total = 0.0
    for column, weight in weights.items():
        if column not in sub.columns:
            continue
        score += pd.to_numeric(sub[column], errors="coerce").fillna(default) * float(weight)
        total += float(weight)
    if total <= 0:
        return pd.Series(default, index=sub.index, dtype=float)
    return score / total


def blend_dimension(primary: pd.Series, secondary: pd.Series, primary_weight: float) -> pd.Series:
    primary = pd.to_numeric(primary, errors="coerce")
    secondary = pd.to_numeric(secondary, errors="coerce")
    out = pd.Series(50.0, index=primary.index, dtype=float)
    both = primary.notna() & secondary.notna()
    out.loc[both] = primary.loc[both] * primary_weight + secondary.loc[both] * (1.0 - primary_weight)
    primary_only = primary.notna() & ~secondary.notna()
    secondary_only = secondary.notna() & ~primary.notna()
    out.loc[primary_only] = primary.loc[primary_only]
    out.loc[secondary_only] = secondary.loc[secondary_only]
    return out


def active_manager_1y_weight(tenure_months: float) -> float:
    tenure = safe_float(tenure_months)
    if pd.isna(tenure):
        return 0.70
    if tenure < 12:
        return 1.00
    if tenure < 24:
        return 0.80
    if tenure < 36:
        return 0.65
    return 0.50


def active_residual_alpha_reliability(row: pd.Series) -> float:
    obs1 = safe_float(row.get("obs_count_1y", np.nan))
    obs3 = safe_float(row.get("obs_count_3y", np.nan))
    reliability = 0.60
    if pd.notna(obs1) and obs1 >= 40:
        reliability = 0.72
    if pd.notna(obs3) and obs3 >= 80:
        reliability = 0.84
    if pd.notna(obs3) and obs3 >= 120:
        reliability = 0.92
    return reliability


def active_short_tenure_penalty(tenure_months: float) -> float:
    tenure = safe_float(tenure_months)
    if pd.isna(tenure):
        return 4.0
    if tenure < 6:
        return 8.0
    if tenure < 12:
        return 4.0
    return 0.0


def family_tiebreak_config(family: str) -> dict:
    family = normalize_key(family)
    configs = {
        "被动权益": {
            "weights": {
                "benchmark_relative_score": 0.20,
                "fee_score": 0.25,
                "aum_piecewise_score": 0.20,
                "history_score": 0.15,
                "group_fit_score": 0.10,
                "style_stability_score": 0.10,
            },
            "threshold": 12.0,
            "min_wins": 3,
        },
        "QDII": {
            "weights": {
                "relative_performance_score": 0.30,
                "drawdown_score": 0.20,
                "manager_score": 0.15,
                "aum_piecewise_score": 0.15,
                "fee_score": 0.10,
                "history_score": 0.05,
                "style_stability_score": 0.05,
            },
            "threshold": 12.0,
            "min_wins": 2,
        },
        "FOF": {
            "weights": {
                "relative_performance_score": 0.30,
                "drawdown_score": 0.20,
                "manager_score": 0.20,
                "aum_piecewise_score": 0.15,
                "fee_score": 0.10,
                "history_score": 0.05,
            },
            "threshold": 10.0,
            "min_wins": 4,
        },
    }
    return configs.get(family, {})


def build_object_members():
    core = read_csv(R1_CORE)
    passive_group = read_csv(R2_A_GROUP)
    active_cluster = read_csv(R2_B_CLUSTER)
    active_summary = read_csv(R2_B_SUMMARY)
    bond_group = read_csv(R2_C_GROUP)
    extra_group = read_csv(R2_D_GROUP)
    formal = read_csv(R2_FORMAL)
    formal = ensure_columns(formal, TAG_OUTPUT_COLUMNS)
    formal_tags = formal[["master_fund_code"] + TAG_OUTPUT_COLUMNS].drop_duplicates("master_fund_code").copy()

    core_min = core[
        [
            "master_fund_id",
            "master_fund_code",
            "master_fund_name",
            "manager_name",
            "history_months",
            "data_complete_flag",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "classification_status",
            "r1_classification_status",
        ]
    ].copy()

    passive_rows = []
    for _, row in passive_group.iterrows():
        codes = [normalize_key(x) for x in str(row["member_fund_codes"]).split(";") if normalize_key(x)]
        for code in codes:
            passive_rows.append(
                {
                    "object_id": normalize_key(row["cluster_object_id"]),
                    "object_label": normalize_key(row["index_proxy_name"]),
                    "object_family": "被动权益",
                    "object_subgroup": normalize_key(row["passive_subpool"]),
                    "object_method": "同指数归并",
                    "object_type": "same_index_object",
                    "master_fund_code": code,
                }
            )
    passive_df = pd.DataFrame(passive_rows).merge(core_min, on="master_fund_code", how="left")

    active_df = active_cluster[active_cluster["feature_ready_flag"] == 1].copy()
    if "object_label" not in active_df.columns and "cluster_name" not in active_df.columns and "active_object_label" not in active_df.columns:
        active_df = active_df.merge(active_summary[["cluster_id", "cluster_name"]], on="cluster_id", how="left")
    active_audit_columns = [
        "active_theme_type",
        "active_theme_confidence",
        "active_theme_top_industries",
        "active_sector_name",
        "active_sector_weight",
        "active_top_sectors",
        "active_sector_weights",
        "active_subtheme_name",
    ]
    for column in ["active_object_id", "active_object_label", "strategy_subgroup", "parent_cluster_id", "parent_cluster_name"] + active_audit_columns:
        if column not in active_df.columns:
            active_df[column] = ""
    label_candidates = [
        column
        for column in ["active_object_label", "object_label", "cluster_name", "cluster_name_x", "cluster_name_y"]
        if column in active_df.columns
    ]
    if not label_candidates:
        raise ValueError("R2_B active cluster input missing cluster label columns")
    active_df["cluster_id"] = active_df["cluster_id"].map(normalize_key)
    active_df["active_object_id"] = (
        active_df["active_object_id"]
        .replace("", np.nan)
        .fillna(active_df["cluster_id"])
        .map(normalize_key)
    )
    active_df["object_label"] = (
        active_df[label_candidates]
        .replace("", np.nan)
        .bfill(axis=1)
        .iloc[:, 0]
        .fillna(active_df["active_object_id"])
        .map(normalize_key)
    )
    active_df["strategy_subgroup"] = active_df["strategy_subgroup"].fillna("").map(normalize_key)
    active_df["parent_cluster_id"] = (
        active_df["parent_cluster_id"]
        .replace("", np.nan)
        .fillna(active_df["cluster_id"])
        .map(normalize_key)
    )
    parent_label_candidates = [column for column in ["parent_cluster_name", "cluster_name", "cluster_name_x", "cluster_name_y"] if column in active_df.columns]
    active_df["parent_cluster_name"] = (
        active_df[parent_label_candidates]
        .replace("", np.nan)
        .bfill(axis=1)
        .iloc[:, 0]
        .fillna(active_df["parent_cluster_id"])
        .map(normalize_key)
    )
    active_df["object_id"] = active_df["active_object_id"]
    active_df["object_family"] = "主动权益"
    active_df["object_subgroup"] = np.where(
        active_df["strategy_subgroup"] != "",
        active_df["strategy_subgroup"],
        active_df["r1_hard_class_lv2"].map(normalize_key),
    )
    active_df["object_method"] = np.where(
        active_df["strategy_subgroup"] != "",
        "申万行业板块映射+量化关键词切片",
        "申万行业板块映射",
    )
    active_df["object_type"] = np.where(
        active_df["strategy_subgroup"] != "",
        "subcluster_object",
        "cluster_object",
    )
    active_df = active_df[
        [
            "object_id",
            "object_label",
            "object_family",
            "object_subgroup",
            "object_method",
            "object_type",
            "strategy_subgroup",
            "parent_cluster_id",
            "parent_cluster_name",
            "master_fund_code",
            "master_fund_id",
            "master_fund_name",
            "manager_name",
            "history_months",
            "data_complete_flag",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "classification_status",
            "r1_classification_status",
            "distance_to_centroid",
            "active_theme_type",
            "active_theme_confidence",
            "active_theme_top_industries",
            "active_sector_name",
            "active_sector_weight",
            "active_top_sectors",
            "active_sector_weights",
            "active_subtheme_name",
        ]
    ].copy()

    bond_df = bond_group.copy()
    bond_df["object_id"] = bond_df["rule_group"].map(normalize_key)
    bond_df["object_label"] = bond_df["rule_group"].map(normalize_key)
    bond_df["object_family"] = bond_df["r1_hard_class_lv1"].map(normalize_key)
    bond_df["object_subgroup"] = bond_df["r1_hard_class_lv2"].map(normalize_key)
    bond_df["object_method"] = "规则分组"
    bond_df["object_type"] = "rule_group_object"
    bond_df = bond_df[
        [
            "object_id",
            "object_label",
            "object_family",
            "object_subgroup",
            "object_method",
            "object_type",
            "master_fund_code",
            "master_fund_id",
            "master_fund_name",
            "manager_name",
            "history_months",
            "data_complete_flag",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "classification_status",
            "r1_classification_status",
        ]
    ].copy()

    extra_df = extra_group[extra_group["r1_hard_class_lv1"] != "现金管理"].copy()
    extra_df["object_id"] = extra_df["rule_group"].map(normalize_key)
    extra_df["object_label"] = extra_df["rule_group"].map(normalize_key)
    extra_df["object_family"] = extra_df["r1_hard_class_lv1"].map(normalize_key)
    extra_df["object_subgroup"] = extra_df["r1_hard_class_lv2"].map(normalize_key)
    extra_df["object_method"] = "规则分组"
    extra_df["object_type"] = "rule_group_object"
    extra_df = extra_df[
        [
            "object_id",
            "object_label",
            "object_family",
            "object_subgroup",
            "object_method",
            "object_type",
            "master_fund_code",
            "master_fund_id",
            "master_fund_name",
            "manager_name",
            "history_months",
            "data_complete_flag",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "classification_status",
            "r1_classification_status",
        ]
    ].copy()

    members = pd.concat([passive_df, active_df, bond_df, extra_df], ignore_index=True, sort=False)
    members = members.merge(formal_tags, on="master_fund_code", how="left")
    members["object_id"] = members["object_id"].map(normalize_key)
    members["master_fund_code"] = members["master_fund_code"].map(normalize_key)
    members["object_family"] = members["object_family"].map(normalize_key)
    members["object_label"] = members["object_label"].map(normalize_key)
    members["object_subgroup"] = members["object_subgroup"].map(normalize_key)
    for column in TAG_OUTPUT_COLUMNS:
        members[column] = members[column].fillna("").map(normalize_key)
    if "strategy_subgroup" in members.columns:
        members["strategy_subgroup"] = members["strategy_subgroup"].fillna("").map(normalize_key)
    if "parent_cluster_id" in members.columns:
        members["parent_cluster_id"] = members["parent_cluster_id"].fillna("").map(normalize_key)
    if "parent_cluster_name" in members.columns:
        members["parent_cluster_name"] = members["parent_cluster_name"].fillna("").map(normalize_key)
    members["history_months"] = members["history_months"].map(safe_float)
    if "distance_to_centroid" not in members.columns:
        members["distance_to_centroid"] = np.nan
    members["distance_to_centroid"] = pd.to_numeric(members["distance_to_centroid"], errors="coerce")
    members = members.drop_duplicates(["object_id", "master_fund_code"]).copy()
    members["member_count"] = members.groupby("object_id")["master_fund_code"].transform("count")

    pending_active = formal[
        (formal["r1_hard_class_lv1"] == "主动权益")
        & (formal["feature_ready_flag"] == 0)
    ].copy()
    pending_active["object_id"] = ""
    pending_active["object_label"] = "主动权益/pending"
    pending_active["object_family"] = "主动权益"
    pending_active["object_subgroup"] = pending_active["r1_hard_class_lv2"].map(normalize_key)
    pending_active["strategy_subgroup"] = ""
    pending_active["parent_cluster_id"] = ""
    pending_active["parent_cluster_name"] = ""
    pending_active["low_confidence_reason"] = "最新股票持仓覆盖不足，未进入正式主动权益聚类"
    pending_active = pending_active[
        [
            "object_id",
            "object_label",
            "master_fund_code",
            "master_fund_name",
            "object_family",
            "object_subgroup",
            "strategy_subgroup",
            "parent_cluster_id",
            "parent_cluster_name",
            "risk_source_tag",
            "strategy_tag",
            "theme_tag",
            "tag_confidence",
            "tag_source",
            "tag_review_tier",
            "tag_review_priority",
            "tag_review_action",
            "tag_evidence_summary",
            "tag_review_reason",
            "primary_method",
            "feature_ready_flag",
            "low_confidence_reason",
        ]
    ].copy()

    return members, pending_active


def build_r3_outputs(members: pd.DataFrame, pending_active: pd.DataFrame, returns_1y: pd.DataFrame, returns_3y: pd.DataFrame):
    detail_rows = []
    summary_rows = []

    for object_id, sub in members.groupby("object_id"):
        codes = [code for code in sub["master_fund_code"].tolist() if code in returns_3y.columns]
        group_ret_3y = returns_3y[codes].dropna(how="all", axis=1) if codes else pd.DataFrame()
        group_ret_1y = returns_1y[codes].dropna(how="all", axis=1) if codes else pd.DataFrame()

        within_corr_1y = upper_triangle_mean(group_ret_1y.corr()) if group_ret_1y.shape[1] >= 2 else np.nan
        within_corr_3y = upper_triangle_mean(group_ret_3y.corr()) if group_ret_3y.shape[1] >= 2 else np.nan
        drift_watch_flag = int(
            pd.notna(within_corr_1y) and pd.notna(within_corr_3y) and (within_corr_1y - within_corr_3y) <= -0.08
        )

        group_mean_1y = group_ret_1y.mean(axis=1) if not group_ret_1y.empty else pd.Series(dtype=float)
        group_mean_3y = group_ret_3y.mean(axis=1) if not group_ret_3y.empty else pd.Series(dtype=float)

        sub = sub.copy()
        sub["corr_to_group_1y"] = np.nan
        sub["corr_to_group_3y"] = np.nan
        sub["te_to_group_1y"] = np.nan
        sub["te_to_group_3y"] = np.nan
        sub["max_drawdown_1y"] = np.nan
        sub["max_drawdown_3y"] = np.nan

        for idx, row in sub.iterrows():
            code = row["master_fund_code"]
            if code in group_ret_1y.columns:
                ret = group_ret_1y[code].dropna()
                others = group_ret_1y.drop(columns=[code], errors="ignore")
                bench = others.mean(axis=1).dropna() if not others.empty else group_mean_1y.dropna()
                aligned = pd.concat([ret, bench], axis=1, join="inner").dropna()
                if aligned.shape[0] >= 20:
                    sub.loc[idx, "corr_to_group_1y"] = aligned.iloc[:, 0].corr(aligned.iloc[:, 1])
                    sub.loc[idx, "te_to_group_1y"] = float((aligned.iloc[:, 0] - aligned.iloc[:, 1]).std(ddof=0) * np.sqrt(52.0))
                sub.loc[idx, "max_drawdown_1y"] = trailing_52w_max_drawdown(ret)
            if code in group_ret_3y.columns:
                ret = group_ret_3y[code].dropna()
                others = group_ret_3y.drop(columns=[code], errors="ignore")
                bench = others.mean(axis=1).dropna() if not others.empty else group_mean_3y.dropna()
                aligned = pd.concat([ret, bench], axis=1, join="inner").dropna()
                if aligned.shape[0] >= 20:
                    sub.loc[idx, "corr_to_group_3y"] = aligned.iloc[:, 0].corr(aligned.iloc[:, 1])
                    sub.loc[idx, "te_to_group_3y"] = float((aligned.iloc[:, 0] - aligned.iloc[:, 1]).std(ddof=0) * np.sqrt(52.0))
                sub.loc[idx, "max_drawdown_3y"] = trailing_52w_max_drawdown(ret)

        corr1_score = rank_score(sub["corr_to_group_1y"], True)
        corr3_score = rank_score(sub["corr_to_group_3y"], True)
        te1_score = rank_score(sub["te_to_group_1y"], False)
        te3_score = rank_score(sub["te_to_group_3y"], False)
        history_score = rank_score(sub["history_months"], True)
        dist_score = rank_score(sub["distance_to_centroid"], False) if "distance_to_centroid" in sub.columns else pd.Series(np.nan, index=sub.index)

        if normalize_key(sub["object_family"].iloc[0]) == "被动权益":
            sub["representative_score"] = (
                corr1_score.fillna(50) * 0.35
                + corr3_score.fillna(50) * 0.25
                + te1_score.fillna(50) * 0.20
                + history_score.fillna(50) * 0.20
            )
        elif normalize_key(sub["object_family"].iloc[0]) == "主动权益":
            sub["representative_score"] = (
                corr1_score.fillna(50) * 0.25
                + corr3_score.fillna(50) * 0.20
                + te1_score.fillna(50) * 0.15
                + te3_score.fillna(50) * 0.10
                + history_score.fillna(50) * 0.10
                + dist_score.fillna(50) * 0.20
            )
        else:
            sub["representative_score"] = (
                corr1_score.fillna(50) * 0.30
                + corr3_score.fillna(50) * 0.25
                + te1_score.fillna(50) * 0.15
                + te3_score.fillna(50) * 0.10
                + history_score.fillna(50) * 0.20
            )

        sub = sub.sort_values(
            ["representative_score", "corr_to_group_1y", "history_months", "master_fund_code"],
            ascending=[False, False, False, True],
        ).copy()
        sub["rank_in_object"] = range(1, len(sub) + 1)

        top1_score = safe_float(sub["representative_score"].iloc[0]) if not sub.empty else np.nan
        top2_score = safe_float(sub["representative_score"].iloc[1]) if len(sub) >= 2 else np.nan
        top_gap = top1_score - top2_score if pd.notna(top1_score) and pd.notna(top2_score) else np.nan

        summary_rows.append(
            {
                "object_id": object_id,
                "object_label": sub["object_label"].iloc[0],
                "object_family": sub["object_family"].iloc[0],
                "object_subgroup": sub["object_subgroup"].iloc[0],
                "object_method": sub["object_method"].iloc[0],
                "risk_source_tag": dominant_text(sub, "risk_source_tag"),
                "strategy_tag": dominant_text(sub, "strategy_tag"),
                "theme_tag": dominant_text(sub, "theme_tag"),
                "tag_confidence": dominant_text(sub, "tag_confidence"),
                "tag_source": dominant_text(sub, "tag_source"),
                "tag_review_tier": dominant_text(sub, "tag_review_tier"),
                "tag_review_priority": dominant_text(sub, "tag_review_priority"),
                "tag_review_action": dominant_text(sub, "tag_review_action"),
                "tag_evidence_summary": dominant_text(sub, "tag_evidence_summary"),
                "tag_review_reason": dominant_text(sub, "tag_review_reason"),
                "member_count": len(sub),
                "return_member_count_1y": int(group_ret_1y.shape[1]),
                "return_member_count_3y": int(group_ret_3y.shape[1]),
                "within_corr_1y": within_corr_1y,
                "within_corr_3y": within_corr_3y,
                "drift_watch_flag": drift_watch_flag,
                "top1_score": top1_score,
                "top2_score": top2_score,
                "top1_top2_gap": top_gap,
            }
        )
        detail_rows.extend(sub.to_dict("records"))

    detail_df = pd.DataFrame(detail_rows)
    summary_df = pd.DataFrame(summary_rows)

    threshold_rows = []
    for family, sub in summary_df.groupby("object_family"):
        valid_1y = sub.loc[sub["member_count"] >= 2, "within_corr_1y"].dropna()
        valid_3y = sub.loc[sub["member_count"] >= 2, "within_corr_3y"].dropna()
        threshold_rows.append(
            {
                "object_family": family,
                "q25_within_corr_1y": float(valid_1y.quantile(0.25)) if not valid_1y.empty else np.nan,
                "q25_within_corr_3y": float(valid_3y.quantile(0.25)) if not valid_3y.empty else np.nan,
                "corr_floor_rule": family_corr_floor(family),
            }
        )
    threshold_df = pd.DataFrame(threshold_rows)
    summary_df = summary_df.merge(threshold_df, on="object_family", how="left")

    def confidence_rule(row: pd.Series) -> str:
        if row["member_count"] <= 1:
            return "single_member_no_backup"
        floor_1y = max(safe_float(row["q25_within_corr_1y"]), family_corr_floor(row["object_family"]))
        floor_3y = max(safe_float(row["q25_within_corr_3y"]), family_corr_floor(row["object_family"]) - 0.05)
        if pd.notna(row["within_corr_1y"]) and row["within_corr_1y"] < floor_1y:
            return "low_similarity"
        if pd.notna(row["within_corr_3y"]) and row["within_corr_3y"] < floor_3y:
            return "low_similarity"
        if row["drift_watch_flag"] == 1:
            return "drift_watch"
        if pd.notna(row["top1_top2_gap"]) and row["top1_top2_gap"] < 5:
            return "low_gap_keep_top2"
        if pd.notna(row["top1_top2_gap"]) and row["top1_top2_gap"] < 10:
            return "medium_gap"
        return "high_confidence"

    summary_df["confidence_level"] = summary_df.apply(confidence_rule, axis=1)
    detail_df = detail_df.merge(
        summary_df[
            [
                "object_id",
                "confidence_level",
                "within_corr_1y",
                "within_corr_3y",
                "drift_watch_flag",
                "top1_top2_gap",
            ]
        ],
        on="object_id",
        how="left",
    )

    rep_df = detail_df[detail_df["rank_in_object"] == 1].copy()
    rep_df["representative_type"] = "primary"
    backup_rows = []
    low_conf_rows = []

    for object_id, sub in detail_df.groupby("object_id"):
        family = normalize_key(sub["object_family"].iloc[0])
        top1 = sub[sub["rank_in_object"] == 1]
        if top1.empty:
            continue
        rep_code = top1["master_fund_code"].iloc[0]
        rep_name = top1["master_fund_name"].iloc[0]
        rep_corr_floor = family_corr_floor(family)

        rep_ret_1y = returns_1y[rep_code].dropna() if rep_code in returns_1y.columns else pd.Series(dtype=float)
        rep_ret_3y = returns_3y[rep_code].dropna() if rep_code in returns_3y.columns else pd.Series(dtype=float)

        if normalize_key(sub["confidence_level"].iloc[0]) in {"low_similarity", "drift_watch", "single_member_no_backup"}:
            low_conf_rows.append(
                {
                    "object_id": object_id,
                    "object_label": sub["object_label"].iloc[0],
                    "object_family": family,
                    "risk_source_tag": dominant_text(sub, "risk_source_tag"),
                    "strategy_tag": dominant_text(sub, "strategy_tag"),
                    "theme_tag": dominant_text(sub, "theme_tag"),
                    "tag_confidence": dominant_text(sub, "tag_confidence"),
                    "tag_source": dominant_text(sub, "tag_source"),
                    "tag_review_tier": dominant_text(sub, "tag_review_tier"),
                    "tag_review_priority": dominant_text(sub, "tag_review_priority"),
                    "tag_review_action": dominant_text(sub, "tag_review_action"),
                    "tag_evidence_summary": dominant_text(sub, "tag_evidence_summary"),
                    "tag_review_reason": dominant_text(sub, "tag_review_reason"),
                    "master_fund_code": "",
                    "master_fund_name": "",
                    "member_count": len(sub),
                    "confidence_level": sub["confidence_level"].iloc[0],
                    "within_corr_1y": sub["within_corr_1y"].iloc[0],
                    "within_corr_3y": sub["within_corr_3y"].iloc[0],
                    "reason": (
                        "对象组仅有单只基金，暂无正式备份"
                        if sub["confidence_level"].iloc[0] == "single_member_no_backup"
                        else "组内行为相似度不足或近期漂移明显"
                    ),
                }
            )

        for _, row in sub[sub["rank_in_object"] > 1].head(2).iterrows():
            code = row["master_fund_code"]
            corr_rep_1y = np.nan
            corr_rep_3y = np.nan
            te_rep_1y = np.nan
            te_rep_3y = np.nan
            if code in returns_1y.columns and not rep_ret_1y.empty:
                aligned = pd.concat([returns_1y[code], rep_ret_1y], axis=1, join="inner").dropna()
                if aligned.shape[0] >= 20:
                    corr_rep_1y = aligned.iloc[:, 0].corr(aligned.iloc[:, 1])
                    te_rep_1y = float((aligned.iloc[:, 0] - aligned.iloc[:, 1]).std(ddof=0) * np.sqrt(52.0))
            if code in returns_3y.columns and not rep_ret_3y.empty:
                aligned = pd.concat([returns_3y[code], rep_ret_3y], axis=1, join="inner").dropna()
                if aligned.shape[0] >= 20:
                    corr_rep_3y = aligned.iloc[:, 0].corr(aligned.iloc[:, 1])
                    te_rep_3y = float((aligned.iloc[:, 0] - aligned.iloc[:, 1]).std(ddof=0) * np.sqrt(52.0))
            eligible = int(pd.notna(corr_rep_1y) and corr_rep_1y >= rep_corr_floor)
            backup_rows.append(
                {
                    "object_id": object_id,
                    "object_label": row["object_label"],
                    "object_family": family,
                    "risk_source_tag": normalize_key(row.get("risk_source_tag")),
                    "strategy_tag": normalize_key(row.get("strategy_tag")),
                    "theme_tag": normalize_key(row.get("theme_tag")),
                    "tag_confidence": normalize_key(row.get("tag_confidence")),
                    "tag_source": normalize_key(row.get("tag_source")),
                    "tag_review_tier": normalize_key(row.get("tag_review_tier")),
                    "tag_review_priority": normalize_key(row.get("tag_review_priority")),
                    "tag_review_action": normalize_key(row.get("tag_review_action")),
                    "tag_evidence_summary": normalize_key(row.get("tag_evidence_summary")),
                    "tag_review_reason": normalize_key(row.get("tag_review_reason")),
                    "primary_master_fund_code": rep_code,
                    "primary_master_fund_name": rep_name,
                    "backup_rank": int(row["rank_in_object"] - 1),
                    "backup_master_fund_code": code,
                    "backup_master_fund_name": row["master_fund_name"],
                    "corr_to_primary_1y": corr_rep_1y,
                    "corr_to_primary_3y": corr_rep_3y,
                    "te_to_primary_1y": te_rep_1y,
                    "te_to_primary_3y": te_rep_3y,
                    "backup_eligible_flag": eligible,
                    "review_flag": int(eligible == 0 or row["confidence_level"] in {"low_similarity", "drift_watch"}),
                    "backup_reason": "同对象组候选，按 R3 成员验证得分排序",
                }
            )

    if not pending_active.empty:
        pending_low_conf = pending_active.copy()
        pending_low_conf["member_count"] = 1
        pending_low_conf["confidence_level"] = "pending_not_clustered"
        pending_low_conf["within_corr_1y"] = np.nan
        pending_low_conf["within_corr_3y"] = np.nan
        pending_low_conf["reason"] = pending_low_conf["low_confidence_reason"]
        low_conf_rows.extend(
            pending_low_conf[
                [
                    "object_id",
                    "object_label",
                    "object_family",
                    "risk_source_tag",
                    "strategy_tag",
                    "theme_tag",
                    "tag_confidence",
                    "tag_source",
                    "tag_review_tier",
                    "tag_review_priority",
                    "tag_review_action",
                    "tag_evidence_summary",
                    "tag_review_reason",
                    "master_fund_code",
                    "master_fund_name",
                    "member_count",
                    "confidence_level",
                    "within_corr_1y",
                    "within_corr_3y",
                    "reason",
                ]
            ].to_dict("records")
        )

    backup_df = pd.DataFrame(backup_rows)
    low_conf_df = ensure_columns(pd.DataFrame(low_conf_rows), ["master_fund_code", "master_fund_name"]).drop_duplicates()
    return detail_df, summary_df, rep_df, backup_df, low_conf_df, threshold_df


def build_r4_inputs(r3_detail: pd.DataFrame, r3_summary: pd.DataFrame) -> pd.DataFrame:
    core = read_csv(R1_CORE)
    cash = core[core["r1_hard_class_lv1"] == "现金管理"].copy()
    cash["object_id"] = "现金管理/货币基金"
    cash["object_label"] = "现金管理/货币基金"
    cash["object_family"] = "现金管理"
    cash["object_subgroup"] = cash["r1_hard_class_lv2"].map(normalize_key)
    cash["object_method"] = "R4直接评分"
    cash["object_type"] = "family_direct_rank"
    cash["risk_source_tag"] = "现金管理"
    cash["strategy_tag"] = "货币基金"
    cash["theme_tag"] = "现金管理"
    cash["tag_confidence"] = "high"
    cash["tag_source"] = "name_rule"
    cash["tag_review_tier"] = "none"
    cash["tag_review_priority"] = "none"
    cash["tag_review_action"] = ""
    cash["tag_evidence_summary"] = "family=现金管理"
    cash["tag_review_reason"] = ""
    cash["distance_to_centroid"] = np.nan
    cash["corr_to_group_1y"] = np.nan
    cash["corr_to_group_3y"] = np.nan
    cash["te_to_group_1y"] = np.nan
    cash["te_to_group_3y"] = np.nan
    cash["max_drawdown_1y"] = np.nan
    cash["max_drawdown_3y"] = np.nan
    cash["representative_score"] = np.nan
    cash["rank_in_object"] = np.nan
    cash["confidence_level"] = "family_rank_direct"
    cash["within_corr_1y"] = np.nan
    cash["within_corr_3y"] = np.nan
    cash["drift_watch_flag"] = 0
    cash["top1_top2_gap"] = np.nan
    cash = cash[
        [
            "object_id",
            "object_label",
            "object_family",
            "object_subgroup",
            "object_method",
            "object_type",
            "risk_source_tag",
            "strategy_tag",
            "theme_tag",
            "tag_confidence",
            "tag_source",
            "tag_review_tier",
            "tag_review_priority",
            "tag_review_action",
            "tag_evidence_summary",
            "tag_review_reason",
            "master_fund_code",
            "master_fund_id",
            "master_fund_name",
            "manager_name",
            "history_months",
            "data_complete_flag",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "classification_status",
            "r1_classification_status",
            "distance_to_centroid",
            "corr_to_group_1y",
            "corr_to_group_3y",
            "te_to_group_1y",
            "te_to_group_3y",
            "max_drawdown_1y",
            "max_drawdown_3y",
            "representative_score",
            "rank_in_object",
            "confidence_level",
            "within_corr_1y",
            "within_corr_3y",
            "drift_watch_flag",
            "top1_top2_gap",
        ]
    ].copy()

    universe = pd.concat([r3_detail, cash], ignore_index=True, sort=False)
    universe = ensure_columns(universe, TAG_OUTPUT_COLUMNS)
    universe["master_fund_code"] = universe["master_fund_code"].map(normalize_key)
    universe["object_id"] = universe["object_id"].map(normalize_key)
    for column in TAG_OUTPUT_COLUMNS:
        universe[column] = universe[column].fillna("").map(normalize_key)
    universe = universe.drop_duplicates(["object_id", "master_fund_code"]).copy()
    universe["group_size"] = universe.groupby("object_id")["master_fund_code"].transform("count")
    return universe


def build_r4_outputs(universe: pd.DataFrame, returns_1y: pd.DataFrame, returns_3y: pd.DataFrame):
    codes = universe["master_fund_code"].dropna().map(normalize_key).unique().tolist()
    nav_latest = latest_nav_snapshot(codes)
    share_latest = latest_share_snapshot(codes)
    basic = fetch_fund_basic(codes)
    manager = fetch_manager_current(codes)
    holding_stability = fetch_holding_stability(codes)
    r1_features = load_r1_benchmark_features()
    broad_proxy_1y, broad_proxy_3y = build_internal_proxy_returns(universe, returns_1y, returns_3y)
    specialized_proxy_1y, specialized_proxy_3y = build_specialized_proxy_library(
        universe,
        returns_1y,
        returns_3y,
        broad_proxy_1y,
        broad_proxy_3y,
    )
    active_holding_match_df, active_holding_proxy_1y, active_holding_proxy_3y = build_active_holding_proxy_library(
        universe,
        returns_1y,
        returns_3y,
    )
    active_holding_match = (
        active_holding_match_df.set_index("master_fund_code").to_dict("index")
        if not active_holding_match_df.empty
        else {}
    )

    score_date_ts = pd.Timestamp(SCORE_END)
    aum_df = compute_aum_estimate(nav_latest, share_latest)
    basic["fee_total"] = basic["m_fee"].map(safe_float).fillna(0.0) + basic["c_fee"].map(safe_float).fillna(0.0)
    manager["manager_tenure_months"] = manager["current_team_begin_date"].map(lambda x: months_between(x, score_date_ts))

    stats_rows = []
    for code in codes:
        ret1 = returns_1y[code].dropna() if code in returns_1y.columns else pd.Series(dtype=float)
        ret3 = returns_3y[code].dropna() if code in returns_3y.columns else pd.Series(dtype=float)
        stat1 = calc_return_stats(ret1)
        stat3 = calc_return_stats(ret3)
        stats_rows.append(
            {
                "master_fund_code": code,
                "obs_count_1y": stat1["obs_count"],
                "ann_return_1y": stat1["ann_return"],
                "ann_vol_1y": stat1["ann_vol"],
                "sharpe_1y": stat1["sharpe"],
                "max_drawdown_1y_ret": stat1["max_drawdown"],
                "calmar_1y": stat1["calmar"],
                "obs_count_3y": stat3["obs_count"],
                "ann_return_3y": stat3["ann_return"],
                "ann_vol_3y": stat3["ann_vol"],
                "sharpe_3y": stat3["sharpe"],
                "max_drawdown_3y_ret": stat3["max_drawdown"],
                "calmar_3y": stat3["calmar"],
            }
        )
    stats_df = pd.DataFrame(stats_rows)

    code_meta = universe[
        [
            "master_fund_code",
            "object_family",
            "object_subgroup",
            "object_label",
        ]
    ].drop_duplicates(["master_fund_code"]).copy()
    code_meta = code_meta.merge(r1_features, on="master_fund_code", how="left")

    benchmark_rows = []
    for _, row in code_meta.iterrows():
        code = normalize_key(row["master_fund_code"])
        ret1 = returns_1y[code].dropna() if code in returns_1y.columns else pd.Series(dtype=float)
        ret3 = returns_3y[code].dropna() if code in returns_3y.columns else pd.Series(dtype=float)
        weights, weight_source = normalized_benchmark_weights(row)
        holding_match = active_holding_match.get(code, {})
        bench_ret_1y, bench_ret_3y, proxy_source, proxy_key = select_specialized_benchmark_proxy(
            row,
            broad_proxy_1y,
            broad_proxy_3y,
            specialized_proxy_1y,
            specialized_proxy_3y,
            active_holding_match,
            active_holding_proxy_1y,
            active_holding_proxy_3y,
        )
        bench1 = calc_relative_stats(ret1, bench_ret_1y)
        bench3 = calc_relative_stats(ret3, bench_ret_3y)
        benchmark_rows.append(
            {
                "master_fund_code": code,
                "benchmark_raw": normalize_key(row.get("benchmark_raw")),
                "benchmark_weight_source": weight_source,
                "benchmark_proxy_source": proxy_source,
                "benchmark_proxy_key": proxy_key,
                "industry_proxy_object_id": normalize_key(holding_match.get("industry_proxy_object_id")),
                "industry_proxy_object_label": normalize_key(holding_match.get("industry_proxy_object_label")),
                "industry_proxy_object_subgroup": normalize_key(holding_match.get("industry_proxy_object_subgroup")),
                "industry_proxy_similarity": holding_match.get("industry_proxy_similarity", np.nan),
                "industry_proxy_second_similarity": holding_match.get("industry_proxy_second_similarity", np.nan),
                "industry_proxy_similarity_gap": holding_match.get("industry_proxy_similarity_gap", np.nan),
                "industry_proxy_latest_object_id": normalize_key(holding_match.get("industry_proxy_latest_object_id")),
                "industry_proxy_latest_object_label": normalize_key(holding_match.get("industry_proxy_latest_object_label")),
                "industry_proxy_latest_similarity": holding_match.get("industry_proxy_latest_similarity", np.nan),
                "industry_proxy_latest_second_similarity": holding_match.get("industry_proxy_latest_second_similarity", np.nan),
                "industry_proxy_latest_similarity_gap": holding_match.get("industry_proxy_latest_similarity_gap", np.nan),
                "industry_proxy_consistent_flag": holding_match.get("industry_proxy_consistent_flag", np.nan),
                "industry_proxy_key": normalize_key(holding_match.get("industry_proxy_key")),
                "industry_proxy_source": normalize_key(holding_match.get("industry_proxy_source")),
                "industry_proxy_eligible": holding_match.get("industry_proxy_eligible", np.nan),
                "industry_period_count": holding_match.get("industry_period_count", np.nan),
                "industry_avg_disclosed_weight": holding_match.get("industry_avg_disclosed_weight", np.nan),
                "industry_consecutive_similarity": holding_match.get("industry_consecutive_similarity", np.nan),
                "industry_latest_hist_similarity": holding_match.get("industry_latest_hist_similarity", np.nan),
                "industry_latest_vs_stable_similarity": holding_match.get("industry_latest_vs_stable_similarity", np.nan),
                "industry_style_stability_ratio": holding_match.get("industry_style_stability_ratio", np.nan),
                "industry_style_drift_flag": holding_match.get("industry_style_drift_flag", np.nan),
                "industry_path_object_ids": normalize_key(holding_match.get("industry_path_object_ids")),
                "industry_path_object_labels": normalize_key(holding_match.get("industry_path_object_labels")),
                "industry_path_compressed_ids": normalize_key(holding_match.get("industry_path_compressed_ids")),
                "industry_path_compressed_labels": normalize_key(holding_match.get("industry_path_compressed_labels")),
                "industry_path_unique_count": holding_match.get("industry_path_unique_count", np.nan),
                "industry_path_transition_count": holding_match.get("industry_path_transition_count", np.nan),
                "industry_path_reversal_flag": holding_match.get("industry_path_reversal_flag", np.nan),
                "industry_path_latest_object_id": normalize_key(holding_match.get("industry_path_latest_object_id")),
                "industry_path_latest_object_label": normalize_key(holding_match.get("industry_path_latest_object_label")),
                "industry_path_latest_similarity": holding_match.get("industry_path_latest_similarity", np.nan),
                "industry_path_latest_gap": holding_match.get("industry_path_latest_gap", np.nan),
                "industry_path_latest2_consistent_flag": holding_match.get("industry_path_latest2_consistent_flag", np.nan),
                "industry_path_dominant_object_id": normalize_key(holding_match.get("industry_path_dominant_object_id")),
                "industry_path_dominant_share": holding_match.get("industry_path_dominant_share", np.nan),
                "industry_path_stable_support": holding_match.get("industry_path_stable_support", np.nan),
                "industry_path_latest_support": holding_match.get("industry_path_latest_support", np.nan),
                "industry_path_avg_similarity": holding_match.get("industry_path_avg_similarity", np.nan),
                "industry_path_coherence_score": holding_match.get("industry_path_coherence_score", np.nan),
                "industry_path_stable_style_flag": holding_match.get("industry_path_stable_style_flag", np.nan),
                "industry_path_directed_migration_flag": holding_match.get("industry_path_directed_migration_flag", np.nan),
                "industry_path_oscillation_flag": holding_match.get("industry_path_oscillation_flag", np.nan),
                "industry_migration_proxy_object_id": normalize_key(holding_match.get("industry_migration_proxy_object_id")),
                "industry_migration_proxy_object_label": normalize_key(holding_match.get("industry_migration_proxy_object_label")),
                "industry_migration_proxy_key": normalize_key(holding_match.get("industry_migration_proxy_key")),
                "industry_migration_proxy_support": holding_match.get("industry_migration_proxy_support", np.nan),
                "industry_migration_resolution_score": holding_match.get("industry_migration_resolution_score", np.nan),
                "industry_migration_proxy_eligible": holding_match.get("industry_migration_proxy_eligible", np.nan),
                "bench_weight_domestic_equity_used": weights.get("domestic_equity", 0.0),
                "bench_weight_overseas_equity_used": weights.get("overseas_equity", 0.0),
                "bench_weight_bond_used": weights.get("bond", 0.0),
                "bench_weight_commodity_used": weights.get("commodity", 0.0),
                "bench_weight_cash_used": weights.get("cash", 0.0),
                "bench_obs_count_1y": bench1["obs_count"],
                "bench_ann_excess_1y": bench1["ann_excess"],
                "bench_tracking_error_1y": bench1["tracking_error"],
                "bench_info_ratio_1y": bench1["info_ratio"],
                "bench_beat_prob_1y": bench1["beat_prob"],
                "bench_obs_count_3y": bench3["obs_count"],
                "bench_ann_excess_3y": bench3["ann_excess"],
                "bench_tracking_error_3y": bench3["tracking_error"],
                "bench_info_ratio_3y": bench3["info_ratio"],
                "bench_beat_prob_3y": bench3["beat_prob"],
            }
        )
    benchmark_df = pd.DataFrame(benchmark_rows)

    out = universe.merge(stats_df, on="master_fund_code", how="left")
    out = out.merge(aum_df, left_on="master_fund_code", right_on="ts_code", how="left")
    out = out.merge(
        basic[
            [
                "ts_code",
                "official_name",
                "management",
                "custodian",
                "fund_type",
                "invest_type",
                "found_date",
                "issue_amount",
                "fee_total",
                "status",
            ]
        ],
        left_on="master_fund_code",
        right_on="ts_code",
        how="left",
        suffixes=("", "_basic"),
    )
    out = out.merge(
        manager[
            [
                "ts_code",
                "active_manager_count",
                "current_team_begin_date",
                "latest_active_manager_begin_date",
                "manager_tenure_months",
            ]
        ],
        left_on="master_fund_code",
        right_on="ts_code",
        how="left",
        suffixes=("", "_manager"),
    )
    out = out.merge(holding_stability, left_on="master_fund_code", right_on="ts_code", how="left", suffixes=("", "_holding"))
    out = out.merge(benchmark_df, on="master_fund_code", how="left")

    for col in [
        "history_months",
        "corr_to_group_1y",
        "corr_to_group_3y",
        "te_to_group_1y",
        "te_to_group_3y",
        "aum_est",
        "fee_total",
        "manager_tenure_months",
        "sharpe_1y",
        "sharpe_3y",
        "calmar_1y",
        "calmar_3y",
        "ann_return_1y",
        "ann_return_3y",
        "ann_vol_1y",
        "ann_vol_3y",
        "max_drawdown_1y_ret",
        "max_drawdown_3y_ret",
        "holding_overlap_raw",
        "holding_stability_ratio",
        "industry_proxy_similarity",
        "industry_proxy_second_similarity",
        "industry_proxy_similarity_gap",
        "industry_proxy_latest_similarity",
        "industry_proxy_latest_second_similarity",
        "industry_proxy_latest_similarity_gap",
        "industry_proxy_consistent_flag",
        "industry_proxy_eligible",
        "industry_period_count",
        "industry_avg_disclosed_weight",
        "industry_consecutive_similarity",
        "industry_latest_hist_similarity",
        "industry_latest_vs_stable_similarity",
        "industry_style_stability_ratio",
        "industry_style_drift_flag",
        "industry_path_unique_count",
        "industry_path_transition_count",
        "industry_path_reversal_flag",
        "industry_path_latest_similarity",
        "industry_path_latest_gap",
        "industry_path_latest2_consistent_flag",
        "industry_path_dominant_share",
        "industry_path_stable_support",
        "industry_path_latest_support",
        "industry_path_avg_similarity",
        "industry_path_coherence_score",
        "industry_path_stable_style_flag",
        "industry_path_directed_migration_flag",
        "industry_path_oscillation_flag",
        "industry_migration_proxy_support",
        "industry_migration_resolution_score",
        "industry_migration_proxy_eligible",
        "bench_ann_excess_1y",
        "bench_tracking_error_1y",
        "bench_info_ratio_1y",
        "bench_beat_prob_1y",
        "bench_ann_excess_3y",
        "bench_tracking_error_3y",
        "bench_info_ratio_3y",
        "bench_beat_prob_3y",
    ]:
        out[col] = pd.to_numeric(out[col], errors="coerce")

    out = ensure_columns(out, TAG_OUTPUT_COLUMNS)
    for column in TAG_OUTPUT_COLUMNS:
        out[column] = out[column].fillna("").map(normalize_key)
    out["score_template_variant"] = out.apply(score_template_variant, axis=1)
    out["selection_template_reason"] = out.apply(selection_template_reason, axis=1)

    template_rows = [
        {"object_family": "被动权益", "template_name": "passive_index_v2", "dimensions": "tag-aware variants: passive_broad_beta/passive_thematic_beta/passive_index_enhanced"},
        {
            "object_family": "主动权益",
            "template_name": "active_equity_manager_aware_selection_v4",
            "dimensions": "tag-aware variants: active_equity_theme_peer/active_equity_rotation/active_equity_quant_theme; residual alpha audit-only",
        },
        {"object_family": "债券类", "template_name": "bond_fund_v3", "dimensions": "tag-aware variants: short_duration/credit_conservative/rate_duration/core_pure"},
        {"object_family": "固收+", "template_name": "fixed_income_plus_v3", "dimensions": "tag-aware variants: low_beta/high_beta/balanced"},
        {"object_family": "QDII", "template_name": "qdii_fund_v3", "dimensions": "tag-aware variants: overseas_equity/overseas_bond/real_asset"},
        {"object_family": "FOF", "template_name": "fof_fund_v3", "dimensions": "tag-aware variants: target_date/target_risk/allocation"},
        {"object_family": "商品", "template_name": "commodity_fund_v2", "dimensions": "group_fit,relative_performance,performance,fee,aum_piecewise,history,drawdown"},
        {"object_family": "现金管理", "template_name": "cash_management_v2", "dimensions": "return,drawdown,fee,aum_piecewise,history,manager"},
    ]
    template_df = pd.DataFrame(template_rows)

    rank_rows = []
    group_summary_rows = []
    low_conf_rows = []

    for object_id, sub in out.groupby("object_id"):
        sub = sub.copy()
        family = normalize_key(sub["object_family"].iloc[0])
        variant = dominant_text(sub, "score_template_variant") or score_template_variant(sub.iloc[0])
        available_codes = [code for code in sub["master_fund_code"].map(normalize_key).tolist() if code in returns_3y.columns]
        peer_stats = {}
        if len(available_codes) >= 2:
            mat3 = returns_3y[available_codes].copy()
            mat1 = returns_1y[available_codes].copy()
            sum3 = mat3.sum(axis=1, min_count=1)
            cnt3 = mat3.notna().sum(axis=1)
            sum1 = mat1.sum(axis=1, min_count=1)
            cnt1 = mat1.notna().sum(axis=1)
            for code in available_codes:
                peer3 = ((sum3 - mat3[code]) / (cnt3 - 1)).where(cnt3 > 1)
                peer1 = ((sum1 - mat1[code]) / (cnt1 - 1)).where(cnt1 > 1)
                stat3 = calc_relative_stats(mat3[code], peer3)
                stat1 = calc_relative_stats(mat1[code], peer1)
                peer_stats[code] = {
                    "peer_obs_count_1y": stat1["obs_count"],
                    "peer_ann_excess_1y": stat1["ann_excess"],
                    "peer_tracking_error_1y": stat1["tracking_error"],
                    "peer_info_ratio_1y": stat1["info_ratio"],
                    "peer_beat_prob_1y": stat1["beat_prob"],
                    "peer_obs_count_3y": stat3["obs_count"],
                    "peer_ann_excess_3y": stat3["ann_excess"],
                    "peer_tracking_error_3y": stat3["tracking_error"],
                    "peer_info_ratio_3y": stat3["info_ratio"],
                    "peer_beat_prob_3y": stat3["beat_prob"],
                }
        for field in [
            "peer_obs_count_1y",
            "peer_ann_excess_1y",
            "peer_tracking_error_1y",
            "peer_info_ratio_1y",
            "peer_beat_prob_1y",
            "peer_obs_count_3y",
            "peer_ann_excess_3y",
            "peer_tracking_error_3y",
            "peer_info_ratio_3y",
            "peer_beat_prob_3y",
        ]:
            sub[field] = sub["master_fund_code"].map(lambda code, key=field: peer_stats.get(normalize_key(code), {}).get(key, np.nan))

        group_fit_score = (
            rank_score(sub["corr_to_group_1y"], True).fillna(50) * 0.55
            + rank_score(sub["corr_to_group_3y"], True).fillna(50) * 0.25
            + rank_score(sub["te_to_group_1y"], False).fillna(50) * 0.20
        )
        performance_score = (
            rank_score(sub["sharpe_3y"], True).fillna(50) * 0.35
            + rank_score(sub["calmar_3y"], True).fillna(50) * 0.35
            + rank_score(sub["ann_return_3y"], True).fillna(50) * 0.30
        )
        performance_score_short = (
            rank_score(sub["sharpe_1y"], True).fillna(50) * 0.40
            + rank_score(sub["calmar_1y"], True).fillna(50) * 0.30
            + rank_score(sub["ann_return_1y"], True).fillna(50) * 0.30
        )
        drawdown_score = (
            rank_score(sub["max_drawdown_3y_ret"], False).fillna(50) * 0.60
            + rank_score(sub["ann_vol_3y"], False).fillna(50) * 0.40
        )
        drawdown_score_short = (
            rank_score(sub["max_drawdown_1y_ret"], False).fillna(50) * 0.60
            + rank_score(sub["ann_vol_1y"], False).fillna(50) * 0.40
        )
        manager_score = rank_score(sub["manager_tenure_months"], True).fillna(50)
        fee_score = rank_score(sub["fee_total"], False).fillna(50)
        aum_score = sub.apply(lambda row: aum_piecewise_score(row["aum_est"], family, normalize_key(row["object_subgroup"])), axis=1)
        history_score = rank_score(sub["history_months"], True).fillna(50)
        benchmark_relative_score = (
            rank_score(sub["bench_info_ratio_3y"], True).fillna(50) * 0.45
            + rank_score(sub["bench_beat_prob_3y"], True).fillna(50) * 0.35
            + rank_score(sub["bench_ann_excess_3y"], True).fillna(50) * 0.20
        )
        benchmark_relative_score_short = (
            rank_score(sub["bench_info_ratio_1y"], True).fillna(50) * 0.45
            + rank_score(sub["bench_beat_prob_1y"], True).fillna(50) * 0.35
            + rank_score(sub["bench_ann_excess_1y"], True).fillna(50) * 0.20
        )
        peer_relative_score = (
            rank_score(sub["peer_info_ratio_3y"], True).fillna(50) * 0.45
            + rank_score(sub["peer_beat_prob_3y"], True).fillna(50) * 0.35
            + rank_score(sub["peer_ann_excess_3y"], True).fillna(50) * 0.20
        )
        peer_relative_score_short = (
            rank_score(sub["peer_info_ratio_1y"], True).fillna(50) * 0.45
            + rank_score(sub["peer_beat_prob_1y"], True).fillna(50) * 0.35
            + rank_score(sub["peer_ann_excess_1y"], True).fillna(50) * 0.20
        )
        relative_performance_score = blend_dimension(benchmark_relative_score, peer_relative_score, 0.60)
        relative_performance_score_short = blend_dimension(benchmark_relative_score_short, peer_relative_score_short, 0.60)
        holding_style_stability_score = rank_score(sub["holding_stability_ratio"], True).fillna(50)
        industry_style_stability_score = rank_score(sub["industry_style_stability_ratio"], True).fillna(50)
        migration_path_score = rank_score(sub["industry_migration_resolution_score"], True).fillna(50)
        active_rotation_flag = (
            (pd.to_numeric(sub["industry_path_transition_count"], errors="coerce").fillna(0) >= 2)
            & (pd.to_numeric(sub["industry_path_dominant_share"], errors="coerce").fillna(1.0) <= 0.70)
        ).astype(int)
        active_rotation_quality_score = (
            migration_path_score.fillna(50) * 0.50
            + rank_score(sub["industry_path_coherence_score"], True).fillna(50) * 0.30
            + rank_score(sub["industry_latest_vs_stable_similarity"], True).fillna(50) * 0.20
        )
        if family == "主动权益":
            style_stability_score = (
                holding_style_stability_score * 0.40
                + industry_style_stability_score * 0.35
                + migration_path_score * 0.25
            )
            active_style_score = np.where(
                active_rotation_flag == 1,
                active_rotation_quality_score * 0.55 + style_stability_score * 0.45,
                style_stability_score,
            )
            active_style_score = pd.Series(active_style_score, index=sub.index, dtype=float)
        else:
            style_stability_score = holding_style_stability_score
            active_style_score = style_stability_score
        sub["style_drift_penalty"] = sub.apply(
            lambda row: style_drift_penalty(
                row["holding_stability_ratio"],
                row["drift_watch_flag"],
                family,
                row.get("industry_style_stability_ratio"),
                row.get("industry_latest_vs_stable_similarity"),
                row.get("industry_proxy_consistent_flag"),
                row.get("industry_style_drift_flag"),
                row.get("industry_migration_resolution_score"),
                row.get("industry_path_directed_migration_flag"),
                row.get("industry_path_oscillation_flag"),
            ),
            axis=1,
        )
        if family == "主动权益":
            stability_secondary_score = (
                rank_score(sub["bench_beat_prob_3y"], True).fillna(50) * 0.35
                + rank_score(sub["peer_beat_prob_3y"], True).fillna(50) * 0.25
                + style_stability_score.fillna(50) * 0.20
                + migration_path_score.fillna(50) * 0.20
            )
        else:
            stability_secondary_score = (
                rank_score(sub["bench_beat_prob_3y"], True).fillna(50) * 0.45
                + rank_score(sub["peer_beat_prob_3y"], True).fillna(50) * 0.35
                + style_stability_score.fillna(50) * 0.20
            )

        sub["group_fit_score"] = group_fit_score
        sub["performance_score"] = performance_score
        sub["performance_short_score"] = performance_score_short
        sub["drawdown_score"] = drawdown_score
        sub["drawdown_score_short"] = drawdown_score_short
        sub["manager_score"] = manager_score
        sub["fee_score"] = fee_score
        sub["aum_piecewise_score"] = aum_score
        sub["history_score"] = history_score
        sub["benchmark_relative_score"] = benchmark_relative_score
        sub["benchmark_relative_score_short"] = benchmark_relative_score_short
        sub["peer_relative_score"] = peer_relative_score
        sub["peer_relative_score_short"] = peer_relative_score_short
        sub["relative_performance_score"] = relative_performance_score
        sub["relative_performance_score_short"] = relative_performance_score_short
        sub["style_stability_score"] = style_stability_score
        sub["active_rotation_flag"] = active_rotation_flag
        sub["active_rotation_quality_score"] = active_rotation_quality_score
        sub["active_style_score"] = active_style_score
        sub["migration_path_score"] = migration_path_score
        sub["stability_secondary_score"] = stability_secondary_score
        tie_cfg = family_tiebreak_config(family)
        if tie_cfg:
            family_tiebreak_score = sum(
                pd.to_numeric(sub[col], errors="coerce").fillna(50) * weight
                for col, weight in tie_cfg["weights"].items()
            )
            sub["family_tiebreak_score"] = family_tiebreak_score
            sub["family_tiebreak_rank"] = family_tiebreak_score.rank(method="first", ascending=False)
        else:
            sub["family_tiebreak_score"] = np.nan
            sub["family_tiebreak_rank"] = np.nan
        sub["family_tiebreak_win_count"] = 0
        sub["family_tiebreak_support_flag"] = 0

        if family == "被动权益":
            passive_weights = {
                "passive_index_enhanced_v1": {
                    "group_fit_score": 0.25,
                    "relative_performance_score": 0.22,
                    "fee_score": 0.18,
                    "aum_piecewise_score": 0.12,
                    "history_score": 0.08,
                    "drawdown_score": 0.10,
                    "style_stability_score": 0.05,
                },
                "passive_thematic_beta_v1": {
                    "group_fit_score": 0.30,
                    "relative_performance_score": 0.16,
                    "fee_score": 0.20,
                    "aum_piecewise_score": 0.14,
                    "history_score": 0.10,
                    "drawdown_score": 0.10,
                },
                "cash_like_stability_v1": {
                    "drawdown_score": 0.25,
                    "fee_score": 0.25,
                    "aum_piecewise_score": 0.20,
                    "history_score": 0.15,
                    "group_fit_score": 0.10,
                    "relative_performance_score": 0.05,
                },
            }
            default_weights = {
                "group_fit_score": 0.35,
                "relative_performance_score": 0.15,
                "fee_score": 0.18,
                "aum_piecewise_score": 0.12,
                "history_score": 0.10,
                "drawdown_score": 0.10,
            }
            sub["master_fund_score"] = weighted_sum(sub, passive_weights.get(variant, default_weights))
        elif family == "主动权益":
            manager_1y_weight = sub["manager_tenure_months"].map(active_manager_1y_weight).astype(float)
            manager_aware_relative_score = (
                sub["relative_performance_score_short"] * manager_1y_weight
                + sub["relative_performance_score"] * (1.0 - manager_1y_weight)
            )
            manager_aware_performance_score = (
                sub["performance_short_score"] * manager_1y_weight + sub["performance_score"] * (1.0 - manager_1y_weight)
            )
            manager_aware_drawdown_score = (
                sub["drawdown_score_short"] * manager_1y_weight + sub["drawdown_score"] * (1.0 - manager_1y_weight)
            )
            sub["active_manager_1y_weight"] = manager_1y_weight
            sub["manager_aware_relative_score"] = manager_aware_relative_score
            sub["manager_aware_performance_score"] = manager_aware_performance_score
            sub["manager_aware_drawdown_score"] = manager_aware_drawdown_score
            residual_alpha_raw_signal = weighted_raw_metric(sub, RESIDUAL_ALPHA_EXCESS_WEIGHTS)
            object_residual_alpha_raw = residual_alpha_raw_signal - residual_alpha_raw_signal.median()
            object_residual_alpha_rank = rank_score(object_residual_alpha_raw, True).fillna(50.0)
            residual_alpha_reliability = sub.apply(active_residual_alpha_reliability, axis=1).astype(float)
            object_residual_alpha_score = (
                50.0 + (object_residual_alpha_rank - 50.0) * residual_alpha_reliability
            ).clip(0.0, 100.0)
            sub["residual_alpha_raw_signal"] = residual_alpha_raw_signal
            sub["object_residual_alpha_raw"] = object_residual_alpha_raw
            sub["object_residual_alpha_rank"] = object_residual_alpha_rank
            sub["object_residual_alpha_score"] = object_residual_alpha_score
            sub["residual_alpha_raw"] = object_residual_alpha_raw
            sub["residual_alpha_rank"] = object_residual_alpha_rank
            sub["residual_alpha_score"] = object_residual_alpha_score
            sub["residual_alpha_reliability"] = residual_alpha_reliability
            sub["alpha_quality_base_score"] = manager_aware_relative_score
            sub["alpha_quality_residual_weight"] = ACTIVE_EQUITY_RESIDUAL_ALPHA_WEIGHT
            sub["alpha_quality_adjusted"] = (
                manager_aware_relative_score * (1.0 - ACTIVE_EQUITY_RESIDUAL_ALPHA_WEIGHT)
                + object_residual_alpha_score * ACTIVE_EQUITY_RESIDUAL_ALPHA_WEIGHT
            ).clip(0.0, 100.0)
            sub["residual_alpha_audit_scope"] = "object_residual"
            sub["residual_alpha_audit_status"] = "audit_only_not_ranked"
            sub["active_short_tenure_penalty"] = sub["manager_tenure_months"].map(active_short_tenure_penalty).astype(float)
            sub["representative_fund_score"] = (
                sub["relative_performance_score"] * 0.25
                + sub["performance_score"] * 0.15
                + sub["drawdown_score"] * 0.15
                + sub["manager_score"] * 0.15
                + sub["group_fit_score"] * 0.10
                + sub["style_stability_score"] * 0.10
                + sub["aum_piecewise_score"] * 0.05
                + sub["fee_score"] * 0.05
                - sub["style_drift_penalty"]
            )
            sub["selection_score"] = (
                sub["manager_aware_relative_score"] * 0.35
                + sub["manager_aware_performance_score"] * 0.25
                + sub["manager_aware_drawdown_score"] * 0.15
                + sub["active_style_score"] * 0.10
                + sub["manager_score"] * 0.08
                + sub["aum_piecewise_score"] * 0.04
                + sub["fee_score"] * 0.03
                - sub["style_drift_penalty"]
                - sub["active_short_tenure_penalty"]
            )
            sub["master_fund_score"] = sub["selection_score"]
        elif family in {"债券类", "固收+"}:
            bond_weights = {
                "bond_short_duration_v1": {
                    "drawdown_score": 0.30,
                    "performance_score": 0.15,
                    "relative_performance_score": 0.15,
                    "group_fit_score": 0.10,
                    "manager_score": 0.10,
                    "fee_score": 0.10,
                    "aum_piecewise_score": 0.10,
                },
                "bond_credit_conservative_v1": {
                    "drawdown_score": 0.25,
                    "relative_performance_score": 0.22,
                    "performance_score": 0.15,
                    "group_fit_score": 0.12,
                    "manager_score": 0.10,
                    "aum_piecewise_score": 0.10,
                    "fee_score": 0.06,
                },
                "bond_rate_duration_v1": {
                    "relative_performance_score": 0.25,
                    "drawdown_score": 0.25,
                    "performance_score": 0.15,
                    "manager_score": 0.10,
                    "group_fit_score": 0.10,
                    "aum_piecewise_score": 0.10,
                    "fee_score": 0.05,
                },
                "bond_core_pure_v1": {
                    "relative_performance_score": 0.25,
                    "performance_score": 0.20,
                    "drawdown_score": 0.20,
                    "manager_score": 0.10,
                    "group_fit_score": 0.10,
                    "fee_score": 0.05,
                    "aum_piecewise_score": 0.10,
                },
            }
            fi_weights = {
                "fixed_income_plus_low_beta_v1": {
                    "drawdown_score": 0.25,
                    "relative_performance_score": 0.22,
                    "performance_score": 0.15,
                    "manager_score": 0.10,
                    "group_fit_score": 0.10,
                    "style_stability_score": 0.08,
                    "fee_score": 0.05,
                    "aum_piecewise_score": 0.05,
                },
                "fixed_income_plus_high_beta_v1": {
                    "relative_performance_score": 0.24,
                    "performance_score": 0.18,
                    "drawdown_score": 0.24,
                    "style_stability_score": 0.10,
                    "manager_score": 0.09,
                    "group_fit_score": 0.08,
                    "aum_piecewise_score": 0.05,
                    "fee_score": 0.02,
                },
                "fixed_income_plus_balanced_v1": {
                    "relative_performance_score": 0.23,
                    "performance_score": 0.18,
                    "drawdown_score": 0.20,
                    "manager_score": 0.10,
                    "group_fit_score": 0.10,
                    "style_stability_score": 0.07,
                    "fee_score": 0.05,
                    "aum_piecewise_score": 0.07,
                },
            }
            weights = bond_weights.get(variant) if family == "债券类" else fi_weights.get(variant, fi_weights["fixed_income_plus_balanced_v1"])
            if family == "债券类":
                weights = weights or bond_weights["bond_core_pure_v1"]
            credit_penalty = pd.Series(2.0 if variant == "bond_credit_conservative_v1" else 0.0, index=sub.index)
            sub["credit_exposure_uncertainty_penalty"] = credit_penalty
            sub["master_fund_score"] = weighted_sum(sub, weights) - credit_penalty - (
                sub["style_drift_penalty"] if family == "固收+" else 0.0
            )
        elif family in {"QDII", "FOF"}:
            qdii_weights = {
                "qdii_overseas_bond_v1": {
                    "drawdown_score": 0.25,
                    "relative_performance_score": 0.22,
                    "manager_score": 0.15,
                    "aum_piecewise_score": 0.13,
                    "fee_score": 0.10,
                    "group_fit_score": 0.10,
                    "history_score": 0.05,
                },
                "qdii_real_asset_v1": {
                    "group_fit_score": 0.20,
                    "relative_performance_score": 0.22,
                    "drawdown_score": 0.20,
                    "performance_score": 0.14,
                    "fee_score": 0.10,
                    "aum_piecewise_score": 0.09,
                    "history_score": 0.05,
                },
                "qdii_overseas_equity_v1": {
                    "relative_performance_score": 0.25,
                    "performance_score": 0.18,
                    "drawdown_score": 0.18,
                    "manager_score": 0.12,
                    "group_fit_score": 0.10,
                    "style_stability_score": 0.05,
                    "fee_score": 0.07,
                    "aum_piecewise_score": 0.05,
                },
            }
            fof_weights = {
                "fof_target_risk_v1": {
                    "drawdown_score": 0.25,
                    "relative_performance_score": 0.20,
                    "manager_score": 0.20,
                    "aum_piecewise_score": 0.15,
                    "fee_score": 0.10,
                    "history_score": 0.10,
                },
                "fof_target_date_v1": {
                    "relative_performance_score": 0.22,
                    "drawdown_score": 0.20,
                    "manager_score": 0.20,
                    "aum_piecewise_score": 0.15,
                    "fee_score": 0.10,
                    "history_score": 0.08,
                    "group_fit_score": 0.05,
                },
                "fof_allocation_v1": {
                    "relative_performance_score": 0.20,
                    "performance_score": 0.15,
                    "drawdown_score": 0.18,
                    "manager_score": 0.12,
                    "group_fit_score": 0.10,
                    "fee_score": 0.10,
                    "aum_piecewise_score": 0.15,
                },
            }
            weights = qdii_weights.get(variant, qdii_weights["qdii_overseas_equity_v1"]) if family == "QDII" else fof_weights.get(variant, fof_weights["fof_allocation_v1"])
            sub["master_fund_score"] = weighted_sum(sub, weights) - (
                sub["style_drift_penalty"] if family == "QDII" else 0.0
            )
        elif family == "商品":
            sub["master_fund_score"] = (
                sub["group_fit_score"] * 0.22
                + sub["relative_performance_score"] * 0.25
                + sub["performance_score"] * 0.15
                + sub["fee_score"] * 0.15
                + sub["aum_piecewise_score"] * 0.10
                + sub["history_score"] * 0.05
                + sub["drawdown_score"] * 0.08
            )
        else:
            sub["master_fund_score"] = (
                sub["performance_short_score"] * 0.30
                + sub["drawdown_score"] * 0.25
                + sub["fee_score"] * 0.15
                + sub["aum_piecewise_score"] * 0.20
                + sub["history_score"] * 0.05
                + sub["manager_score"] * 0.05
            )
        if family != "主动权益":
            sub["representative_fund_score"] = sub["master_fund_score"]
            sub["selection_score"] = sub["master_fund_score"]

        sub = sub.sort_values(
            ["master_fund_score", "stability_secondary_score", "relative_performance_score", "aum_est", "history_months", "master_fund_code"],
            ascending=[False, False, False, False, False, True],
        ).copy()
        sub["rank_in_group"] = range(1, len(sub) + 1)
        top1 = safe_float(sub["master_fund_score"].iloc[0]) if not sub.empty else np.nan
        top2 = safe_float(sub["master_fund_score"].iloc[1]) if len(sub) >= 2 else np.nan
        top1_secondary = safe_float(sub["stability_secondary_score"].iloc[0]) if not sub.empty else np.nan
        top2_secondary = safe_float(sub["stability_secondary_score"].iloc[1]) if len(sub) >= 2 else np.nan
        top1_migration = safe_float(sub["migration_path_score"].iloc[0]) if not sub.empty and "migration_path_score" in sub.columns else np.nan
        top2_migration = safe_float(sub["migration_path_score"].iloc[1]) if len(sub) >= 2 and "migration_path_score" in sub.columns else np.nan
        top_gap = top1 - top2 if pd.notna(top1) and pd.notna(top2) else np.nan
        secondary_gap = top1_secondary - top2_secondary if pd.notna(top1_secondary) and pd.notna(top2_secondary) else np.nan
        migration_gap = top1_migration - top2_migration if pd.notna(top1_migration) and pd.notna(top2_migration) else np.nan
        family_tiebreak_gap = np.nan
        family_tiebreak_support_top1 = 0
        family_tiebreak_top_code = ""
        family_tiebreak_runner_code = ""
        family_tiebreak_win_count = 0
        if tie_cfg and len(sub) >= 2 and pd.notna(top_gap) and top_gap < 5:
            tie_sorted = sub.sort_values(
                ["family_tiebreak_score", "master_fund_score", "relative_performance_score", "master_fund_code"],
                ascending=[False, False, False, True],
            ).copy()
            family_tiebreak_top_code = normalize_key(tie_sorted["master_fund_code"].iloc[0])
            family_tiebreak_runner_code = normalize_key(tie_sorted["master_fund_code"].iloc[1])
            family_tiebreak_gap = safe_float(tie_sorted["family_tiebreak_score"].iloc[0]) - safe_float(tie_sorted["family_tiebreak_score"].iloc[1])
            current_top_code = normalize_key(sub["master_fund_code"].iloc[0])
            if current_top_code == family_tiebreak_top_code:
                current_top_row = tie_sorted.iloc[0]
                runner_row = tie_sorted.iloc[1]
                family_tiebreak_win_count = sum(
                    safe_float(current_top_row[col]) > safe_float(runner_row[col])
                    for col in tie_cfg["weights"].keys()
                )
                family_tiebreak_support_top1 = int(
                    pd.notna(family_tiebreak_gap)
                    and family_tiebreak_gap >= safe_float(tie_cfg["threshold"])
                    and family_tiebreak_win_count >= int(tie_cfg["min_wins"])
                )
                top_idx = sub.index[0]
                sub.loc[top_idx, "family_tiebreak_win_count"] = family_tiebreak_win_count
                sub.loc[top_idx, "family_tiebreak_support_flag"] = family_tiebreak_support_top1
        generic_secondary_support_top1 = int(
            pd.notna(top_gap) and top_gap < 5 and pd.notna(secondary_gap) and secondary_gap >= 10
        )
        migration_support_top1 = int(
            family == "主动权益"
            and pd.notna(top_gap)
            and top_gap < 5
            and pd.notna(migration_gap)
            and migration_gap >= 12
            and safe_float(sub["industry_migration_resolution_score"].iloc[0]) >= 70
            and (
                safe_float(sub["industry_path_stable_style_flag"].iloc[0]) == 1
                or safe_float(sub["industry_path_directed_migration_flag"].iloc[0]) == 1
            )
            and safe_float(sub["industry_path_oscillation_flag"].iloc[0]) == 0
        )
        secondary_support_top1 = int(
            generic_secondary_support_top1
            or migration_support_top1
            or family_tiebreak_support_top1
        )
        family_tiebreak_incremental_support_top1 = int(
            family_tiebreak_support_top1
            and not generic_secondary_support_top1
            and not migration_support_top1
        )
        secondary_support_sources = []
        if generic_secondary_support_top1:
            secondary_support_sources.append("generic_secondary")
        if migration_support_top1:
            secondary_support_sources.append("active_migration")
        if family_tiebreak_support_top1:
            secondary_support_sources.append("family_tiebreak")
        secondary_support_source = "+".join(secondary_support_sources) if secondary_support_sources else "none"

        if family == "现金管理":
            keep_top_n = 5
        elif family == "主动权益":
            keep_top_n = min(
                ACTIVE_EQUITY_SELECTION_KEEP_CAP,
                max(1, int(np.ceil(len(sub) * ACTIVE_EQUITY_SELECTION_KEEP_PCT))),
            )
        else:
            keep_top_n = 1
        low_gap_keep_top2 = int(
            family not in {"现金管理", "主动权益"} and pd.notna(top_gap) and top_gap < 5 and not secondary_support_top1
        )
        sub["keep_flag"] = 0
        if family == "主动权益":
            active_keep_mask = (sub["rank_in_group"] <= keep_top_n) & (
                pd.to_numeric(sub["master_fund_score"], errors="coerce") >= ACTIVE_EQUITY_SELECTION_MIN_SCORE
            )
            sub.loc[active_keep_mask, "keep_flag"] = 1
        else:
            sub.loc[sub["rank_in_group"] <= keep_top_n, "keep_flag"] = 1
        if low_gap_keep_top2:
            sub.loc[sub["rank_in_group"] <= 2, "keep_flag"] = 1
        sub["keep_rule"] = ""
        sub.loc[sub["keep_flag"] == 1, "keep_rule"] = "top1_keep"
        if family == "现金管理":
            sub.loc[sub["keep_flag"] == 1, "keep_rule"] = "cash_keep_top5"
        elif family == "主动权益":
            sub.loc[sub["keep_flag"] == 1, "keep_rule"] = "active_selection_top_pct"
        elif secondary_support_top1:
            sub.loc[sub["rank_in_group"] == 1, "keep_rule"] = "secondary_test_top1_keep"
        if low_gap_keep_top2:
            sub.loc[sub["rank_in_group"] == 2, "keep_rule"] = "low_gap_keep_top2"

        group_confidence = "standard"
        if family == "现金管理":
            group_confidence = "family_rank_direct"
        elif family == "主动权益":
            group_confidence = "selection_top_pct"
        elif secondary_support_top1:
            group_confidence = "secondary_resolved"
        elif pd.notna(top_gap) and top_gap < 5:
            group_confidence = "low_gap"
        elif pd.notna(top_gap) and top_gap < 10:
            group_confidence = "medium_gap"

        group_summary_rows.append(
            {
                "object_id": object_id,
                "object_label": sub["object_label"].iloc[0],
                "object_family": family,
                "risk_source_tag": dominant_text(sub, "risk_source_tag"),
                "strategy_tag": dominant_text(sub, "strategy_tag"),
                "theme_tag": dominant_text(sub, "theme_tag"),
                "tag_confidence": dominant_text(sub, "tag_confidence"),
                "score_template_variant": variant,
                "selection_template_reason": dominant_text(sub, "selection_template_reason"),
                "candidate_count": len(sub),
                "top1_score": top1,
                "top2_score": top2,
                "top1_top2_gap": top_gap,
                "top1_secondary_score": top1_secondary,
                "top2_secondary_score": top2_secondary,
                "secondary_gap": secondary_gap,
                "generic_secondary_support_top1": generic_secondary_support_top1,
                "migration_gap": migration_gap,
                "migration_support_top1": migration_support_top1,
                "family_tiebreak_gap": family_tiebreak_gap,
                "family_tiebreak_support_top1": family_tiebreak_support_top1,
                "family_tiebreak_incremental_support_top1": family_tiebreak_incremental_support_top1,
                "family_tiebreak_win_count": family_tiebreak_win_count,
                "family_tiebreak_top_code": family_tiebreak_top_code,
                "family_tiebreak_runner_code": family_tiebreak_runner_code,
                "secondary_support_top1": secondary_support_top1,
                "secondary_support_source": secondary_support_source,
                "group_confidence": group_confidence,
                "keep_count": int(sub["keep_flag"].sum()),
                "keep_rule": (
                    "cash_keep_top5"
                    if family == "现金管理"
                    else (
                        f"active_selection_top_{ACTIVE_EQUITY_SELECTION_KEEP_PCT:.0%}_cap{ACTIVE_EQUITY_SELECTION_KEEP_CAP}_score{ACTIVE_EQUITY_SELECTION_MIN_SCORE:g}"
                        if family == "主动权益"
                        else ("low_gap_keep_top2" if low_gap_keep_top2 else ("secondary_test_top1_keep" if secondary_support_top1 else "top1_keep"))
                    )
                ),
            }
        )

        if family != "现金管理" and (
            pd.isna(top_gap)
            or low_gap_keep_top2
            or normalize_key(sub["confidence_level"].iloc[0]) in {"low_similarity", "drift_watch"}
            or len(sub) == 1
        ):
            low_conf_rows.append(
                {
                    "object_id": object_id,
                    "object_label": sub["object_label"].iloc[0],
                    "object_family": family,
                    "risk_source_tag": dominant_text(sub, "risk_source_tag"),
                    "strategy_tag": dominant_text(sub, "strategy_tag"),
                    "theme_tag": dominant_text(sub, "theme_tag"),
                    "score_template_variant": variant,
                    "top1_top2_gap": top_gap,
                    "secondary_gap": secondary_gap,
                    "secondary_support_top1": secondary_support_top1,
                    "r3_confidence_level": normalize_key(sub["confidence_level"].iloc[0]),
                    "reason": "R4 低分差组未被二次稳定性检验消解，或上游 R3 已提示低置信度",
                }
            )

        rank_rows.extend(sub.to_dict("records"))

    rank_df = pd.DataFrame(rank_rows)
    group_summary_df = pd.DataFrame(group_summary_rows)
    winner_df = rank_df[rank_df["keep_flag"] == 1].copy()
    low_conf_df = pd.DataFrame(low_conf_rows).drop_duplicates()

    return out, rank_df, group_summary_df, winner_df, low_conf_df, template_df


def share_priority(share_type: str, scenario: str) -> float:
    share_type = normalize_key(share_type).upper()
    long_map = {
        "A": 100,
        "Y": 98,
        "E": 95,
        "I": 90,
        "D": 88,
        "F": 86,
        "B": 80,
        "H": 78,
        "C": 60,
        "": 50,
    }
    short_map = {
        "C": 100,
        "E": 90,
        "A": 85,
        "Y": 82,
        "D": 80,
        "F": 78,
        "B": 72,
        "H": 70,
        "I": 68,
        "": 55,
    }
    return float(long_map.get(share_type, 50) if scenario == "long_hold" else short_map.get(share_type, 55))


def fee_rate_to_bps(value) -> float:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return np.nan
    if isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(value, bool):
        return pct_number_to_bps(value)
    text = normalize_key(value)
    if not text:
        return np.nan
    match = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*%?", text)
    if not match:
        return np.nan
    raw = safe_float(match.group(1))
    if pd.isna(raw):
        return np.nan
    if "%" not in text and raw <= 0.05:
        return raw * 10000.0
    return raw * 100.0


def scenario_horizon_years(scenario: str) -> float:
    return 2.0 if scenario == "long_hold" else 0.25


def estimate_holding_cost(row: pd.Series, scenario: str) -> dict:
    management_bps = first_non_nan(row.get("public_management_fee_bps"), row.get("xq_management_fee_bps"), row.get("fee_em_management_fee_bps"), fee_rate_to_bps(row.get("m_fee")))
    custody_bps = first_non_nan(row.get("public_custodian_fee_bps"), row.get("xq_custodian_fee_bps"), row.get("fee_em_custodian_fee_bps"), fee_rate_to_bps(row.get("c_fee")))
    sales_service_bps = first_non_nan(
        row.get("public_sales_service_fee_bps"),
        row.get("xq_sales_service_fee_bps"),
        row.get("fee_em_sales_service_fee_bps"),
        fee_rate_to_bps(row.get("sales_service_fee")),
    )
    purchase_bps = first_non_nan(
        row.get("public_purchase_limit_fee_bps"),
        row.get("xq_purchase_fee_bps"),
        row.get("fee_em_purchase_fee_bps"),
        row.get("public_max_subscription_fee_bps"),
        fee_rate_to_bps(row.get("purchase_fee_rule")),
    )
    redemption_bps = first_non_nan(
        row.get(f"xq_redemption_fee_bps_{scenario.replace('_hold', '')}"),
        row.get(f"fee_em_redemption_fee_bps_{scenario.replace('_hold', '')}"),
        fee_rate_to_bps(row.get("redemption_fee_rule")),
    )
    annual_parts = [value for value in [management_bps, custody_bps, sales_service_bps] if pd.notna(value)]
    one_off_parts = [value for value in [purchase_bps, redemption_bps] if pd.notna(value)]
    public_source = normalize_key(row.get("public_fee_sources"))
    fee_snapshot_date = normalize_key(row.get("fee_snapshot_date"))
    if not annual_parts and not one_off_parts:
        return {
            "estimated_holding_cost_bps": np.nan,
            "cost_model_status": "rule_fallback",
            "cost_model_reason": "费率字段缺失，按份额类型优先级回退",
            "annual_fee_bps": np.nan,
            "purchase_fee_bps": np.nan,
            "redemption_fee_bps": np.nan,
            "fee_snapshot_date": fee_snapshot_date,
            "cost_model_source": public_source or "missing",
        }
    cost = sum(annual_parts) * scenario_horizon_years(scenario) + sum(one_off_parts)
    source_text = f"AlphaDB费率快照({fee_snapshot_date};{public_source})" if public_source else "基金基础费率字段"
    if annual_parts and not one_off_parts:
        reason = f"使用{source_text}中的管理费/托管费/销售服务费估算持有期成本；申购赎回费缺失，未强行补全"
    elif one_off_parts and not annual_parts:
        reason = f"使用{source_text}中的申购赎回费估算一次性成本；年度费率缺失"
    else:
        reason = f"使用{source_text}估算持有期总成本"
    return {
        "estimated_holding_cost_bps": float(cost),
        "cost_model_status": "estimated",
        "cost_model_reason": reason,
        "annual_fee_bps": float(sum(annual_parts)) if annual_parts else np.nan,
        "purchase_fee_bps": purchase_bps,
        "redemption_fee_bps": redemption_bps,
        "fee_snapshot_date": fee_snapshot_date,
        "cost_model_source": public_source or "fund_basic_fallback",
    }


def choose_shares(share_df: pd.DataFrame, family: str) -> list[dict]:
    if share_df.empty:
        return []
    rows = []
    for scenario in ["long_hold", "short_hold"]:
        scored = share_df.copy()
        scored["scenario"] = scenario
        cost_detail = scored.apply(lambda row: estimate_holding_cost(row, scenario), axis=1)
        for column in ["estimated_holding_cost_bps", "cost_model_status", "cost_model_reason"] + FEE_OUTPUT_COLUMNS:
            scored[column] = [item.get(column, np.nan) for item in cost_detail]
        scored["share_score"] = scored["share_class_type"].map(lambda x: share_priority(x, scenario))
        scored["share_score"] += scored["min_purchase_amount"].map(lambda x: 2.0 if pd.notna(x) and float(x) <= 1.0 else 0.0)
        scored["share_score"] += scored["hedged_flag"].map(lambda x: -5.0 if safe_float(x) == 1 and family != "QDII" else 0.0)
        scored["share_score"] += scored["currency_type"].map(lambda x: -3.0 if normalize_key(x) not in {"", "CNY"} else 0.0)
        scored["share_score"] -= pd.to_numeric(scored["estimated_holding_cost_bps"], errors="coerce").fillna(0.0) / 50.0
        scored = scored.sort_values(["share_score", "fund_code"], ascending=[False, True]).copy()
        winner = scored.iloc[0]
        backup = scored.iloc[1] if len(scored) >= 2 else None
        status = normalize_key(winner["cost_model_status"])
        rule_text = (
            f"持有期成本模型优先；{winner['cost_model_reason']}"
            if status == "estimated"
            else "费率字段缺失，长持优先 A 类、短持优先 C 类，并按份额类型优先级回退"
        )
        confidence = "high" if status == "estimated" and normalize_key(winner["share_class_type"]) in {"A", "C"} else "medium"
        if status != "estimated" and normalize_key(winner["share_class_type"]) not in {"A", "C"}:
            confidence = "low"
        rows.append(
            {
                "holding_scenario": scenario,
                "recommended_share_code": winner["fund_code"],
                "recommended_share_name": winner["fund_name"],
                "recommended_share_type": winner["share_class_type"],
                "backup_share_code": backup["fund_code"] if backup is not None else "",
                "backup_share_name": backup["fund_name"] if backup is not None else "",
                "backup_share_type": backup["share_class_type"] if backup is not None else "",
                "backup_estimated_holding_cost_bps": backup["estimated_holding_cost_bps"] if backup is not None else np.nan,
                "backup_cost_model_source": backup["cost_model_source"] if backup is not None else "",
                "backup_fee_snapshot_date": backup["fee_snapshot_date"] if backup is not None else "",
                "share_selection_confidence": confidence,
                "share_selection_rule": rule_text,
                "estimated_holding_cost_bps": winner["estimated_holding_cost_bps"],
                "cost_model_status": winner["cost_model_status"],
                "cost_model_reason": winner["cost_model_reason"],
                "annual_fee_bps": winner["annual_fee_bps"],
                "purchase_fee_bps": winner["purchase_fee_bps"],
                "redemption_fee_bps": winner["redemption_fee_bps"],
                "fee_snapshot_date": winner["fee_snapshot_date"],
                "cost_model_source": winner["cost_model_source"],
            }
        )
    return rows


def is_core_candidate(row: pd.Series) -> bool:
    family = normalize_key(row["object_family"])
    subgroup = normalize_key(row.get("object_subgroup"))
    label = normalize_key(row.get("object_label"))
    risk = normalize_key(row.get("risk_source_tag"))
    strategy = normalize_key(row.get("strategy_tag"))
    theme = normalize_key(row.get("theme_tag"))
    if family == "现金管理" or risk == "现金管理":
        return True
    if risk in {"同业存单", "短久期", "中长期纯债", "利率债", "政策金融债"}:
        return True
    if family == "债券类":
        return True
    if family == "固收+" and (risk in {"超低权益固收+", "低权益固收+", "二级债增强"} or subgroup in {"低权益增强", "二级债/增强收益"}):
        return True
    if family == "被动权益" and (
        strategy in {"宽基指数", "债券指数", "同业存单指数"}
        or normalize_key(row.get("passive_subpool")) in {"宽基", "债券指数", "同业存单指数"}
        or theme == "宽基"
    ):
        return True
    if family == "QDII" and any(key in label for key in ["美股_宽基", "全球_宽基", "港股_宽基", "全球债", "美元债综合"]):
        return True
    if family == "FOF" and (
        strategy == "目标风险FOF"
        or any(key in label for key in ["目标风险稳健", "目标风险平衡", "目标日期2040s"])
    ):
        return True
    return False


def is_satellite_candidate(row: pd.Series) -> bool:
    family = normalize_key(row["object_family"])
    passive_subpool = normalize_key(row.get("passive_subpool"))
    label = normalize_key(row.get("object_label"))
    risk = normalize_key(row.get("risk_source_tag"))
    strategy = normalize_key(row.get("strategy_tag"))
    if family == "主动权益":
        return True
    if family == "固收+" and risk not in {"超低权益固收+", "低权益固收+", "二级债增强"}:
        return True
    if family == "商品":
        return True
    if family == "被动权益" and (
        strategy in {"行业指数", "主题指数", "Smart Beta", "指数增强"} or passive_subpool in {"行业", "主题", "SmartBeta"}
    ):
        return True
    if family == "QDII" and not any(key in label for key in ["美股_宽基", "全球_宽基", "港股_宽基", "全球债", "美元债综合"]):
        return True
    if family == "FOF" and not any(key in label for key in ["目标风险稳健", "目标风险平衡", "目标日期2040s"]):
        return True
    return False


def build_r5_outputs(r4_winner: pd.DataFrame, r3_backup: pd.DataFrame):
    share_map = read_csv(R0_SHARE_MAP)
    observe = read_csv(R1_OBSERVE)
    passive_group = read_csv(R2_A_GROUP)[["cluster_object_id", "passive_subpool"]].copy()

    winner = r4_winner.copy()
    winner = winner.merge(passive_group, left_on="object_id", right_on="cluster_object_id", how="left")
    winner["passive_subpool"] = winner["passive_subpool"].map(normalize_key)
    winner = ensure_columns(
        winner,
        TAG_COLUMNS + ["score_template_variant", "selection_template_reason"],
    )

    share_map["master_fund_id"] = share_map["master_fund_id"].map(normalize_key)
    share_map["fund_code"] = share_map["fund_code"].map(normalize_key)
    share_map["fund_name"] = share_map["fund_name"].map(normalize_key)
    share_map["share_class_type"] = share_map["share_class_type"].fillna("").map(normalize_key)
    share_map["currency_type"] = share_map["currency_type"].fillna("").map(normalize_key)
    share_map["hedged_flag"] = share_map["hedged_flag"].map(safe_float).fillna(0.0)
    share_map["min_purchase_amount"] = share_map["min_purchase_amount"].map(safe_float)

    share_rows = []
    winner_master = winner[
        [
            "master_fund_id",
            "master_fund_code",
            "master_fund_name",
            "object_id",
            "object_label",
            "object_family",
            "object_subgroup",
            "risk_source_tag",
            "strategy_tag",
            "theme_tag",
            "tag_confidence",
            "tag_source",
            "score_template_variant",
            "selection_template_reason",
            "passive_subpool",
            "keep_rule",
            "rank_in_group",
        ]
    ].drop_duplicates()

    r3_backup = ensure_columns(r3_backup, TAG_OUTPUT_COLUMNS)
    backup_master = r3_backup[
        [
            "object_id",
            "object_label",
            "object_family",
            "risk_source_tag",
            "strategy_tag",
            "theme_tag",
            "tag_confidence",
            "tag_source",
            "tag_review_tier",
            "tag_review_priority",
            "tag_review_action",
            "tag_evidence_summary",
            "tag_review_reason",
            "backup_master_fund_code",
            "backup_master_fund_name",
            "backup_rank",
        ]
    ].drop_duplicates().copy()
    if not backup_master.empty:
        code_to_master = share_map[["master_fund_id", "fund_code"]].drop_duplicates().rename(columns={"fund_code": "backup_master_fund_code"})
        backup_master = backup_master.merge(code_to_master, on="backup_master_fund_code", how="left")
        backup_master["master_fund_code"] = backup_master["backup_master_fund_code"]
        backup_master["master_fund_name"] = backup_master["backup_master_fund_name"]
        backup_master["object_subgroup"] = ""
        backup_master["passive_subpool"] = ""
        backup_master["score_template_variant"] = ""
        backup_master["selection_template_reason"] = ""
        backup_master["keep_rule"] = "backup_keep"
        backup_master["rank_in_group"] = backup_master["backup_rank"] + 1
        backup_master = backup_master[
            [
                "master_fund_id",
                "master_fund_code",
                "master_fund_name",
                "object_id",
                "object_label",
                "object_family",
                "object_subgroup",
                "risk_source_tag",
                "strategy_tag",
                "theme_tag",
                "tag_confidence",
                "tag_source",
                "tag_review_tier",
                "tag_review_priority",
                "tag_review_action",
                "tag_evidence_summary",
                "tag_review_reason",
                "passive_subpool",
                "keep_rule",
                "rank_in_group",
            ]
        ].copy()

    share_universe = pd.concat([winner_master, backup_master], ignore_index=True, sort=False).drop_duplicates(
        ["master_fund_code", "object_id", "keep_rule"]
    )

    relevant_master_ids = set(share_universe["master_fund_id"].dropna().map(normalize_key))
    relevant_share_codes = (
        share_map.loc[share_map["master_fund_id"].map(normalize_key).isin(relevant_master_ids), "fund_code"]
        .dropna()
        .map(normalize_key)
        .unique()
        .tolist()
    )
    share_fee = fetch_fund_basic(relevant_share_codes)
    if share_fee.empty:
        share_fee = pd.DataFrame(columns=["ts_code", "m_fee", "c_fee", "min_amount"])
    share_fee = ensure_columns(share_fee, ["ts_code", "m_fee", "c_fee", "min_amount"], default=np.nan)
    share_fee = share_fee[["ts_code", "m_fee", "c_fee", "min_amount"]].drop_duplicates("ts_code")
    share_map = share_map.merge(share_fee, left_on="fund_code", right_on="ts_code", how="left")
    public_fee = fetch_public_fee_snapshot(relevant_share_codes)
    if public_fee.empty:
        public_fee = pd.DataFrame(columns=["fund_code"])
    public_fee = ensure_columns(
        public_fee,
        [
            "fund_code",
            "public_min_purchase_amount",
            "public_management_fee_bps",
            "public_custodian_fee_bps",
            "public_sales_service_fee_bps",
            "public_purchase_limit_fee_bps",
            "public_max_subscription_fee_bps",
            "xq_purchase_fee_bps",
            "xq_redemption_fee_bps_long",
            "xq_redemption_fee_bps_short",
            "xq_management_fee_bps",
            "xq_custodian_fee_bps",
            "xq_sales_service_fee_bps",
            "fee_em_purchase_fee_bps",
            "fee_em_redemption_fee_bps_long",
            "fee_em_redemption_fee_bps_short",
            "fee_em_management_fee_bps",
            "fee_em_custodian_fee_bps",
            "fee_em_sales_service_fee_bps",
            "fee_snapshot_date",
            "public_fee_sources",
        ],
    )
    share_map = share_map.merge(public_fee, on="fund_code", how="left")
    share_map["min_purchase_amount"] = (
        share_map["public_min_purchase_amount"].map(safe_float)
        .fillna(share_map["min_purchase_amount"])
        .fillna(share_map["min_amount"].map(safe_float))
    )

    for _, row in share_universe.iterrows():
        sub = share_map[share_map["master_fund_id"] == normalize_key(row["master_fund_id"])].copy()
        if sub.empty:
            share_rows.append(
                {
                    "master_fund_id": row["master_fund_id"],
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "object_id": row["object_id"],
                    "object_label": row["object_label"],
                    "object_family": row["object_family"],
                    "object_subgroup": row["object_subgroup"],
                    "risk_source_tag": row.get("risk_source_tag", ""),
                    "strategy_tag": row.get("strategy_tag", ""),
                    "theme_tag": row.get("theme_tag", ""),
                    "tag_confidence": row.get("tag_confidence", ""),
                    "tag_source": row.get("tag_source", ""),
                    "score_template_variant": row.get("score_template_variant", ""),
                    "selection_template_reason": row.get("selection_template_reason", ""),
                    "keep_rule": row["keep_rule"],
                    "rank_in_group": row["rank_in_group"],
                    "holding_scenario": "long_hold",
                    "recommended_share_code": row["master_fund_code"],
                    "recommended_share_name": row["master_fund_name"],
                    "recommended_share_type": "",
                    "backup_share_code": "",
                    "backup_share_name": "",
                    "backup_share_type": "",
                    "backup_estimated_holding_cost_bps": np.nan,
                    "backup_cost_model_source": "",
                    "backup_fee_snapshot_date": "",
                    "share_selection_confidence": "low",
                    "share_selection_rule": "缺少份额映射，仅回退主基金代码",
                    "estimated_holding_cost_bps": np.nan,
                    "cost_model_status": "rule_fallback",
                    "cost_model_reason": "缺少份额映射，无法估算持有期成本",
                    "annual_fee_bps": np.nan,
                    "purchase_fee_bps": np.nan,
                    "redemption_fee_bps": np.nan,
                    "fee_snapshot_date": "",
                    "cost_model_source": "missing_share_map",
                }
            )
            continue
        for rec in choose_shares(sub, normalize_key(row["object_family"])):
            rec.update(
                {
                    "master_fund_id": row["master_fund_id"],
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "object_id": row["object_id"],
                    "object_label": row["object_label"],
                    "object_family": row["object_family"],
                    "object_subgroup": row["object_subgroup"],
                    "risk_source_tag": row.get("risk_source_tag", ""),
                    "strategy_tag": row.get("strategy_tag", ""),
                    "theme_tag": row.get("theme_tag", ""),
                    "tag_confidence": row.get("tag_confidence", ""),
                    "tag_source": row.get("tag_source", ""),
                    "score_template_variant": row.get("score_template_variant", ""),
                    "selection_template_reason": row.get("selection_template_reason", ""),
                    "keep_rule": row["keep_rule"],
                    "rank_in_group": row["rank_in_group"],
                }
            )
            share_rows.append(rec)

    share_rec_df = ensure_columns(
        pd.DataFrame(share_rows),
        TAG_COLUMNS
        + [
            "score_template_variant",
            "selection_template_reason",
            "estimated_holding_cost_bps",
            "cost_model_status",
            "cost_model_reason",
            "backup_estimated_holding_cost_bps",
            "backup_cost_model_source",
            "backup_fee_snapshot_date",
        ]
        + FEE_OUTPUT_COLUMNS,
    )
    preferred_long = share_rec_df[share_rec_df["holding_scenario"] == "long_hold"].copy()
    preferred_short = share_rec_df[share_rec_df["holding_scenario"] == "short_hold"].copy()

    pool_rows = []

    def add_pool_row(pool_name: str, member_status: str, source_row: pd.Series, scenario: str, selection_reason: str):
        rec_table = preferred_long if scenario == "long_hold" else preferred_short
        rec = rec_table[rec_table["master_fund_code"] == source_row["master_fund_code"]]
        if rec.empty:
            return
        r = rec.iloc[0]
        pool_rows.append(
            {
                "pool_name": pool_name,
                "member_status": member_status,
                "object_id": source_row["object_id"],
                "object_label": source_row["object_label"],
                "object_family": source_row["object_family"],
                "object_subgroup": source_row["object_subgroup"],
                "risk_source_tag": source_row.get("risk_source_tag", ""),
                "strategy_tag": source_row.get("strategy_tag", ""),
                "theme_tag": source_row.get("theme_tag", ""),
                "score_template_variant": source_row.get("score_template_variant", ""),
                "master_fund_code": source_row["master_fund_code"],
                "master_fund_name": source_row["master_fund_name"],
                "recommended_share_code": r["recommended_share_code"],
                "recommended_share_name": r["recommended_share_name"],
                "holding_scenario": scenario,
                "backup_share_code": r["backup_share_code"],
                "backup_share_name": r["backup_share_name"],
                "estimated_holding_cost_bps": r.get("estimated_holding_cost_bps", np.nan),
                "cost_model_status": r.get("cost_model_status", ""),
                "keep_rule": source_row["keep_rule"],
                "rank_in_group": source_row["rank_in_group"],
                "selection_reason": selection_reason,
            }
        )

    for _, row in winner_master.iterrows():
        family = normalize_key(row["object_family"])
        keep_rule = normalize_key(row["keep_rule"])
        if family == "现金管理":
            add_pool_row("现金管理池", "active", row, "short_hold", "现金管理家族在 R4 直接保留前 5 只")
            continue
        if keep_rule in {"top1_keep", "low_gap_keep_top2", "secondary_test_top1_keep", "active_selection_top_pct"}:
            status = "review" if keep_rule == "low_gap_keep_top2" else "active"
            reason = (
                "R4 主动权益 selection_score 按 top 百分比保留并映射到长期持有推荐份额"
                if keep_rule == "active_selection_top_pct"
                else "R4 主基金优先保留清单映射到长期持有推荐份额"
            )
            add_pool_row("优选池", status, row, "long_hold", reason)
            if is_core_candidate(row):
                add_pool_row("核心配置池", status, row, "long_hold", "满足核心配置池家族/子池规则")
            elif is_satellite_candidate(row):
                add_pool_row("卫星增强池", status, row, "long_hold", "满足卫星增强池家族/子池规则")

    primary_map = winner_master[winner_master["rank_in_group"] == 1][
        ["object_id", "object_label", "object_family", "object_subgroup", "master_fund_code", "master_fund_name"]
    ].drop_duplicates()
    backup_merge = r3_backup.merge(primary_map, on=["object_id", "object_family"], how="left", suffixes=("", "_primary"))
    backup_merge = backup_merge[backup_merge["backup_eligible_flag"] == 1].copy()
    for _, row in backup_merge.iterrows():
        backup_rec = preferred_long[preferred_long["master_fund_code"] == row["backup_master_fund_code"]]
        if backup_rec.empty:
            continue
        br = backup_rec.iloc[0]
        pool_rows.append(
            {
                "pool_name": "备份替代池",
                "member_status": "review" if int(row["review_flag"]) == 1 else "active",
                "object_id": row["object_id"],
                "object_label": row["object_label"],
                "object_family": row["object_family"],
                "object_subgroup": "",
                "risk_source_tag": row.get("risk_source_tag", ""),
                "strategy_tag": row.get("strategy_tag", ""),
                "theme_tag": row.get("theme_tag", ""),
                "score_template_variant": "",
                "master_fund_code": row["backup_master_fund_code"],
                "master_fund_name": row["backup_master_fund_name"],
                "recommended_share_code": br["recommended_share_code"],
                "recommended_share_name": br["recommended_share_name"],
                "holding_scenario": "long_hold",
                "backup_share_code": br["backup_share_code"],
                "backup_share_name": br["backup_share_name"],
                "estimated_holding_cost_bps": br.get("estimated_holding_cost_bps", np.nan),
                "cost_model_status": br.get("cost_model_status", ""),
                "keep_rule": "backup_keep",
                "rank_in_group": row["backup_rank"] + 1,
                "selection_reason": f"作为 {row['primary_master_fund_code']} 的同对象组备份替代",
            }
        )

    observe_rows = []
    observe_min = observe[
        [
            "master_fund_id",
            "master_fund_code",
            "master_fund_name",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "classification_status",
        ]
    ].drop_duplicates().copy()
    for _, row in observe_min.iterrows():
        sub = share_map[share_map["master_fund_id"] == normalize_key(row["master_fund_id"])].copy()
        if sub.empty:
            rec_code = row["master_fund_code"]
            rec_name = row["master_fund_name"]
        else:
            rec = choose_shares(sub, normalize_key(row["r1_hard_class_lv1"]))
            pick = next((x for x in rec if x["holding_scenario"] == "long_hold"), rec[0])
            rec_code = pick["recommended_share_code"]
            rec_name = pick["recommended_share_name"]
        observe_rows.append(
            {
                "pool_name": "观察池",
                "member_status": "observation",
                "object_id": "",
                "object_label": "",
                "object_family": row["r1_hard_class_lv1"],
                "object_subgroup": row["r1_hard_class_lv2"],
                "risk_source_tag": "",
                "strategy_tag": "",
                "theme_tag": "",
                "score_template_variant": "",
                "master_fund_code": row["master_fund_code"],
                "master_fund_name": row["master_fund_name"],
                "recommended_share_code": rec_code,
                "recommended_share_name": rec_name,
                "holding_scenario": "long_hold",
                "backup_share_code": "",
                "backup_share_name": "",
                "estimated_holding_cost_bps": np.nan,
                "cost_model_status": "",
                "keep_rule": "observe_keep",
                "rank_in_group": np.nan,
                "selection_reason": "R1 样本层级为 observe，进入观察池",
            }
        )

    pool_df = ensure_columns(
        pd.concat([pd.DataFrame(pool_rows), pd.DataFrame(observe_rows)], ignore_index=True, sort=False),
        ["risk_source_tag", "strategy_tag", "theme_tag", "score_template_variant", "estimated_holding_cost_bps", "cost_model_status"],
    )
    summary_df = (
        pool_df.groupby("pool_name", as_index=False)
        .agg(member_count=("master_fund_code", "count"), unique_master_fund_count=("master_fund_code", "nunique"))
        .sort_values("pool_name")
    )

    return share_rec_df, pool_df, summary_df


def main():
    members, pending_active = build_object_members()
    noncash_codes = members["master_fund_code"].dropna().map(normalize_key).unique().tolist()
    nav_3y = weekly_nav_matrix(noncash_codes, RET_START_3Y)
    returns_3y = returns_from_nav(nav_3y)
    returns_1y = returns_3y.loc[returns_3y.index >= pd.Timestamp(RET_START_1Y)].copy()

    r3_detail, r3_summary, r3_rep, r3_backup, r3_low_conf, r3_threshold = build_r3_outputs(
        members,
        pending_active,
        returns_1y,
        returns_3y,
    )

    write_csv(r3_threshold, R3_DATA_DIR / "R3_场外基金分家族稳定性阈值_首版.csv")
    write_csv(r3_summary, R3_DATA_DIR / "R3_场外基金对象稳定性摘要_首版.csv")
    write_csv(r3_detail, R3_DATA_DIR / "R3_场外基金成员验证明细_首版.csv")
    write_csv(r3_rep, R3_DATA_DIR / "R3_场外基金代表清单_首版.csv")
    write_csv(r3_backup, R3_DATA_DIR / "R3_场外基金备份替代清单_首版.csv")
    write_csv(r3_low_conf, R3_DATA_DIR / "R3_场外基金低置信度对象清单_首版.csv")

    r4_universe = build_r4_inputs(r3_detail, r3_summary)
    all_codes = r4_universe["master_fund_code"].dropna().map(normalize_key).unique().tolist()
    nav_r4_3y = weekly_nav_matrix(all_codes, RET_START_3Y)
    returns_r4_3y = returns_from_nav(nav_r4_3y)
    returns_r4_1y = returns_r4_3y.loc[returns_r4_3y.index >= pd.Timestamp(RET_START_1Y)].copy()
    r4_objects, r4_rank, r4_summary, r4_winner, r4_low_conf, r4_template = build_r4_outputs(
        r4_universe,
        returns_r4_1y,
        returns_r4_3y,
    )

    write_csv(r4_template, R4_DATA_DIR / "R4_场外基金家族评分模板矩阵_首版.csv")
    write_csv(r4_objects, R4_DATA_DIR / "R4_场外基金主基金评分对象清单_首版.csv")
    write_csv(r4_rank, R4_DATA_DIR / "R4_场外基金主基金评分明细_首版.csv")
    write_csv(r4_rank, R4_DATA_DIR / "R4_场外基金主基金组内排名_首版.csv")
    write_csv(r4_summary, R4_DATA_DIR / "R4_场外基金主基金组摘要_首版.csv")
    write_csv(r4_winner, R4_DATA_DIR / "R4_场外基金主基金优先保留清单_首版.csv")
    write_csv(r4_low_conf, R4_DATA_DIR / "R4_场外基金低置信度主基金清单_首版.csv")

    share_rec, pool_map, pool_summary = build_r5_outputs(r4_winner, r3_backup)
    write_csv(share_rec, R5_DATA_DIR / "R5_场外基金份额推荐清单_首版.csv")
    write_csv(pool_map, R5_DATA_DIR / "R5_场外基金池层映射表_首版.csv")
    write_csv(pool_summary, R5_DATA_DIR / "R5_场外基金池层摘要_首版.csv")
    for pool_name, file_name in [
        ("现金管理池", "R5_场外基金现金管理池清单_首版.csv"),
        ("核心配置池", "R5_场外基金核心配置池清单_首版.csv"),
        ("优选池", "R5_场外基金优选池清单_首版.csv"),
        ("卫星增强池", "R5_场外基金卫星增强池清单_首版.csv"),
        ("备份替代池", "R5_场外基金备份替代池清单_首版.csv"),
        ("观察池", "R5_场外基金观察池清单_首版.csv"),
    ]:
        write_csv(pool_map[pool_map["pool_name"] == pool_name].copy(), R5_DATA_DIR / file_name)

    print("r3_objects=", len(r3_summary))
    print("r3_representatives=", len(r3_rep))
    print("r3_backups=", len(r3_backup))
    print("r4_winners=", len(r4_winner))
    print("r5_pool_rows=", len(pool_map))


if __name__ == "__main__":
    args = parse_args()
    if args.score_end != SCORE_END:
        SCORE_END = args.score_end
        RET_START_3Y = trailing_window_start(SCORE_END, 3)
        RET_START_1Y = trailing_window_start(SCORE_END, 1)
    main()
