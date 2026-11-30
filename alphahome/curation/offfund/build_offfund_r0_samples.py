import argparse
import hashlib
import os
import re
import warnings
from dataclasses import dataclass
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


DATA_ROOT = resolve_data_root()
DATA_DIR = DATA_ROOT / "r0" / "data"


def default_as_of_date() -> str:
    return os.environ["OFFFUND_SNAPSHOT_DATE"]


def query_dataframe(sql: str, params=None) -> pd.DataFrame:
    with psycopg2.connect(ALPHADB_URL) as conn:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message="pandas only supports SQLAlchemy connectable",
                category=UserWarning,
            )
            return pd.read_sql_query(sql, conn, params=params)


def write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")


@dataclass(frozen=True)
class OutputPaths:
    master_table: Path
    share_map: Path
    core_list: Path
    observe_list: Path
    exclude_list: Path


def build_output_paths(tag: str) -> OutputPaths:
    return OutputPaths(
        master_table=DATA_DIR / f"R0_场外基金统一样本主表_{tag}.csv",
        share_map=DATA_DIR / f"R0_场外基金份额映射表_{tag}.csv",
        core_list=DATA_DIR / f"R0_场外基金主样本清单_{tag}.csv",
        observe_list=DATA_DIR / f"R0_场外基金观察样本清单_{tag}.csv",
        exclude_list=DATA_DIR / f"R0_场外基金排除样本清单_{tag}.csv",
    )


def active_fund_basic_filter(alias: str = "") -> str:
    prefix = f"{alias}." if alias else ""
    return f"""
        {prefix}market = 'O'
        and {prefix}found_date <= %(as_of_date)s
        and ({prefix}delist_date is null or {prefix}delist_date > %(as_of_date)s)
    """


def fetch_fund_basic(as_of_date: str) -> pd.DataFrame:
    return query_dataframe(
        f"""
        select
            ts_code,
            name,
            management,
            custodian,
            fund_type,
            invest_type,
            type,
            found_date::date as found_date,
            due_date::date as due_date,
            issue_date::date as issue_date,
            delist_date::date as delist_date,
            issue_amount::float8 as issue_amount,
            m_fee::float8 as m_fee,
            c_fee::float8 as c_fee,
            min_amount::float8 as min_amount,
            benchmark,
            status,
            market
        from tushare.fund_basic
        where {active_fund_basic_filter()}
        """,
        {"as_of_date": as_of_date},
    )


def fetch_nav_observations(as_of_date: str) -> pd.DataFrame:
    start_1y = (pd.Timestamp(as_of_date) - pd.DateOffset(years=1) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    return query_dataframe(
        f"""
        select
            ts_code,
            count(*) filter (
                where nav_date >= %(start_1y)s
                  and nav_date <= %(as_of_date)s
            ) as nav_obs_1y,
            max(nav_date) filter (
                where nav_date <= %(as_of_date)s
            )::date as latest_nav_date
        from tushare.fund_nav
        where ts_code in (
            select ts_code
            from tushare.fund_basic
            where {active_fund_basic_filter()}
        )
        group by ts_code
        """,
        {"start_1y": start_1y, "as_of_date": as_of_date},
    )


def fetch_nav_latest(as_of_date: str) -> pd.DataFrame:
    return query_dataframe(
        f"""
        select distinct on (ts_code)
            ts_code,
            nav_date::date as latest_nav_date_dup,
            unit_nav::float8 as latest_unit_nav,
            adj_nav::float8 as latest_adj_nav,
            total_netasset::float8 as latest_total_netasset
        from tushare.fund_nav
        where ts_code in (
            select ts_code
            from tushare.fund_basic
            where {active_fund_basic_filter()}
        )
          and nav_date <= %(as_of_date)s
        order by ts_code, nav_date desc
        """,
        {"as_of_date": as_of_date},
    )


def fetch_share_latest(as_of_date: str) -> pd.DataFrame:
    return query_dataframe(
        f"""
        select distinct on (ts_code)
            ts_code,
            trade_date::date as share_date,
            fd_share::float8 as fd_share
        from tushare.fund_share
        where ts_code in (
            select ts_code
            from tushare.fund_basic
            where {active_fund_basic_filter()}
        )
          and trade_date <= %(as_of_date)s
        order by ts_code, trade_date desc
        """,
        {"as_of_date": as_of_date},
    )


def fetch_manager_current(as_of_date: str) -> pd.DataFrame:
    return query_dataframe(
        f"""
        select
            ts_code,
            count(*) filter (
                where begin_date <= %(as_of_date)s
                  and (end_date is null or end_date > %(as_of_date)s)
            ) as active_manager_count,
            max(begin_date) filter (
                where begin_date <= %(as_of_date)s
                  and (end_date is null or end_date > %(as_of_date)s)
            )::date as latest_active_manager_begin_date
        from tushare.fund_manager
        where ts_code in (
            select ts_code
            from tushare.fund_basic
            where {active_fund_basic_filter()}
        )
        group by ts_code
        """,
        {"as_of_date": as_of_date},
    )


def parse_share_name(name: str) -> tuple[str, str, str, int]:
    text = (name or "").strip()
    hedged_flag = int("对冲" in text)

    bracket_match = re.search(r"([A-Z])\((美元现汇|美元现钞|人民币|美元|港币)\)$", text)
    if bracket_match:
        return text[: bracket_match.start()].strip(), bracket_match.group(1), bracket_match.group(2), hedged_flag

    currency_type = ""
    for token in ["美元现汇", "美元现钞", "人民币", "美元", "港币"]:
        if text.endswith(token):
            currency_type = token
            text = text[: -len(token)].strip()
            break

    share_class_type = ""
    if re.search(r"[A-Z]$", text) and not re.search(r"(ETF|LOF|QDII)$", text):
        share_class_type = text[-1]
        text = text[:-1].strip()

    return text, share_class_type, currency_type, hedged_flag


def build_master_fund_id(master_key: str) -> str:
    digest = hashlib.md5(master_key.encode("utf-8")).hexdigest()[:12].upper()
    return f"OFM_{digest}"


def build_share_class_id(fund_code: str) -> str:
    return f"OFS_{fund_code}"


def classify_qdii_candidate(name: str, fund_type: str, currency_type: str) -> bool:
    text = name or ""
    if fund_type in {"QDII", "商品型", "另类投资型"}:
        return True
    if currency_type in {"美元现汇", "美元现钞", "美元", "港币"}:
        return True
    if "QDII" in text:
        return True
    if text.startswith("恒生前海"):
        return False
    if "港股通" in text or "A股国际通" in text:
        return False
    patterns = [
        r"纳斯达克",
        r"标普",
        r"道琼斯",
        r"MSCI",
        r"日经",
        r"德国",
        r"DAX",
        r"法国",
        r"欧洲",
        r"美国",
        r"全球",
        r"海外",
        r"新兴市场",
        r"印度",
        r"越南",
        r"富时100",
        r"REITs",
        r"美元债",
        r"原油",
        r"黄金",
        r"石油",
        r"天然气",
        r"恒生科技",
        r"恒生互联网科技业",
        r"恒生H股",
        r"恒生中国企业",
        r"恒生中国央企",
        r"恒生医疗保健",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def preferred_share_rank(share_class_type: str, fund_code: str) -> tuple[int, str]:
    order = {
        "": 0,
        "A": 1,
        "Y": 2,
        "E": 3,
        "I": 4,
        "B": 5,
        "D": 6,
        "F": 7,
        "H": 8,
        "R": 9,
        "C": 10,
    }
    return order.get((share_class_type or "").strip(), 99), fund_code


def share_holding_hint(share_class_type: str, c_fee: float) -> str:
    share_class = (share_class_type or "").strip().upper()
    if share_class == "C" or (pd.notna(c_fee) and float(c_fee) > 0):
        return "short_hold"
    if share_class in {"A", "Y", "E", "I", "B", "D", "F", "H", "R"}:
        return "long_hold"
    return "review"


def observe_reason(row: pd.Series) -> str:
    reasons: list[str] = []
    if float(row["history_months"]) < 12:
        reasons.append("历史不足12个月")
    if int(row["data_complete_flag"]) == 0:
        reasons.append("近1年净值覆盖不足或最新净值陈旧")
    if row["classification_status"] == "indicative":
        reasons.append("分类证据仍为indicative")
    if row["fund_family"] == "active_mixed_candidate":
        reasons.append("混合基金需在R1区分主动权益与固收+")
    if row["fund_family"] == "qdii":
        reasons.append("QDII/QDII候选需在R1复核")
    if row["fund_family"] == "fof":
        reasons.append("FOF/养老需在R1单列处理")
    return "；".join(dict.fromkeys(reasons)) or "待进一步复核"


def core_reason(row: pd.Series) -> str:
    return "研究范围内，历史满12个月，净值覆盖充分，且基础分类已达到verified"


def expected_recheck_date(row: pd.Series, as_of_date: pd.Timestamp) -> str:
    if float(row["history_months"]) < 12 and pd.notna(row["inception_date"]):
        inception = pd.Timestamp(row["inception_date"])
        target = inception + pd.DateOffset(months=12)
        target = target + pd.offsets.MonthEnd(0)
        return target.strftime("%Y-%m-%d")
    if int(row["data_complete_flag"]) == 0:
        return (as_of_date + pd.offsets.MonthEnd(1)).strftime("%Y-%m-%d")
    return (as_of_date + pd.offsets.QuarterEnd(1)).strftime("%Y-%m-%d")


def build_share_level_frame(as_of_date: str) -> pd.DataFrame:
    fund_basic = fetch_fund_basic(as_of_date)
    nav_obs = fetch_nav_observations(as_of_date)
    nav_latest = fetch_nav_latest(as_of_date)
    share_latest = fetch_share_latest(as_of_date)
    manager_current = fetch_manager_current(as_of_date)

    df = fund_basic.merge(nav_obs, on="ts_code", how="left")
    df = df.merge(nav_latest, on="ts_code", how="left")
    df = df.merge(share_latest, on="ts_code", how="left")
    df = df.merge(manager_current, on="ts_code", how="left")

    df = df.rename(columns={"ts_code": "fund_code", "name": "fund_name"})
    parsed = df["fund_name"].apply(parse_share_name).apply(pd.Series)
    parsed.columns = ["base_name", "share_class_type", "currency_type", "hedged_flag"]
    df = pd.concat([df, parsed], axis=1)

    df["management"] = df["management"].fillna("")
    df["master_key"] = df["management"] + "|" + df["base_name"]
    df["master_fund_id"] = df["master_key"].map(build_master_fund_id)
    df["share_class_id"] = df["fund_code"].map(build_share_class_id)

    as_of = pd.Timestamp(as_of_date)
    df["found_date"] = pd.to_datetime(df["found_date"], errors="coerce")
    df["latest_nav_date"] = pd.to_datetime(df["latest_nav_date"], errors="coerce")
    df["history_months"] = (
        (as_of.year - df["found_date"].dt.year) * 12 + (as_of.month - df["found_date"].dt.month)
    ).fillna(0).clip(lower=0)

    df["is_etf_link"] = df["fund_name"].str.contains("ETF联接", na=False)
    df["is_etf_body"] = df["fund_name"].str.contains("ETF", na=False) & ~df["is_etf_link"]
    df["is_fof"] = df["fund_name"].str.contains(r"FOF|养老目标|目标日期|目标风险", regex=True, na=False)
    df["is_qdii_candidate"] = df.apply(
        lambda row: classify_qdii_candidate(
            name=row["fund_name"],
            fund_type=row["fund_type"],
            currency_type=row["currency_type"],
        ),
        axis=1,
    )
    df["is_money"] = df["fund_type"].eq("货币市场型")
    df["is_bond"] = df["fund_type"].eq("债券型")
    df["is_stock_passive"] = df["fund_type"].eq("股票型") & df["invest_type"].isin(["被动指数型", "增强指数型"])
    df["is_stock_active"] = df["fund_type"].eq("股票型") & ~df["invest_type"].isin(["被动指数型", "增强指数型"])
    df["is_mixed"] = df["fund_type"].eq("混合型")
    df["research_scope"] = np.where(df["is_etf_body"], "out_scope", "in_scope")

    hard_class_lv1: list[str] = []
    hard_class_lv2: list[str] = []
    fund_family: list[str] = []
    classification_status: list[str] = []
    classification_evidence: list[str] = []
    include_reason: list[str] = []
    exclude_reason: list[str] = []

    for _, row in df.iterrows():
        if row["research_scope"] == "out_scope":
            hard_class_lv1.append("特殊/观察")
            hard_class_lv2.append("场内ETF映射份额")
            fund_family.append("out_scope")
            classification_status.append("observation")
            classification_evidence.append("name_keyword")
            include_reason.append("")
            exclude_reason.append("场内ETF本体映射到.OF，不纳入场外基金池主体系")
            continue

        if row["is_fof"]:
            hard_class_lv1.append("FOF")
            if "养老" in row["fund_name"] or "目标" in row["fund_name"]:
                hard_class_lv2.append("养老FOF")
            else:
                hard_class_lv2.append("普通FOF")
            fund_family.append("fof")
            classification_status.append("indicative")
            classification_evidence.append("name_keyword+fund_basic")
            include_reason.append("FOF/养老类产品纳入R1单列研究")
            exclude_reason.append("")
            continue

        if row["is_money"]:
            hard_class_lv1.append("现金管理")
            hard_class_lv2.append("货币基金")
            fund_family.append("cash_mgmt")
            classification_status.append("verified")
            classification_evidence.append("fund_basic.fund_type")
            include_reason.append("现金管理类作为正式基础家族纳入首轮研究")
            exclude_reason.append("")
            continue

        if row["is_stock_passive"]:
            hard_class_lv1.append("QDII" if row["is_qdii_candidate"] else "被动权益")
            if row["is_qdii_candidate"]:
                hard_class_lv2.append("海外指数工具")
                fund_family.append("qdii")
                classification_status.append("indicative")
                classification_evidence.append("name_keyword+currency_type")
                include_reason.append("跨境指数工具纳入R1复核")
            else:
                if row["is_etf_link"]:
                    hard_class_lv2.append("ETF联接")
                elif row["invest_type"] == "增强指数型":
                    hard_class_lv2.append("指数增强")
                else:
                    hard_class_lv2.append("场外指数基金")
                fund_family.append("passive_equity")
                classification_status.append("verified")
                classification_evidence.append("fund_basic.fund_type+invest_type")
                include_reason.append("被动权益基础分类清晰，可直接进入首轮正式研究")
            exclude_reason.append("")
            continue

        if row["is_stock_active"]:
            hard_class_lv1.append("QDII" if row["is_qdii_candidate"] else "主动权益")
            hard_class_lv2.append("海外权益" if row["is_qdii_candidate"] else "普通股票")
            fund_family.append("qdii" if row["is_qdii_candidate"] else "active_equity")
            classification_status.append("indicative" if row["is_qdii_candidate"] else "verified")
            classification_evidence.append(
                "name_keyword+currency_type" if row["is_qdii_candidate"] else "fund_basic.fund_type+invest_type"
            )
            include_reason.append("主动股票基金纳入首轮研究")
            exclude_reason.append("")
            continue

        if row["is_bond"]:
            if row["is_qdii_candidate"]:
                hard_class_lv1.append("QDII")
                hard_class_lv2.append("海外债/美元债")
                fund_family.append("qdii")
                classification_status.append("indicative")
                classification_evidence.append("name_keyword+currency_type")
                include_reason.append("跨境债券类产品纳入R1复核")
            else:
                hard_class_lv1.append("债券类")
                hard_class_lv2.append("债券指数" if row["invest_type"] in {"被动指数型", "增强指数型"} else "普通债券")
                fund_family.append("bond")
                classification_status.append("verified")
                classification_evidence.append("fund_basic.fund_type+invest_type")
                include_reason.append("债券类基础分类清晰，可直接进入首轮正式研究")
            exclude_reason.append("")
            continue

        if row["fund_type"] in {"商品型", "另类投资型", "QDII"}:
            hard_class_lv1.append("QDII")
            if row["fund_type"] == "商品型":
                hard_class_lv2.append("商品")
            elif row["fund_type"] == "另类投资型":
                hard_class_lv2.append("另类/商品")
            else:
                hard_class_lv2.append("跨境工具")
            fund_family.append("qdii")
            classification_status.append("indicative")
            classification_evidence.append("fund_basic.fund_type")
            include_reason.append("商品/跨境类产品纳入R1复核")
            exclude_reason.append("")
            continue

        if row["is_mixed"]:
            hard_class_lv1.append("主动权益")
            if row["is_qdii_candidate"]:
                hard_class_lv2.append("海外混合/多资产候选")
                fund_family.append("qdii")
                classification_status.append("indicative")
                classification_evidence.append("name_keyword+currency_type")
                include_reason.append("跨境混合类产品纳入R1复核")
            else:
                hard_class_lv2.append("固收+候选" if "债" in str(row["benchmark"]) else "偏股混合/灵活配置")
                fund_family.append("active_mixed_candidate")
                classification_status.append("indicative")
                classification_evidence.append("fund_basic.fund_type+invest_type+benchmark")
                include_reason.append("混合基金先纳入R1细分主动权益/固收+")
            exclude_reason.append("")
            continue

        hard_class_lv1.append("特殊/观察")
        hard_class_lv2.append("待判定")
        fund_family.append("special")
        classification_status.append("observation")
        classification_evidence.append("fund_basic")
        include_reason.append("基础字段仍不足，先纳入观察范围")
        exclude_reason.append("")

    df["hard_class_lv1"] = hard_class_lv1
    df["hard_class_lv2"] = hard_class_lv2
    df["fund_family"] = fund_family
    df["classification_status"] = classification_status
    df["classification_evidence"] = classification_evidence
    df["evidence_source"] = "alphaDB:tushare.fund_basic"
    df["evidence_date"] = as_of.date()
    df["theme_flag_verified"] = 0
    df["soft_flag_theme"] = ""
    df["soft_flag_esg"] = ""
    df["include_reason"] = include_reason
    df["exclude_reason"] = exclude_reason
    df["data_complete_flag"] = (
        (df["nav_obs_1y"].fillna(0) >= 60) & (df["latest_nav_date"] >= as_of - pd.Timedelta(days=30))
    ).astype(int)
    df["subscription_status"] = "unknown"
    df["mapping_complete_flag"] = 1
    df["sample_tier"] = "observe"
    df.loc[df["research_scope"] == "out_scope", "sample_tier"] = "exclude"
    df.loc[
        (df["research_scope"] == "in_scope")
        & (df["history_months"] >= 12)
        & (df["data_complete_flag"] == 1)
        & (df["classification_status"] == "verified"),
        "sample_tier",
    ] = "core"
    df["eligibility_flag"] = (df["sample_tier"] == "core").astype(int)
    df["purchase_channel_flag"] = "unknown"
    df["purchase_fee_rule"] = ""
    df["redemption_fee_rule"] = ""
    df["share_status"] = "normal"
    df["recommended_holding_type"] = df.apply(
        lambda row: share_holding_hint(row["share_class_type"], row["c_fee"]),
        axis=1,
    )
    df["note"] = np.where(
        df["is_qdii_candidate"],
        "存在跨境/外币特征，需在R1复核",
        "",
    )
    df["last_updated"] = as_of.strftime("%Y-%m-%d")
    return df


def aggregate_status(values: pd.Series) -> str:
    rank = {"observation": 0, "indicative": 1, "verified": 2}
    inverse = {value: key for key, value in rank.items()}
    min_rank = min(rank.get(str(value), 0) for value in values.fillna("observation"))
    return inverse[min_rank]


def pick_representative(group: pd.DataFrame) -> pd.Series:
    ordered = group.copy()
    ordered["rep_rank"] = ordered.apply(
        lambda row: preferred_share_rank(row["share_class_type"], row["fund_code"]),
        axis=1,
    )
    ordered = ordered.sort_values(["rep_rank", "fund_code"])
    return ordered.iloc[0]


def build_master_level_frame(share_df: pd.DataFrame, as_of_date: str) -> pd.DataFrame:
    as_of = pd.Timestamp(as_of_date)
    rows: list[dict] = []

    for master_fund_id, group in share_df.groupby("master_fund_id"):
        rep = pick_representative(group)
        inception_date = group["found_date"].min()
        history_months = int(group["history_months"].max())
        data_complete_flag = int(group["data_complete_flag"].max())
        research_scope = "out_scope" if (group["research_scope"] == "out_scope").all() else "in_scope"
        classification_status = aggregate_status(group["classification_status"])
        sample_tier = "exclude"
        if research_scope == "in_scope":
            if history_months >= 12 and data_complete_flag == 1 and classification_status == "verified":
                sample_tier = "core"
            else:
                sample_tier = "observe"

        rows.append(
            {
                "master_fund_id": master_fund_id,
                "master_fund_code": rep["fund_code"],
                "master_fund_name": rep["base_name"],
                "invest_type": rep["fund_type"],
                "operate_type": rep["type"],
                "manager_name": rep["management"],
                "inception_date": inception_date.date().isoformat() if pd.notna(inception_date) else "",
                "history_months": history_months,
                "fund_family": rep["fund_family"],
                "hard_class_lv1": rep["hard_class_lv1"],
                "hard_class_lv2": rep["hard_class_lv2"],
                "soft_flag_theme": "",
                "soft_flag_esg": "",
                "classification_status": classification_status,
                "classification_evidence": rep["classification_evidence"],
                "evidence_source": rep["evidence_source"],
                "evidence_date": as_of.strftime("%Y-%m-%d"),
                "theme_flag_verified": 0,
                "research_scope": research_scope,
                "sample_tier": sample_tier,
                "eligibility_flag": int(sample_tier == "core"),
                "data_complete_flag": data_complete_flag,
                "subscription_status": "unknown",
                "include_reason": core_reason(rep) if sample_tier == "core" else observe_reason(rep),
                "exclude_reason": rep["exclude_reason"] if sample_tier == "exclude" else "",
                "note": f"share_class_count={group['fund_code'].nunique()}",
                "last_updated": as_of.strftime("%Y-%m-%d"),
            }
        )

    master_df = pd.DataFrame(rows)
    master_df = master_df.sort_values(["sample_tier", "hard_class_lv1", "master_fund_name", "master_fund_code"]).copy()
    return master_df


def build_share_map_frame(share_df: pd.DataFrame) -> pd.DataFrame:
    out = share_df[
        [
            "share_class_id",
            "master_fund_id",
            "fund_code",
            "fund_name",
            "share_class_type",
            "currency_type",
            "hedged_flag",
            "purchase_channel_flag",
            "purchase_fee_rule",
            "redemption_fee_rule",
            "min_amount",
            "share_status",
            "recommended_holding_type",
            "note",
            "last_updated",
        ]
    ].copy()
    out = out.rename(
        columns={
            "min_amount": "min_purchase_amount",
        }
    )
    out["sales_service_fee"] = np.nan
    out.loc[out["share_class_type"] == "C", "note"] = out["note"].replace("", np.nan).fillna(
        "C类份额销售服务费待补合同/招募说明书"
    )
    out = out.sort_values(["master_fund_id", "fund_code"]).copy()
    return out


def build_core_list(master_df: pd.DataFrame) -> pd.DataFrame:
    out = master_df[master_df["sample_tier"] == "core"][
        [
            "master_fund_id",
            "master_fund_name",
            "fund_family",
            "hard_class_lv1",
            "hard_class_lv2",
            "classification_status",
            "history_months",
            "eligibility_flag",
            "include_reason",
            "data_complete_flag",
            "last_updated",
        ]
    ].copy()
    out = out.rename(columns={"include_reason": "core_reason", "data_complete_flag": "data_ready_note"})
    out["data_ready_note"] = np.where(out["data_ready_note"] == 1, "净值覆盖可用", "净值覆盖待补")
    return out.sort_values(["hard_class_lv1", "hard_class_lv2", "master_fund_name"]).copy()


def build_observe_list(master_df: pd.DataFrame, as_of_date: str) -> pd.DataFrame:
    observe = master_df[master_df["sample_tier"] == "observe"].copy()
    observe["expected_recheck_date"] = observe.apply(
        lambda row: expected_recheck_date(row, pd.Timestamp(as_of_date)),
        axis=1,
    )
    observe["can_promote_to_core"] = np.where(observe["research_scope"] == "in_scope", "yes", "no")
    out = observe[
        [
            "master_fund_id",
            "master_fund_name",
            "fund_family",
            "classification_status",
            "include_reason",
            "expected_recheck_date",
            "can_promote_to_core",
            "note",
            "last_updated",
        ]
    ].copy()
    out = out.rename(columns={"include_reason": "observe_reason"})
    return out.sort_values(["fund_family", "master_fund_name"]).copy()


def build_exclude_list(master_df: pd.DataFrame) -> pd.DataFrame:
    exclude = master_df[master_df["sample_tier"] == "exclude"].copy()
    exclude["can_revisit"] = np.where(exclude["research_scope"] == "out_scope", "no", "yes")
    exclude["revisit_condition"] = np.where(
        exclude["research_scope"] == "out_scope",
        "仅在项目范围扩展到场内ETF映射份额时重评",
        "补齐映射或基础字段后可重评",
    )
    out = exclude[
        [
            "master_fund_id",
            "master_fund_name",
            "fund_family",
            "exclude_reason",
            "can_revisit",
            "revisit_condition",
            "note",
            "last_updated",
        ]
    ].copy()
    return out.sort_values(["fund_family", "master_fund_name"]).copy()


def main() -> None:
    parser = argparse.ArgumentParser(description="Build off-exchange fund R0 sample tables.")
    parser.add_argument("--as-of-date", default=default_as_of_date(), help="Snapshot date in YYYY-MM-DD format.")
    parser.add_argument("--tag", default="首版", help="Output file tag, for example 首版 or 202603.")
    args = parser.parse_args()

    outputs = build_output_paths(args.tag)
    share_df = build_share_level_frame(args.as_of_date)
    master_df = build_master_level_frame(share_df, args.as_of_date)
    share_map_df = build_share_map_frame(share_df)
    core_df = build_core_list(master_df)
    observe_df = build_observe_list(master_df, args.as_of_date)
    exclude_df = build_exclude_list(master_df)

    write_csv(master_df, outputs.master_table)
    write_csv(share_map_df, outputs.share_map)
    write_csv(core_df, outputs.core_list)
    write_csv(observe_df, outputs.observe_list)
    write_csv(exclude_df, outputs.exclude_list)

    print(f"as_of_date={args.as_of_date}")
    print(f"share_classes={len(share_df)}")
    print(f"master_funds={len(master_df)}")
    print(f"share_sample_tier={share_df['sample_tier'].value_counts().to_dict()}")
    print(f"master_sample_tier={master_df['sample_tier'].value_counts().to_dict()}")
    print(f"fund_family_top10={master_df['fund_family'].value_counts().head(10).to_dict()}")
    print(f"output_master_table={outputs.master_table.relative_to(ROOT)}")
    print(f"output_share_map={outputs.share_map.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
