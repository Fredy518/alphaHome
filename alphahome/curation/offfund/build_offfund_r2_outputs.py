import argparse
import os
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
from sklearn.cluster import KMeans
from sklearn.metrics import adjusted_rand_score, silhouette_score
from sklearn.preprocessing import StandardScaler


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


def resolve_return_end() -> str:
    return os.environ["OFFFUND_RETURN_END"]


def trailing_window_start(end_date: str, years: int) -> str:
    return (pd.Timestamp(end_date) - pd.DateOffset(years=years) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")


DATA_ROOT = resolve_data_root()
R1_CORE = DATA_ROOT / "r1" / "data" / "R1_场外基金主样本清单_首版.csv"
R2_DATA_DIR = DATA_ROOT / "r2" / "data"

RETURN_END = resolve_return_end()
RETURN_START_1Y = trailing_window_start(RETURN_END, 1)
RETURN_START_3Y = trailing_window_start(RETURN_END, 3)
ACTIVE_SAMPLE_CAP = 900
ACTIVE_K_RANGE = list(range(5, 10))
ACTIVE_SEEDS = [7, 19, 42]
ACTIVE_MIN_RETURN_OBS = 40
ACTIVE_QUANT_STRONG_TIER = "strong"
ACTIVE_QUANT_STRATEGY_SUBGROUP = "量化主动"
ACTIVE_QUANT_SUBCLUSTER_SUFFIX = "_Q"
ACTIVE_QUANT_SUBCLUSTER_MIN_COUNT = 40
ACTIVE_QUANT_SUBCLUSTER_MIN_SHARE = 0.10
ACTIVE_QUANT_SUBCLUSTER_MIN_RETURN_COUNT = 40
ACTIVE_INDUSTRY_DATA_SOURCE = os.environ.get("OFFFUND_ACTIVE_INDUSTRY_SOURCE", "sw")
ACTIVE_INDUSTRY_FEATURE_CAP = int(os.environ.get("OFFFUND_ACTIVE_INDUSTRY_FEATURE_CAP", "30"))
ACTIVE_TOP_HOLDING_PROFILE_WEIGHT = float(os.environ.get("OFFFUND_ACTIVE_TOP_HOLDING_WEIGHT", "0.45"))
ACTIVE_FULL_HOLDING_PROFILE_WEIGHT = float(os.environ.get("OFFFUND_ACTIVE_FULL_HOLDING_WEIGHT", "0.55"))
ACTIVE_HOLDING_QUERY_CHUNK_SIZE = int(os.environ.get("OFFFUND_ACTIVE_HOLDING_QUERY_CHUNK_SIZE", "500"))
ACTIVE_INDUSTRY_LOOKUP_CHUNK_SIZE = int(os.environ.get("OFFFUND_ACTIVE_INDUSTRY_LOOKUP_CHUNK_SIZE", "3000"))
ACTIVE_CLUSTER_MODE = os.environ.get("OFFFUND_ACTIVE_CLUSTER_MODE", "sector_theme_v2")
ACTIVE_RULE_CLUSTER_MODES = {"rule_theme_v1", "sector_theme_v2"}
ACTIVE_ROTATION_TOP1_MAX_WEIGHT = float(os.environ.get("OFFFUND_ACTIVE_ROTATION_TOP1_MAX_WEIGHT", "0.32"))
ACTIVE_ROTATION_TOP5_STOCK_MAX_WEIGHT = float(os.environ.get("OFFFUND_ACTIVE_ROTATION_TOP5_STOCK_MAX_WEIGHT", "35"))

TAG_COLUMNS = ["risk_source_tag", "strategy_tag", "theme_tag", "tag_confidence", "tag_source"]
TAG_REVIEW_COLUMNS = ["tag_review_tier", "tag_review_priority", "tag_review_action", "tag_evidence_summary", "tag_review_reason"]
BOND_PUBLIC_DOMINANT_THRESHOLD = float(os.environ.get("OFFFUND_BOND_PUBLIC_DOMINANT_THRESHOLD", "0.50"))


def read_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, encoding="utf-8-sig")


def write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build off-exchange fund R2 outputs.")
    parser.add_argument(
        "--return-end",
        default=RETURN_END,
        help="Quarter-end or snapshot date in YYYY-MM-DD format. Defaults to OFFFUND_RETURN_END or current frozen date.",
    )
    return parser.parse_args()


def query_dataframe(sql: str, params=None) -> pd.DataFrame:
    with psycopg2.connect(ALPHADB_URL) as conn:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message="pandas only supports SQLAlchemy connectable",
                category=UserWarning,
            )
            return pd.read_sql_query(sql, conn, params=params)


def chunks(values: list[str], size: int) -> list[list[str]]:
    return [values[i : i + size] for i in range(0, len(values), size)]


def concat_frames(frames: list[pd.DataFrame]) -> pd.DataFrame:
    valid = [frame for frame in frames if frame is not None and not frame.empty]
    if not valid:
        return pd.DataFrame()
    return pd.concat(valid, ignore_index=True, sort=False)


def normalize_text(text: str) -> str:
    value = str(text or "")
    value = value.replace("（", "(").replace("）", ")")
    value = re.sub(r"\s+", "", value)
    return value


def contains_any(text: str, patterns: list[str]) -> bool:
    value = normalize_text(text)
    return any(re.search(pattern, value, re.I) for pattern in patterns)


def split_benchmark_parts(benchmark: str) -> list[str]:
    value = normalize_text(benchmark)
    if not value:
        return []
    return [part for part in re.split(r"\+", value) if part]


def benchmark_part_weight(part: str) -> float:
    match = re.search(r"\*(\d+(?:\.\d+)?)%", part)
    if match:
        return float(match.group(1))
    return 100.0 if len(split_benchmark_parts(part)) == 1 else 0.0


def clean_benchmark_component(text: str) -> str:
    value = normalize_text(text)
    value = re.sub(r"\*\d+(?:\.\d+)?%", "", value)
    value = re.sub(r"收益率|价格指数|价格|净总收益指数|总回报指数|总收益指数", "", value)
    value = re.sub(r"\((?:税后|经估值汇率调整|使用估值汇率折算|经汇率调整后?|按照估值汇率折算|未对冲|人民币)\)", "", value)
    value = re.sub(r"\((?:Barclays|Bloomberg|J\.P\.Morgan|MSCI|S&P|FTSE|PHLX|iBoxx)[^)]*\)", "", value, flags=re.I)
    value = value.replace("成份", "")
    value = value.replace("公司治理", "治理")
    value = value.replace("主题", "")
    value = value.replace("指数基金", "指数")
    value = value.replace("ETF联接", "")
    value = re.sub(r"[()（）,，:：]", "", value)
    return value.strip("*")


def is_cash_component(part: str) -> bool:
    return contains_any(part, [r"活期存款", r"定期存款", r"存款利率", r"同业存款", r"银行"])


def passive_index_proxy(row: pd.Series) -> tuple[str, str]:
    benchmark = str(row.get("benchmark", ""))
    name = str(row.get("master_fund_name", ""))
    parts = split_benchmark_parts(benchmark)
    non_cash_parts = [part for part in parts if not is_cash_component(part)]
    if non_cash_parts:
        chosen = sorted(non_cash_parts, key=benchmark_part_weight, reverse=True)[0]
        proxy_name = clean_benchmark_component(chosen)
    else:
        proxy_name = clean_benchmark_component(benchmark)
    if not proxy_name and "ETF联接" in name:
        proxy_name = normalize_text(name.replace("ETF联接", ""))
    proxy_key = proxy_name or normalize_text(name)
    return proxy_key, proxy_name or name


def classify_passive_subpool(proxy_name: str, row: pd.Series) -> str:
    text = normalize_text(f"{proxy_name}{row.get('master_fund_name', '')}")
    if contains_any(text, [r"同业存单"]):
        return "同业存单指数"
    if contains_any(text, [r"债", r"国开", r"农发", r"进出口行", r"政金", r"地方债", r"信用债"]):
        return "债券指数"
    if contains_any(text, [r"红利", r"低波", r"价值", r"成长", r"质量", r"股息", r"治理", r"基本面", r"ESG", r"自由现金流"]):
        return "SmartBeta"
    if contains_any(text, [r"沪深300", r"中证500", r"中证800", r"中证1000", r"中证2000", r"上证50", r"上证180", r"A50", r"A100", r"A500", r"创业板", r"科创板50", r"科创板100", r"科创50", r"科创100", r"全指", r"综指", r"深证100"]):
        return "宽基"
    if contains_any(text, [r"医药", r"消费", r"证券", r"银行", r"军工", r"半导体", r"芯片", r"软件", r"通信", r"光伏", r"新能源", r"汽车", r"有色", r"煤炭", r"家电", r"地产", r"农业", r"传媒", r"环保", r"电力", r"制造", r"计算机", r"电子", r"工业"]):
        return "行业"
    return "主题"


def bond_public_bucket(text: str) -> str:
    value = normalize_text(text)
    if not value:
        return "other"
    if contains_any(value, [r"可转债", r"转债", r"转股"]):
        return "convertible"
    if contains_any(value, [r"同业存单", r"\bNCD\b", r"存单"]):
        return "cd"
    if contains_any(value, [r"国开", r"农发", r"进出", r"进出口", r"政策性金融", r"政金"]):
        return "policy"
    if contains_any(value, [r"国债", r"附息国债", r"特国", r"地方债", r"地方政府"]):
        return "rate"
    if contains_any(
        value,
        [
            r"中票",
            r"中期票据",
            r"短融",
            r"超短融",
            r"企业债",
            r"公司债",
            r"次级债",
            r"二级资本",
            r"永续债",
            r"金融债",
            r"商业银行",
            r"银行",
            r"证券",
            r"保险",
            r"租赁",
            r"消费金融",
            r"城投",
            r"产业债",
            r"私募债",
            r"ABS",
            r"资产支持",
            r"\bMTN\b",
            r"\bCP\b",
            r"\bSCP\b",
            r"\bPPN\b",
        ],
    ):
        return "credit"
    return "other"


def bond_public_group_from_profile(row: pd.Series) -> str:
    dominant_type = normalize_text(row.get("bond_public_dominant_type", ""))
    dominant_weight = safe_value(row.get("bond_public_dominant_weight", np.nan))
    if dominant_weight < BOND_PUBLIC_DOMINANT_THRESHOLD:
        return ""
    if dominant_type == "cd":
        return "债券类/同业存单"
    if dominant_type == "policy":
        return "债券类/政策金融债"
    if dominant_type == "rate":
        return "债券类/利率债"
    if dominant_type == "credit":
        return "债券类/信用债"
    return ""


def classify_bond_group(row: pd.Series) -> str:
    text = normalize_text(f"{row['master_fund_name']}{row.get('benchmark', '')}")
    if contains_any(text, [r"同业存单"]):
        return "债券类/同业存单"
    if contains_any(text, [r"国开", r"农发", r"进出口行", r"政策性金融债", r"政金债"]):
        return "债券类/政策金融债"
    if contains_any(text, [r"国债", r"利率债", r"地方政府债"]):
        return "债券类/利率债"
    if contains_any(text, [r"信用债", r"城投", r"高等级", r"产业债"]):
        return "债券类/信用债"
    if contains_any(text, [r"短债", r"中短债", r"1-3年", r"0-3年", r"3-5年"]):
        return "债券类/中短久期"
    public_group = bond_public_group_from_profile(row)
    if public_group:
        return public_group
    return "债券类/综合纯债"


def classify_fixed_income_plus_group(row: pd.Series) -> str:
    text = normalize_text(f"{row['master_fund_name']}{row.get('benchmark', '')}")
    equity_weight = float(row.get("bench_domestic_equity_weight", 0.0)) + float(row.get("bench_overseas_equity_weight", 0.0))
    if contains_any(text, [r"转债", r"可转债"]):
        return "固收+/转债增强"
    if row["r1_hard_class_lv2"] == "平衡配置" or equity_weight > 0.30:
        return "固收+/平衡固收+"
    if row["r1_hard_class_lv2"] == "二级债/增强收益":
        return "固收+/二级债增强"
    if equity_weight <= 0.10:
        return "固收+/超低权益增强"
    if equity_weight <= 0.20:
        return "固收+/低权益增强"
    return "固收+/中权益增强"


def classify_qdii_group(row: pd.Series) -> str:
    text = normalize_text(f"{row['master_fund_name']}{row.get('benchmark', '')}")
    lv2 = row["r1_hard_class_lv2"]
    if lv2 == "海外债/美元债":
        if contains_any(text, [r"亚洲", r"Asian"]):
            return "QDII/亚洲美元债"
        if contains_any(text, [r"全球", r"Global", r"世界"]):
            return "QDII/全球债"
        if contains_any(text, [r"新兴市场", r"Emerging"]):
            return "QDII/新兴市场美元债"
        return "QDII/美元债综合"
    if contains_any(text, [r"恒生", r"港股", r"香港"]):
        region = "港股"
    elif contains_any(text, [r"纳斯达克", r"标普500", r"道琼斯", r"美国"]):
        region = "美股"
    elif contains_any(text, [r"印度"]):
        region = "印度"
    elif contains_any(text, [r"越南"]):
        region = "越南"
    elif contains_any(text, [r"日本", r"日经"]):
        region = "日本"
    elif contains_any(text, [r"欧洲", r"德国", r"法国"]):
        region = "欧洲"
    elif contains_any(text, [r"中概", r"海外中国", r"大中华"]):
        region = "中概/大中华"
    else:
        region = "全球"
    if contains_any(text, [r"生物科技", r"医药", r"医疗", r"创新药"]):
        style = "医药"
    elif contains_any(text, [r"科技", r"互联网", r"芯片", r"半导体"]):
        style = "科技"
    elif contains_any(text, [r"消费"]):
        style = "消费"
    elif contains_any(text, [r"红利", r"高股息", r"股息"]):
        style = "红利"
    elif contains_any(text, [r"房地产", r"REIT"]):
        style = "地产"
    elif contains_any(text, [r"新能源", r"汽车", r"高端制造"]):
        style = "先进制造"
    else:
        style = "宽基"
    if lv2 == "海外混合配置":
        return f"QDII混合/{region}_{style}"
    if lv2 == "跨境工具":
        return f"QDII工具/{region}_{style}"
    if lv2 == "海外指数工具":
        return f"QDII指数/{region}_{style}"
    return f"QDII权益/{region}_{style}"


def classify_fof_group(row: pd.Series) -> str:
    name = normalize_text(row["master_fund_name"])
    if row["r1_hard_class_lv2"] == "普通FOF":
        return "FOF/普通FOF"
    year_match = re.search(r"20(3\d|4\d|5\d)", name)
    if year_match:
        year = int(year_match.group(0))
        if year < 2040:
            return "FOF/目标日期2030s"
        if year < 2050:
            return "FOF/目标日期2040s"
        return "FOF/目标日期2050+"
    if contains_any(name, [r"保守"]):
        return "FOF/目标风险保守"
    if contains_any(name, [r"稳健"]):
        return "FOF/目标风险稳健"
    if contains_any(name, [r"平衡"]):
        return "FOF/目标风险平衡"
    if contains_any(name, [r"积极"]):
        return "FOF/目标风险积极"
    return "FOF/养老其他"


def classify_direct_group(row: pd.Series) -> str:
    if row["r1_hard_class_lv1"] == "商品":
        return f"商品/{row['r1_hard_class_lv2']}"
    if row["r1_hard_class_lv1"] == "现金管理":
        return "现金管理/货币基金"
    return f"{row['r1_hard_class_lv1']}/{row['r1_hard_class_lv2']}"


def group_tail(value: object) -> str:
    text = normalize_text(str(value or ""))
    if "/" in text:
        return text.split("/")[-1]
    return text


def confidence_from_numeric(value: object) -> str:
    score = safe_value(value)
    if pd.isna(score):
        return "medium"
    if score >= 0.60:
        return "high"
    if score >= 0.40:
        return "medium"
    return "low"


def detect_theme_tag(text: str) -> str:
    value = normalize_text(text)
    theme_patterns = [
        ("TMT科技", [r"TMT", r"科技", r"人工智能", r"\bAI\b", r"数字", r"互联网", r"计算机", r"软件", r"通信", r"传媒"]),
        ("半导体电子", [r"半导体", r"芯片", r"电子"]),
        ("先进制造", [r"高端制造", r"先进制造", r"新能源", r"光伏", r"电池", r"储能", r"电力设备", r"智能车", r"汽车", r"军工"]),
        ("医药健康", [r"医药", r"医疗", r"生物", r"创新药", r"健康"]),
        ("消费服务", [r"消费", r"食品饮料", r"白酒", r"家电", r"旅游", r"服务"]),
        ("周期资源", [r"周期", r"资源", r"有色", r"贵金属", r"煤炭", r"石油", r"化工", r"钢铁"]),
        ("金融地产", [r"金融", r"银行", r"证券", r"非银", r"地产", r"房地产"]),
        ("红利低波", [r"红利", r"高股息", r"低波", r"股息"]),
        ("港股科技", [r"港股.*科技", r"恒生科技", r"香港.*科技"]),
        ("公用基建", [r"公用", r"基建", r"建筑", r"交通运输", r"环保", r"电力"]),
    ]
    for label, patterns in theme_patterns:
        if contains_any(value, patterns):
            return label
    return ""


def tag_record(
    risk_source_tag: str,
    strategy_tag: str,
    theme_tag: str,
    tag_confidence: str,
    tag_source: str,
    tag_review_reason: str = "",
    tag_review_tier: str = "none",
    tag_review_priority: str = "none",
    tag_review_action: str = "",
    tag_evidence_summary: str = "",
) -> dict[str, str]:
    return {
        "risk_source_tag": risk_source_tag,
        "strategy_tag": strategy_tag,
        "theme_tag": theme_tag,
        "tag_confidence": tag_confidence,
        "tag_source": tag_source,
        "tag_review_tier": tag_review_tier,
        "tag_review_priority": tag_review_priority,
        "tag_review_action": tag_review_action,
        "tag_evidence_summary": tag_evidence_summary,
        "tag_review_reason": tag_review_reason,
    }


def format_float(value: object, digits: int = 2) -> str:
    if value is None or pd.isna(value):
        return ""
    number = safe_value(value)
    if pd.isna(number):
        return ""
    return f"{number:.{digits}f}"


def active_tag_evidence(row: pd.Series) -> str:
    parts = [
        f"theme_type={normalize_text(row.get('active_theme_type', ''))}",
        f"theme_conf={format_float(row.get('active_theme_confidence'))}",
        f"sector={normalize_text(row.get('active_sector_name', ''))}",
        f"sector_weight={format_float(row.get('active_sector_weight'))}",
        f"overseas_weight={format_float(row.get('bench_overseas_equity_weight'))}",
    ]
    top_sectors = normalize_text(row.get("active_top_sectors", ""))
    top_industries = normalize_text(row.get("active_theme_top_industries", ""))
    if top_sectors:
        parts.append(f"top_sectors={top_sectors}")
    if top_industries:
        parts.append(f"top_industries={top_industries}")
    return ";".join(part for part in parts if part and not part.endswith("="))


def bond_tag_evidence(row: pd.Series) -> str:
    status = normalize_text(row.get("bond_public_data_status", ""))
    if status != "available":
        return "bond_disclosure=missing_or_not_yet_available"
    return ";".join(
        [
            f"bond_report={normalize_text(row.get('bond_public_report_date', ''))}",
            f"dominant={normalize_text(row.get('bond_public_dominant_type', ''))}:{format_float(row.get('bond_public_dominant_weight'))}",
            f"policy={format_float(row.get('bond_public_policy_weight'))}",
            f"rate={format_float(row.get('bond_public_rate_weight'))}",
            f"credit={format_float(row.get('bond_public_credit_weight'))}",
            f"cd={format_float(row.get('bond_public_cd_weight'))}",
            f"convertible={format_float(row.get('bond_public_convertible_weight'))}",
            f"top={normalize_text(row.get('bond_public_top_names', ''))}",
        ]
    )


def build_taxonomy_tags(row: pd.Series) -> dict[str, str]:
    family = normalize_text(row.get("r1_hard_class_lv1", ""))
    lv2 = normalize_text(row.get("r1_hard_class_lv2", ""))
    group = normalize_text(row.get("cluster_unit_key", ""))
    text = normalize_text(
        f"{row.get('master_fund_name', '')}{row.get('index_proxy_name', '')}{row.get('cluster_unit_key', '')}{row.get('active_subtheme_name', '')}"
    )

    if family == "被动权益":
        subpool = normalize_text(row.get("passive_subpool", ""))
        if lv2 == "指数增强":
            strategy = "指数增强"
        elif subpool == "SmartBeta":
            strategy = "Smart Beta"
        elif subpool == "宽基":
            strategy = "宽基指数"
        elif subpool == "行业":
            strategy = "行业指数"
        elif subpool == "主题":
            strategy = "主题指数"
        else:
            strategy = subpool or "指数工具"
        risk_map = {
            "同业存单指数": "同业存单",
            "债券指数": "债券指数",
            "宽基": "权益Beta",
            "行业": "行业权益",
            "主题": "主题权益",
            "SmartBeta": "Smart Beta权益",
        }
        theme = detect_theme_tag(text) or subpool
        source = "benchmark_rule" if normalize_text(row.get("index_proxy_name", "")) else "name_rule"
        confidence = "high" if subpool else "medium"
        return tag_record(
            risk_map.get(subpool, "权益Beta"),
            strategy,
            theme,
            confidence,
            source,
            tag_evidence_summary=f"subpool={subpool};index_proxy={normalize_text(row.get('index_proxy_name', ''))}",
        )

    if family == "主动权益":
        theme = normalize_text(row.get("active_subtheme_name", "")) or normalize_text(row.get("active_sector_name", "")) or group_tail(group)
        theme = detect_theme_tag(theme) or theme
        theme_type = normalize_text(row.get("active_theme_type", ""))
        confidence = confidence_from_numeric(row.get("active_theme_confidence"))
        strategy = "量化主动" if normalize_text(row.get("strategy_subgroup", "")) else "主动管理"
        source = "quant_keyword" if strategy == "量化主动" else "holding_industry"
        if theme_type == "sector_rotation_candidate":
            risk = "主动权益轮动"
            strategy = "板块轮动" if strategy != "量化主动" else strategy
        elif theme_type == "cross_border":
            risk = "跨境权益"
        elif theme_type == "multi_sector":
            risk = "主动权益多元配置"
        else:
            risk = "行业权益"
        reason = ""
        review_tier = "none"
        review_priority = "none"
        review_action = ""
        evidence = active_tag_evidence(row)
        feature_ready = safe_value(row.get("feature_ready_flag", 0))
        if pd.isna(feature_ready) or int(feature_ready) == 0:
            confidence = "low"
            source = "fallback_rule"
            risk = "主动权益待复核"
            theme = theme or "主动权益待复核"
            reason = "最新股票持仓覆盖不足，主动权益标签需人工复核"
            review_tier = "data_missing"
            review_priority = "high"
            review_action = "等待下一期完整持仓披露或人工补充持仓行业映射"
        elif confidence == "low":
            sector_weight = safe_value(row.get("active_sector_weight", np.nan))
            if theme_type == "multi_sector":
                confidence = "medium"
                reason = "主动权益行业暴露分散，保留多元配置泛标签并低优先级观察"
                review_tier = "acceptable_generic"
                review_priority = "low"
                review_action = "不做优先人工复核；后续用多期持仓稳定性确认是否需要细分"
            elif theme_type == "sector_focused" and sector_weight >= 0.35:
                confidence = "medium"
                reason = "行业板块有可解释主暴露但集中度未达高置信阈值"
                review_tier = "medium_review"
                review_priority = "medium"
                review_action = "抽样核对基金名称、基准与最新持仓是否支持该主题"
            elif theme_type == "cross_border":
                overseas_weight = safe_value(row.get("bench_overseas_equity_weight", np.nan))
                if overseas_weight >= 0.15 or contains_any(text, [r"港股", r"沪港深", r"海外", r"全球", r"大中华", r"跨市场"]):
                    confidence = "medium"
                    reason = "跨市场暴露由公开基准或持仓结构触发，保留跨市场泛标签并低优先级观察"
                    review_tier = "acceptable_generic"
                    review_priority = "low"
                    review_action = "保留跨境权益标签；后续关注海外权益权重是否持续"
                else:
                    reason = "跨市场暴露处于边界区间且名称/基准支持不足"
                    review_tier = "medium_review"
                    review_priority = "medium"
                    review_action = "核对持仓地区与合同投资范围，确认是否应归为跨境权益"
            else:
                reason = "主动权益主题暴露置信度偏低，需复核持仓与主题表述"
                review_tier = "medium_review"
                review_priority = "medium"
                review_action = "核对最新持仓行业、名称关键词和合同主题表述"
        return tag_record(
            risk,
            strategy,
            theme,
            confidence,
            source,
            reason,
            tag_review_tier=review_tier,
            tag_review_priority=review_priority,
            tag_review_action=review_action,
            tag_evidence_summary=evidence,
        )

    if family == "债券类":
        tail = group_tail(group)
        risk_map = {
            "同业存单": "同业存单",
            "政策金融债": "政策金融债",
            "利率债": "利率债",
            "信用债": "信用债",
            "中短久期": "短久期",
            "综合纯债": "中长期纯债",
        }
        risk = risk_map.get(tail, tail or "纯债")
        confidence = "medium" if risk == "中长期纯债" else "high"
        public_group = bond_public_group_from_profile(row)
        source = "holding_bond" if normalize_text(public_group) == normalize_text(group) and risk != "中长期纯债" else "name_rule"
        if risk == "中长期纯债":
            source = "fallback_rule"
        reason = ""
        review_tier = "none"
        review_priority = "none"
        review_action = ""
        if risk == "中长期纯债":
            reason = "未识别更明确久期/信用/利率特征，暂归综合纯债泛标签"
            review_tier = "acceptable_generic"
            review_priority = "low"
            review_action = "保留综合纯债泛标签；不进入优先复核，后续等待更明确披露或名称/基准变化"
        if safe_value(row.get("bond_public_convertible_weight", 0.0)) >= 0.20:
            reason = "债券类对象披露可转债占比较高，需确认是否存在固收+或转债增强边界问题"
            review_tier = "medium_review"
            review_priority = "medium"
            review_action = "抽样核对合同投资范围与可转债持仓持续性"
        public_weight = safe_value(row.get("bond_public_dominant_weight", np.nan))
        if source == "holding_bond" and public_weight < 0.65:
            confidence = "medium"
            review_tier = "medium_review"
            review_priority = "medium"
            review_action = "披露持仓主类型占比未达强优势，后续核对多期稳定性"
            reason = reason or "债券风险来源由最新披露持仓补强，但主类型优势不强"
        return tag_record(
            risk,
            "纯债规则分组",
            risk,
            confidence,
            source,
            reason,
            tag_review_tier=review_tier,
            tag_review_priority=review_priority,
            tag_review_action=review_action,
            tag_evidence_summary=bond_tag_evidence(row),
        )

    if family == "固收+":
        tail = group_tail(group)
        risk_map = {
            "超低权益增强": "超低权益固收+",
            "低权益增强": "低权益固收+",
            "中权益增强": "中权益固收+",
            "平衡固收+": "平衡固收+",
            "二级债增强": "二级债增强",
            "转债增强": "可转债增强",
        }
        risk = risk_map.get(tail, tail or "固收+")
        confidence = "high" if risk else "medium"
        return tag_record(risk, "固收+增强", risk, confidence, "benchmark_rule", tag_evidence_summary=f"group={tail}")

    if family == "QDII":
        head = group.split("/")[0] if "/" in group else "QDII权益"
        tail = group_tail(group).replace("_", "/")
        if "债" in group:
            risk = "海外债"
        elif "混合" in head:
            risk = "全球配置"
        elif "REIT" in text or "房地产" in text:
            risk = "海外REITs"
        else:
            risk = "海外权益"
        strategy = head if head else "QDII规则分组"
        confidence = "medium" if tail.startswith("全球/宽基") and "全球" not in text else "high"
        reason = ""
        tier = "none"
        priority = "none"
        action = ""
        if confidence == "medium":
            reason = "QDII 区域或资产类别文本不够明确，暂按全球宽基处理"
            tier = "acceptable_generic"
            priority = "low"
            action = "保留全球宽基泛标签；后续结合合同投资区域或最新持仓复核"
        return tag_record(
            risk,
            strategy,
            tail,
            confidence,
            "name_rule",
            reason,
            tag_review_tier=tier,
            tag_review_priority=priority,
            tag_review_action=action,
            tag_evidence_summary=f"group={group}",
        )

    if family == "FOF":
        tail = group_tail(group)
        if tail.startswith("目标日期"):
            strategy = "目标日期FOF"
            confidence = "high"
        elif tail.startswith("目标风险"):
            strategy = "目标风险FOF"
            confidence = "high"
        elif tail == "普通FOF":
            strategy = "普通FOF"
            confidence = "high"
        else:
            strategy = "养老FOF待核验"
            confidence = "medium"
        reason = "FOF 名称未能稳定识别目标日期或目标风险，暂保守标注" if confidence == "medium" else ""
        return tag_record(
            "FOF配置",
            strategy,
            tail,
            confidence,
            "name_rule",
            reason,
            tag_review_tier="medium_review" if confidence == "medium" else "none",
            tag_review_priority="medium" if confidence == "medium" else "none",
            tag_review_action="核对合同目标风险/目标日期表述" if confidence == "medium" else "",
            tag_evidence_summary=f"group={group}",
        )

    if family == "商品":
        tail = group_tail(group) or lv2 or "商品"
        return tag_record("商品", "商品工具", tail, "high", "name_rule")

    if family == "现金管理":
        return tag_record("现金管理", "货币基金", "现金管理", "high", "name_rule")

    return tag_record(family or "未识别", lv2 or "待核验", "", "low", "fallback_rule", "缺少可稳定映射的分类标签")


def weekly_returns(codes: list[str], start_date: str) -> pd.DataFrame:
    unique_codes = sorted({str(code) for code in codes if isinstance(code, str) and code})
    if not unique_codes:
        return pd.DataFrame()
    df = query_dataframe(
        """
        select ts_code, nav_date::date as nav_date, adj_nav::float8 as adj_nav
        from tushare.fund_nav
        where ts_code = any(%(codes)s)
          and nav_date >= %(start_date)s
          and nav_date <= %(end_date)s
        order by ts_code, nav_date
        """,
        {
            "codes": unique_codes,
            "start_date": start_date,
            "end_date": RETURN_END,
        },
    )
    if df.empty:
        return pd.DataFrame()
    df["nav_date"] = pd.to_datetime(df["nav_date"])
    pivot = df.pivot(index="nav_date", columns="ts_code", values="adj_nav").sort_index()
    weekly_nav = pivot.resample("W-FRI").last().ffill()
    return weekly_nav.pct_change().dropna(how="all")


def return_max_drawdown(ret: pd.Series) -> float:
    clean = pd.to_numeric(ret, errors="coerce").dropna()
    if clean.empty:
        return np.nan
    nav = (1.0 + clean).cumprod()
    drawdown = nav / nav.cummax() - 1.0
    return float(drawdown.min())


def return_profile_for_window(returns_df: pd.DataFrame, suffix: str) -> pd.DataFrame:
    if returns_df.empty:
        return pd.DataFrame(columns=["master_fund_code"])
    active_mean = returns_df.mean(axis=1, skipna=True)
    rows = []
    for code in returns_df.columns:
        ret = pd.to_numeric(returns_df[code], errors="coerce").dropna()
        if ret.empty:
            rows.append({"master_fund_code": code})
            continue
        aligned = pd.concat([ret, active_mean], axis=1, join="inner").dropna()
        corr_to_active = float(aligned.iloc[:, 0].corr(aligned.iloc[:, 1])) if len(aligned) >= 20 else np.nan
        ann_return = float((1.0 + ret).prod() ** (52.0 / len(ret)) - 1.0) if len(ret) > 0 else np.nan
        ann_vol = float(ret.std(ddof=0) * np.sqrt(52.0)) if len(ret) > 1 else np.nan
        sharpe = ann_return / ann_vol if pd.notna(ann_return) and pd.notna(ann_vol) and ann_vol > 0 else np.nan
        rows.append(
            {
                "master_fund_code": code,
                f"return_obs_{suffix}": int(len(ret)),
                f"return_ann_return_{suffix}": ann_return,
                f"return_ann_vol_{suffix}": ann_vol,
                f"return_sharpe_{suffix}": sharpe,
                f"return_max_drawdown_{suffix}": return_max_drawdown(ret),
                f"return_corr_to_active_mean_{suffix}": corr_to_active,
            }
        )
    return pd.DataFrame(rows)


def build_active_return_profile(active_df: pd.DataFrame, returns_1y: pd.DataFrame, returns_3y: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    base = active_df[["master_fund_code"]].drop_duplicates().copy()
    profile = base.merge(return_profile_for_window(returns_1y, "1y"), on="master_fund_code", how="left")
    profile = profile.merge(return_profile_for_window(returns_3y, "3y"), on="master_fund_code", how="left")
    feature_cols = [
        "return_ann_return_1y",
        "return_ann_vol_1y",
        "return_sharpe_1y",
        "return_max_drawdown_1y",
        "return_corr_to_active_mean_1y",
        "return_ann_return_3y",
        "return_ann_vol_3y",
        "return_sharpe_3y",
        "return_max_drawdown_3y",
        "return_corr_to_active_mean_3y",
    ]
    obs_cols = [col for col in profile.columns if col.startswith("return_obs_")]
    for col in feature_cols + obs_cols:
        if col not in profile.columns:
            profile[col] = np.nan
    profile["return_feature_ready_flag"] = (
        (pd.to_numeric(profile["return_obs_1y"], errors="coerce").fillna(0) >= ACTIVE_MIN_RETURN_OBS)
        | (pd.to_numeric(profile["return_obs_3y"], errors="coerce").fillna(0) >= ACTIVE_MIN_RETURN_OBS)
    ).astype(int)
    return profile, feature_cols


def upper_triangle_mean(corr: pd.DataFrame) -> float:
    if corr.shape[0] < 2:
        return np.nan
    values = corr.to_numpy(dtype=float)
    tri = values[np.triu_indices_from(values, k=1)]
    tri = tri[~np.isnan(tri)]
    if tri.size == 0:
        return np.nan
    return float(tri.mean())


def subset_group_returns(returns_df: pd.DataFrame, codes: list[str]) -> pd.DataFrame:
    usable = [code for code in codes if code in returns_df.columns]
    if not usable:
        return pd.DataFrame()
    out = returns_df[usable].dropna(how="all", axis=1)
    if out.empty:
        return out
    return out.loc[:, out.notna().sum() >= ACTIVE_MIN_RETURN_OBS]


def average_group_correlations(returns_df: pd.DataFrame) -> pd.Series:
    """One correlation matrix per group; same pairwise-NaN semantics as before."""
    if returns_df.shape[1] < 2:
        return pd.Series(np.nan, index=returns_df.columns, dtype=float)
    corr = returns_df.corr()
    np.fill_diagonal(corr.values, np.nan)
    return corr.mean(axis=0)


def average_corr_to_group(returns_df: pd.DataFrame, code: str) -> float:
    if returns_df.shape[1] < 2 or code not in returns_df.columns:
        return np.nan
    corr = returns_df.corr()
    series = corr[code].drop(index=code, errors="ignore").dropna()
    if series.empty:
        return np.nan
    return float(series.mean())


def build_group_validation(group_df: pd.DataFrame, returns_1y: pd.DataFrame, returns_3y: pd.DataFrame, group_col: str) -> pd.DataFrame:
    rows = []
    for group_name, sub in group_df.groupby(group_col):
        codes = sub["master_fund_code"].tolist()
        sub_ret_1y = returns_1y[[c for c in codes if c in returns_1y.columns]].dropna(how="all", axis=1)
        sub_ret_1y = sub_ret_1y.loc[:, sub_ret_1y.notna().sum() >= ACTIVE_MIN_RETURN_OBS] if not sub_ret_1y.empty else sub_ret_1y
        sub_ret_3y = returns_3y[[c for c in codes if c in returns_3y.columns]].dropna(how="all", axis=1)
        sub_ret_3y = sub_ret_3y.loc[:, sub_ret_3y.notna().sum() >= ACTIVE_MIN_RETURN_OBS] if not sub_ret_3y.empty else sub_ret_3y
        rows.append(
            {
                "rule_group": group_name,
                "group_size": len(sub),
                "return_count_1y": sub_ret_1y.shape[1],
                "within_corr_1y": upper_triangle_mean(sub_ret_1y.corr()) if sub_ret_1y.shape[1] >= 2 else np.nan,
                "return_count_3y": sub_ret_3y.shape[1],
                "within_corr_3y": upper_triangle_mean(sub_ret_3y.corr()) if sub_ret_3y.shape[1] >= 2 else np.nan,
            }
        )
    return pd.DataFrame(rows).sort_values(["group_size", "rule_group"], ascending=[False, True])


def build_group_representatives(group_df: pd.DataFrame, returns_1y: pd.DataFrame, group_col: str, family_method: str) -> pd.DataFrame:
    rows = []
    for group_name, sub in group_df.groupby(group_col):
        codes = [c for c in sub["master_fund_code"].tolist() if c in returns_1y.columns]
        sub_ret = returns_1y[codes].dropna(how="all", axis=1) if codes else pd.DataFrame()
        scored = sub.copy()
        scored["avg_corr_to_group_1y"] = scored["master_fund_code"].map(
            average_group_correlations(sub_ret)
        )
        scored = scored.sort_values(
            ["avg_corr_to_group_1y", "history_months", "master_fund_code"],
            ascending=[False, False, True],
        )
        for rank, (_, row) in enumerate(scored.head(3).iterrows(), start=1):
            rows.append(
                {
                    "family_method": family_method,
                    "representative_group": group_name,
                    "representative_rank": rank,
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "history_months": row["history_months"],
                    "avg_corr_to_group_1y": row["avg_corr_to_group_1y"],
                }
            )
    return pd.DataFrame(rows)


def query_latest_top_stock_portfolio(codes: list[str], asof_date: str) -> pd.DataFrame:
    unique_codes = sorted({str(code) for code in codes if isinstance(code, str) and code})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        with raw as (
            select
                ts_code,
                ann_date::date as ann_date,
                end_date::date as report_date,
                symbol,
                stk_mkv_ratio::float8 as holding_weight,
                mkv::float8 as market_value,
                row_number() over (
                    partition by ts_code, end_date, symbol
                    order by ann_date desc nulls last, mkv desc nulls last
                ) as rn_symbol
            from rawdata.fund_portfolio
            where ts_code = any(%(codes)s)
              and ann_date <= %(asof_date)s
              and end_date >= (%(asof_date)s::date - interval '24 months')
              and stk_mkv_ratio is not null
              and stk_mkv_ratio > 0
        ),
        clean as (
            select *
            from raw
            where rn_symbol = 1
        ),
        latest as (
            select
                *,
                dense_rank() over (
                    partition by ts_code
                    order by report_date desc, ann_date desc
                ) as period_rank
            from clean
        )
        select
            ts_code,
            ann_date,
            report_date,
            symbol,
            holding_weight,
            market_value
        from latest
        where period_rank = 1
        order by ts_code, holding_weight desc nulls last, symbol
        """,
        {"codes": unique_codes, "asof_date": asof_date},
    )


def query_latest_full_stock_holding(codes: list[str], asof_date: str) -> pd.DataFrame:
    unique_codes = sorted({str(code) for code in codes if isinstance(code, str) and code})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        with raw as (
            select
                ts_code,
                report_date::date as report_date,
                ann_date::date as ann_date,
                case
                    when ann_date is not null then ann_date::date
                    when extract(month from report_date) = 12 then (report_date + interval '120 days')::date
                    when extract(month from report_date) = 6 then (report_date + interval '90 days')::date
                    else (report_date + interval '60 days')::date
                end as available_date,
                security_ts_code as symbol,
                security_name,
                nav_ratio_pct::float8 as holding_weight,
                market_value::float8 as market_value,
                row_number() over (
                    partition by ts_code, report_date, coalesce(security_ts_code, security_name)
                    order by market_value desc nulls last, nav_ratio_pct desc nulls last
                ) as rn_symbol
            from rawdata.fund_stock_holding_detail
            where ts_code = any(%(codes)s)
              and report_date is not null
              and report_date >= (%(asof_date)s::date - interval '36 months')
              and extract(month from report_date) in (6, 12)
              and nav_ratio_pct is not null
              and nav_ratio_pct > 0
        ),
        clean as (
            select *
            from raw
            where rn_symbol = 1
              and available_date <= %(asof_date)s
        ),
        latest as (
            select
                *,
                dense_rank() over (
                    partition by ts_code
                    order by report_date desc, available_date desc
                ) as period_rank
            from clean
        )
        select
            ts_code,
            report_date,
            ann_date,
            available_date,
            symbol,
            security_name,
            holding_weight,
            market_value
        from latest
        where period_rank = 1
        order by ts_code, holding_weight desc nulls last, symbol
        """,
        {"codes": unique_codes, "asof_date": asof_date},
    )


def query_industry_lookup(symbols: list[str], asof_date: str) -> pd.DataFrame:
    unique_symbols = sorted({str(symbol) for symbol in symbols if isinstance(symbol, str) and symbol})
    if not unique_symbols:
        return pd.DataFrame(columns=["symbol", "industry", "industry_level2", "industry_level3", "industry_map_source"])
    if len(unique_symbols) > ACTIVE_INDUSTRY_LOOKUP_CHUNK_SIZE:
        frames = []
        symbol_chunks = chunks(unique_symbols, ACTIVE_INDUSTRY_LOOKUP_CHUNK_SIZE)
        for idx, symbol_chunk in enumerate(symbol_chunks, start=1):
            print(f"active_industry_lookup_chunk={idx}/{len(symbol_chunks)} symbols={len(symbol_chunk)}", flush=True)
            frames.append(query_industry_lookup(symbol_chunk, asof_date))
        return concat_frames(frames)
    pit = query_dataframe(
        """
        select distinct on (ts_code)
            ts_code as symbol,
            industry_level1,
            industry_level2,
            industry_level3,
            data_source,
            data_quality,
            obs_date::date as industry_obs_date
        from pgs_factors.pit_industry_classification
        where ts_code = any(%(symbols)s)
          and obs_date <= %(asof_date)s
          and data_source = %(data_source)s
        order by ts_code, obs_date desc, case when data_quality = 'normal' then 0 else 1 end
        """,
        {"symbols": unique_symbols, "asof_date": asof_date, "data_source": ACTIVE_INDUSTRY_DATA_SOURCE},
    )
    fallback = query_dataframe(
        """
        select distinct on (ts_code)
            ts_code as symbol,
            industry as fallback_industry
        from rawdata.stock_basic
        where ts_code = any(%(symbols)s)
        order by ts_code
        """,
        {"symbols": unique_symbols},
    )
    lookup = pd.DataFrame({"symbol": unique_symbols})
    lookup = lookup.merge(pit, on="symbol", how="left").merge(fallback, on="symbol", how="left")
    lookup["industry"] = lookup["industry_level1"].replace("", np.nan).fillna(lookup["fallback_industry"])
    lookup["industry"] = lookup["industry"].replace("", np.nan).fillna("未映射")
    lookup["industry_map_source"] = np.select(
        [
            lookup["industry_level1"].notna() & (lookup["industry_level1"].astype(str).str.len() > 0),
            lookup["fallback_industry"].notna() & (lookup["fallback_industry"].astype(str).str.len() > 0),
        ],
        [f"pit_{ACTIVE_INDUSTRY_DATA_SOURCE}", "stock_basic_fallback"],
        default="unmapped",
    )
    return lookup[["symbol", "industry", "industry_level2", "industry_level3", "industry_obs_date", "industry_map_source"]]


def attach_industry(holding_df: pd.DataFrame, asof_date: str) -> pd.DataFrame:
    if holding_df.empty:
        return holding_df.copy()
    out = holding_df.copy()
    lookup = query_industry_lookup(out["symbol"].dropna().astype(str).tolist(), asof_date)
    out = out.merge(lookup, on="symbol", how="left")
    out["industry"] = out["industry"].replace("", np.nan).fillna("未映射")
    out["industry_map_source"] = out["industry_map_source"].replace("", np.nan).fillna("unmapped")
    return out


def normalize_holding_source(df: pd.DataFrame, source_name: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    out = df.copy()
    out["master_fund_code"] = out["ts_code"]
    out["holding_source"] = source_name
    out["holding_weight_raw"] = pd.to_numeric(out["holding_weight"], errors="coerce")
    out = out[out["holding_weight_raw"].notna() & (out["holding_weight_raw"] > 0)].copy()
    total = out.groupby("master_fund_code")["holding_weight_raw"].transform("sum").replace(0, np.nan)
    out["holding_weight_norm"] = out["holding_weight_raw"] / total
    out = out[out["holding_weight_norm"].notna()].copy()
    return out


def source_profile_weights(top_df: pd.DataFrame, full_df: pd.DataFrame, codes: list[str]) -> pd.DataFrame:
    base = pd.DataFrame({"master_fund_code": sorted(set(codes))})
    base["top_profile_available"] = base["master_fund_code"].isin(set(top_df["master_fund_code"])) if not top_df.empty else False
    base["full_profile_available"] = base["master_fund_code"].isin(set(full_df["master_fund_code"])) if not full_df.empty else False
    base["top_profile_weight"] = 0.0
    base["full_profile_weight"] = 0.0
    both = base["top_profile_available"] & base["full_profile_available"]
    top_only = base["top_profile_available"] & ~base["full_profile_available"]
    full_only = ~base["top_profile_available"] & base["full_profile_available"]
    total = ACTIVE_TOP_HOLDING_PROFILE_WEIGHT + ACTIVE_FULL_HOLDING_PROFILE_WEIGHT
    base.loc[both, "top_profile_weight"] = ACTIVE_TOP_HOLDING_PROFILE_WEIGHT / total
    base.loc[both, "full_profile_weight"] = ACTIVE_FULL_HOLDING_PROFILE_WEIGHT / total
    base.loc[top_only, "top_profile_weight"] = 1.0
    base.loc[full_only, "full_profile_weight"] = 1.0
    return base


def holding_source_stats(df: pd.DataFrame, source_prefix: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["master_fund_code"])
    out = (
        df.sort_values(["master_fund_code", "holding_weight_raw"], ascending=[True, False])
        .groupby("master_fund_code")
        .agg(
            **{
                f"{source_prefix}_report_date": ("report_date", "max"),
                f"{source_prefix}_ann_date": ("ann_date", "max"),
                f"{source_prefix}_stock_count": ("symbol", "nunique"),
                f"{source_prefix}_stock_weight_sum": ("holding_weight_raw", "sum"),
                f"{source_prefix}_top1_stock_weight": ("holding_weight_raw", "max"),
            }
        )
        .reset_index()
    )
    top3 = (
        df.sort_values(["master_fund_code", "holding_weight_raw"], ascending=[True, False])
        .groupby("master_fund_code")
        .head(3)
        .groupby("master_fund_code")["holding_weight_raw"]
        .sum()
        .rename(f"{source_prefix}_top3_stock_weight_sum")
    )
    top5 = (
        df.sort_values(["master_fund_code", "holding_weight_raw"], ascending=[True, False])
        .groupby("master_fund_code")
        .head(5)
        .groupby("master_fund_code")["holding_weight_raw"]
        .sum()
        .rename(f"{source_prefix}_top5_stock_weight_sum")
    )
    out = out.merge(top3.reset_index(), on="master_fund_code", how="left")
    out = out.merge(top5.reset_index(), on="master_fund_code", how="left")
    if source_prefix == "full" and "available_date" in df.columns:
        available = df.groupby("master_fund_code")["available_date"].max().rename("full_available_date")
        out = out.merge(available.reset_index(), on="master_fund_code", how="left")
    return out


def query_latest_bond_holding_detail(codes: list[str], asof_date: str) -> pd.DataFrame:
    unique_codes = sorted({str(code) for code in codes if isinstance(code, str) and code})
    if not unique_codes:
        return pd.DataFrame()
    return query_dataframe(
        """
        with raw as (
            select
                ts_code,
                report_date::date as report_date,
                ann_date::date as ann_date,
                case
                    when ann_date is not null then ann_date::date
                    when extract(month from report_date) = 12 then (report_date + interval '120 days')::date
                    when extract(month from report_date) = 6 then (report_date + interval '90 days')::date
                    else (report_date + interval '60 days')::date
                end as available_date,
                coalesce(bond_ts_code, bond_code_raw, bond_name) as bond_key,
                bond_name,
                nav_ratio_pct::float8 as holding_weight,
                market_value::float8 as market_value,
                row_number() over (
                    partition by ts_code, report_date, coalesce(bond_ts_code, bond_code_raw, bond_name)
                    order by market_value desc nulls last, nav_ratio_pct desc nulls last, bond_name
                ) as rn_symbol
            from rawdata.fund_bond_holding_detail
            where ts_code = any(%(codes)s)
              and report_date is not null
              and report_date >= (%(asof_date)s::date - interval '36 months')
              and (
                    (nav_ratio_pct is not null and nav_ratio_pct > 0)
                    or (market_value is not null and market_value > 0)
              )
        ),
        clean as (
            select *
            from raw
            where rn_symbol = 1
              and available_date <= %(asof_date)s
        ),
        latest as (
            select
                *,
                dense_rank() over (
                    partition by ts_code
                    order by report_date desc, available_date desc
                ) as period_rank
            from clean
        )
        select
            ts_code,
            report_date,
            ann_date,
            available_date,
            bond_key,
            bond_name,
            holding_weight,
            market_value
        from latest
        where period_rank = 1
        order by ts_code, holding_weight desc nulls last, market_value desc nulls last, bond_name
        """,
        {"codes": unique_codes, "asof_date": asof_date},
    )


def build_bond_public_profile(bond_df: pd.DataFrame) -> pd.DataFrame:
    codes = bond_df["master_fund_code"].dropna().astype(str).tolist()
    if not codes:
        return pd.DataFrame(columns=["master_fund_code"])
    print(f"bond_holding_profile_codes={len(codes)}", flush=True)
    frames = []
    code_chunks = chunks(codes, ACTIVE_HOLDING_QUERY_CHUNK_SIZE)
    for idx, code_chunk in enumerate(code_chunks, start=1):
        print(f"bond_holding_chunk={idx}/{len(code_chunks)} codes={len(code_chunk)}", flush=True)
        frames.append(query_latest_bond_holding_detail(code_chunk, RETURN_END))
    raw = concat_frames(frames)
    if raw.empty:
        base = pd.DataFrame({"master_fund_code": sorted(set(codes))})
        base["bond_public_data_status"] = "missing"
        return base

    out = raw.copy()
    out["master_fund_code"] = out["ts_code"]
    out["bond_public_bucket"] = out["bond_name"].map(bond_public_bucket)
    weight = pd.to_numeric(out["holding_weight"], errors="coerce")
    market_value = pd.to_numeric(out["market_value"], errors="coerce")
    out["bond_public_weight_raw"] = weight.where(weight.notna() & (weight > 0), market_value)
    out = out[out["bond_public_weight_raw"].notna() & (out["bond_public_weight_raw"] > 0)].copy()
    if out.empty:
        base = pd.DataFrame({"master_fund_code": sorted(set(codes))})
        base["bond_public_data_status"] = "missing"
        return base

    bucket = (
        out.groupby(["master_fund_code", "bond_public_bucket"], as_index=False)["bond_public_weight_raw"]
        .sum()
        .rename(columns={"bond_public_weight_raw": "bucket_weight_raw"})
    )
    total = bucket.groupby("master_fund_code")["bucket_weight_raw"].transform("sum").replace(0, np.nan)
    bucket["bucket_weight_norm"] = bucket["bucket_weight_raw"] / total
    pivot = bucket.pivot_table(
        index="master_fund_code",
        columns="bond_public_bucket",
        values="bucket_weight_norm",
        aggfunc="sum",
        fill_value=0.0,
    )
    for col in ["policy", "rate", "credit", "cd", "convertible", "other"]:
        if col not in pivot.columns:
            pivot[col] = 0.0
    pivot = pivot[["policy", "rate", "credit", "cd", "convertible", "other"]].reset_index()
    pivot = pivot.rename(
        columns={
            "policy": "bond_public_policy_weight",
            "rate": "bond_public_rate_weight",
            "credit": "bond_public_credit_weight",
            "cd": "bond_public_cd_weight",
            "convertible": "bond_public_convertible_weight",
            "other": "bond_public_other_weight",
        }
    )

    stats = (
        out.groupby("master_fund_code")
        .agg(
            bond_public_report_date=("report_date", "max"),
            bond_public_available_date=("available_date", "max"),
            bond_public_holding_count=("bond_key", "nunique"),
            bond_public_disclosed_weight_sum=("bond_public_weight_raw", "sum"),
        )
        .reset_index()
    )
    top_names = (
        out.sort_values(["master_fund_code", "bond_public_weight_raw"], ascending=[True, False])
        .groupby("master_fund_code")
        .head(3)
        .groupby("master_fund_code")["bond_name"]
        .apply(lambda s: ";".join(s.dropna().astype(str).head(3)))
        .rename("bond_public_top_names")
        .reset_index()
    )
    profile = stats.merge(pivot, on="master_fund_code", how="left").merge(top_names, on="master_fund_code", how="left")
    weight_cols = [
        "bond_public_policy_weight",
        "bond_public_rate_weight",
        "bond_public_credit_weight",
        "bond_public_cd_weight",
        "bond_public_convertible_weight",
        "bond_public_other_weight",
    ]
    profile[weight_cols] = profile[weight_cols].fillna(0.0)
    dominant_map = {
        "bond_public_policy_weight": "policy",
        "bond_public_rate_weight": "rate",
        "bond_public_credit_weight": "credit",
        "bond_public_cd_weight": "cd",
        "bond_public_convertible_weight": "convertible",
        "bond_public_other_weight": "other",
    }
    profile["bond_public_dominant_column"] = profile[weight_cols].idxmax(axis=1)
    profile["bond_public_dominant_type"] = profile["bond_public_dominant_column"].map(dominant_map).fillna("other")
    profile["bond_public_dominant_weight"] = profile[weight_cols].max(axis=1)
    profile = profile.drop(columns=["bond_public_dominant_column"])
    profile["bond_public_data_status"] = np.where(
        profile["bond_public_holding_count"].fillna(0).astype(float) > 0,
        "available",
        "missing",
    )
    base = pd.DataFrame({"master_fund_code": sorted(set(codes))})
    profile = base.merge(profile, on="master_fund_code", how="left")
    profile["bond_public_data_status"] = profile["bond_public_data_status"].fillna("missing")
    return profile


def build_active_feature_matrix(active_df: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    codes = active_df["master_fund_code"].dropna().astype(str).tolist()
    print(f"active_holding_profile_codes={len(codes)}", flush=True)
    code_chunks = chunks(codes, ACTIVE_HOLDING_QUERY_CHUNK_SIZE)
    top_frames = []
    for idx, code_chunk in enumerate(code_chunks, start=1):
        print(f"active_top_holding_chunk={idx}/{len(code_chunks)} codes={len(code_chunk)}", flush=True)
        top_frames.append(query_latest_top_stock_portfolio(code_chunk, RETURN_END))
    top_raw = attach_industry(concat_frames(top_frames), RETURN_END)
    print(f"active_top_holding_rows={len(top_raw)}", flush=True)
    full_frames = []
    for idx, code_chunk in enumerate(code_chunks, start=1):
        print(f"active_full_holding_chunk={idx}/{len(code_chunks)} codes={len(code_chunk)}", flush=True)
        full_frames.append(query_latest_full_stock_holding(code_chunk, RETURN_END))
    full_raw = attach_industry(concat_frames(full_frames), RETURN_END)
    print(f"active_full_holding_rows={len(full_raw)}", flush=True)
    top_df = normalize_holding_source(top_raw, "top")
    full_df = normalize_holding_source(full_raw, "full")

    if top_df.empty and full_df.empty:
        out = active_df.copy()
        out["feature_ready_flag"] = 0
        out["latest_portfolio_date"] = ""
        out["holding_profile_confidence"] = 0.0
        return out, []

    source_weights = source_profile_weights(top_df, full_df, codes)
    holding_df = pd.concat([top_df, full_df], ignore_index=True, sort=False)
    holding_df = holding_df.merge(source_weights, on="master_fund_code", how="left")
    holding_df["source_profile_weight"] = np.where(
        holding_df["holding_source"] == "top",
        holding_df["top_profile_weight"],
        holding_df["full_profile_weight"],
    )
    holding_df["effective_weight"] = holding_df["holding_weight_norm"] * holding_df["source_profile_weight"]

    industry_matrix = holding_df.pivot_table(
        index="master_fund_code",
        columns="industry",
        values="effective_weight",
        aggfunc="sum",
        fill_value=0.0,
    )
    industry_unmapped = (
        industry_matrix["未映射"].copy()
        if "未映射" in industry_matrix.columns
        else pd.Series(0.0, index=industry_matrix.index, name="industry_unmapped_weight")
    )
    mapped_industry_matrix = industry_matrix.drop(columns=["未映射"], errors="ignore")
    industry_rank = mapped_industry_matrix.sum(axis=0).sort_values(ascending=False)
    top_industries = industry_rank.head(ACTIVE_INDUSTRY_FEATURE_CAP).index.tolist()
    industry_other = mapped_industry_matrix.drop(columns=top_industries, errors="ignore").sum(axis=1).rename("industry_other_weight")
    industry_feature_matrix = mapped_industry_matrix.reindex(columns=top_industries, fill_value=0.0).copy()
    industry_feature_matrix.columns = [f"industry_weight_{normalize_text(col)}" for col in industry_feature_matrix.columns]
    industry_feature_matrix["industry_other_weight"] = industry_other
    industry_feature_matrix["industry_unmapped_weight"] = industry_unmapped.reindex(industry_feature_matrix.index).fillna(0.0)

    hhi = holding_df.groupby("master_fund_code")["effective_weight"].apply(lambda s: float(np.square(s.fillna(0)).sum())).rename("holding_hhi")
    quality_matrix = holding_df.pivot_table(
        index="master_fund_code",
        columns="industry_map_source",
        values="effective_weight",
        aggfunc="sum",
        fill_value=0.0,
    )
    pit_col = f"pit_{ACTIVE_INDUSTRY_DATA_SOURCE}"
    pit_ratio = quality_matrix[pit_col] if pit_col in quality_matrix.columns else pd.Series(0.0, index=quality_matrix.index)
    fallback_ratio = quality_matrix["stock_basic_fallback"] if "stock_basic_fallback" in quality_matrix.columns else pd.Series(0.0, index=quality_matrix.index)
    unmapped_ratio = quality_matrix["unmapped"] if "unmapped" in quality_matrix.columns else pd.Series(0.0, index=quality_matrix.index)
    map_quality = pd.DataFrame(
        {
            "master_fund_code": quality_matrix.index,
            "pit_industry_mapped_weight": pit_ratio.reindex(quality_matrix.index).fillna(0.0).values,
            "fallback_industry_mapped_weight": fallback_ratio.reindex(quality_matrix.index).fillna(0.0).values,
            "unmapped_holding_weight": unmapped_ratio.reindex(quality_matrix.index).fillna(0.0).values,
        }
    )

    top_stats = holding_source_stats(top_df, "top")
    full_stats = holding_source_stats(full_df, "full")
    feature_df = active_df.copy()
    feature_df = feature_df.merge(top_stats, on="master_fund_code", how="left")
    feature_df = feature_df.merge(full_stats, on="master_fund_code", how="left")
    feature_df = feature_df.merge(source_weights, on="master_fund_code", how="left")
    feature_df = feature_df.merge(hhi.reset_index().rename(columns={"ts_code": "master_fund_code"}), on="master_fund_code", how="left")
    feature_df = feature_df.merge(industry_feature_matrix.reset_index(), on="master_fund_code", how="left")
    feature_df = feature_df.merge(map_quality, on="master_fund_code", how="left")

    feature_df["latest_portfolio_date"] = feature_df["top_report_date"].fillna(feature_df["full_report_date"])
    feature_df["disclosed_stock_count"] = feature_df["top_stock_count"].fillna(feature_df["full_stock_count"]).fillna(0)
    feature_df["disclosed_stock_weight"] = feature_df["top_stock_weight_sum"].fillna(feature_df["full_stock_weight_sum"]).fillna(0.0)
    feature_df["top1_stock_weight"] = feature_df["top_top1_stock_weight"].fillna(feature_df["full_top1_stock_weight"]).fillna(0.0)
    feature_df["top3_stock_weight_sum"] = feature_df["top_top3_stock_weight_sum"].fillna(feature_df["full_top3_stock_weight_sum"]).fillna(0.0)
    feature_df["top5_stock_weight_sum"] = feature_df["top_top5_stock_weight_sum"].fillna(feature_df["full_top5_stock_weight_sum"]).fillna(0.0)

    for col in [
        "top_profile_available",
        "full_profile_available",
        "pit_industry_mapped_weight",
        "fallback_industry_mapped_weight",
        "unmapped_holding_weight",
    ]:
        if col not in feature_df.columns:
            feature_df[col] = 0.0
    feature_df["top_profile_available"] = feature_df["top_profile_available"].fillna(False).astype(int)
    feature_df["full_profile_available"] = feature_df["full_profile_available"].fillna(False).astype(int)
    feature_df["pit_industry_mapped_weight"] = feature_df["pit_industry_mapped_weight"].fillna(0.0)
    feature_df["fallback_industry_mapped_weight"] = feature_df["fallback_industry_mapped_weight"].fillna(0.0)
    feature_df["unmapped_holding_weight"] = feature_df["unmapped_holding_weight"].fillna(1.0)
    top_count_score = (pd.to_numeric(feature_df["top_stock_count"], errors="coerce").fillna(0.0) / 10.0).clip(upper=1.0)
    full_count_score = (pd.to_numeric(feature_df["full_stock_count"], errors="coerce").fillna(0.0) / 40.0).clip(upper=1.0)
    mapped_weight = (1.0 - feature_df["unmapped_holding_weight"]).clip(lower=0.0, upper=1.0)
    feature_df["holding_profile_confidence"] = (
        feature_df["top_profile_available"] * top_count_score * 0.30
        + feature_df["full_profile_available"] * full_count_score * 0.35
        + mapped_weight * 0.25
        + ((feature_df["top_profile_available"] + feature_df["full_profile_available"]) >= 2).astype(int) * 0.10
    ).clip(lower=0.0, upper=1.0)
    feature_df["feature_ready_flag"] = (
        (feature_df["holding_profile_confidence"] >= 0.45)
        & (
            pd.to_numeric(feature_df["top_stock_count"], errors="coerce").fillna(0) >= 5
            | (pd.to_numeric(feature_df["full_stock_count"], errors="coerce").fillna(0) >= 15)
        )
    ).astype(int)
    industry_cols = [col for col in feature_df.columns if col.startswith("industry_weight_")]
    for col in industry_cols:
        feature_df[col] = feature_df[col].fillna(0.0)
    feature_df["industry_other_weight"] = feature_df["industry_other_weight"].fillna(0.0)
    feature_df["industry_unmapped_weight"] = feature_df["industry_unmapped_weight"].fillna(1.0)
    return feature_df, industry_cols + ["industry_other_weight"]


def sample_labels(labels: pd.Series, cap: int = ACTIVE_SAMPLE_CAP) -> pd.Index:
    if len(labels) <= cap:
        return labels.index
    picks = []
    total = len(labels)
    for _, sub in labels.groupby(labels):
        quota = max(20, int(round(cap * len(sub) / total)))
        quota = min(quota, len(sub))
        picks.extend(sub.sample(quota, random_state=42).index.tolist())
    picks = list(dict.fromkeys(picks))
    return pd.Index(picks[:cap])


def behavior_validation_sample(labels: pd.Series, returns_df: pd.DataFrame) -> dict[str, float]:
    usable = [code for code in labels.index if code in returns_df.columns]
    if len(usable) < 40:
        return {"sample_count": len(usable), "within_corr": np.nan, "between_corr": np.nan, "corr_spread": np.nan}
    label_series = labels.loc[usable]
    sample_index = sample_labels(label_series)
    sample_labels_series = label_series.loc[sample_index]
    sample_returns = returns_df[sample_index].dropna(how="all", axis=1)
    sample_returns = sample_returns.loc[:, sample_returns.notna().sum() >= ACTIVE_MIN_RETURN_OBS]
    if sample_returns.shape[1] < 40:
        return {"sample_count": sample_returns.shape[1], "within_corr": np.nan, "between_corr": np.nan, "corr_spread": np.nan}
    sample_labels_series = sample_labels_series.loc[sample_returns.columns]
    corr = sample_returns.corr().to_numpy(dtype=float)
    label_values = sample_labels_series.to_numpy()
    upper = np.triu(np.ones_like(corr, dtype=bool), k=1)
    same = label_values[:, None] == label_values[None, :]
    within = corr[upper & same]
    between = corr[upper & ~same]
    within = within[~np.isnan(within)]
    between = between[~np.isnan(between)]
    within_mean = float(within.mean()) if within.size else np.nan
    between_mean = float(between.mean()) if between.size else np.nan
    spread = within_mean - between_mean if not np.isnan(within_mean) and not np.isnan(between_mean) else np.nan
    return {
        "sample_count": sample_returns.shape[1],
        "within_corr": within_mean,
        "between_corr": between_mean,
        "corr_spread": spread,
    }


def choose_active_k(feature_df: pd.DataFrame, feature_cols: list[str], returns_1y: pd.DataFrame) -> dict[str, object]:
    ready = feature_df[feature_df["feature_ready_flag"] == 1].copy()
    if ACTIVE_CLUSTER_MODE in ACTIVE_RULE_CLUSTER_MODES:
        compare_df = pd.DataFrame(
            [
                {
                    "method": ACTIVE_CLUSTER_MODE,
                    "k": 0,
                    "silhouette": np.nan,
                    "seed_stability": np.nan,
                    "behavior_sample_count_1y": np.nan,
                    "within_corr_1y": np.nan,
                    "between_corr_1y": np.nan,
                    "corr_spread_1y": np.nan,
                    "total_score": np.nan,
                    "method_reason": "申万行业先映射为经济板块，再识别强板块、跨市场、轮动和多元配置对象，避免 KMeans 粗分组造成行业错配",
                }
            ]
        )
        return {"compare_df": compare_df, "best_k": 0}
    X = ready[feature_cols].apply(pd.to_numeric, errors="coerce").fillna(0.0).to_numpy()
    X = StandardScaler().fit_transform(X)
    compare_rows = []
    for k in ACTIVE_K_RANGE:
        seed_labels = []
        silhouettes = []
        for seed in ACTIVE_SEEDS:
            model = KMeans(n_clusters=k, random_state=seed, n_init=10)
            labels = model.fit_predict(X)
            seed_labels.append(labels)
            silhouettes.append(silhouette_score(X, labels, sample_size=min(len(X), 1200), random_state=seed))
        stability = float(np.mean([adjusted_rand_score(seed_labels[0], other) for other in seed_labels[1:]]))
        label_series = pd.Series(seed_labels[0], index=ready["master_fund_code"].tolist())
        behavior = behavior_validation_sample(label_series, returns_1y)
        score_items = [np.mean(silhouettes), stability]
        if not np.isnan(behavior["corr_spread"]):
            score_items.append(max(behavior["corr_spread"], 0.0))
        score = float(np.mean(score_items))
        compare_rows.append(
            {
                "k": k,
                "silhouette": float(np.mean(silhouettes)),
                "seed_stability": stability,
                "behavior_sample_count_1y": behavior["sample_count"],
                "within_corr_1y": behavior["within_corr"],
                "between_corr_1y": behavior["between_corr"],
                "corr_spread_1y": behavior["corr_spread"],
                "total_score": score,
            }
        )
    compare_df = pd.DataFrame(compare_rows).sort_values(["total_score", "silhouette"], ascending=[False, False]).reset_index(drop=True)
    return {"compare_df": compare_df, "best_k": int(compare_df.iloc[0]["k"])}


def industry_feature_label(column_name: str) -> str:
    return column_name.replace("industry_weight_", "")


def active_theme_label(
    top_industries: list[str],
    avg_overseas_weight: float,
    avg_top5_stock_weight_sum: float,
    avg_industry_other_weight: float,
    avg_unmapped_weight: float,
) -> str:
    ordered_names = [name for name in top_industries[:6] if name]
    names = set(ordered_names)
    first = ordered_names[0] if ordered_names else ""
    second = ordered_names[1] if len(ordered_names) >= 2 else ""
    tech = {"电子", "通信", "计算机", "传媒", "国防军工", "半导体", "通信设备", "元器件", "软件服务", "互联网"}
    new_energy = {"电力设备", "电气设备", "有色金属", "基础化工", "机械设备", "汽车", "小金属", "铜", "化工原料", "专用机械"}
    medical = {"医药生物", "化学制药", "生物制药", "医疗保健", "医疗服务", "中药"}
    consumer = {"食品饮料", "农林牧渔", "家用电器", "商贸零售", "社会服务", "美容护理", "白酒", "旅游"}
    finance_cycle = {"银行", "非银金融", "房地产", "交通运输", "煤炭", "石油石化", "钢铁", "建筑材料"}
    if pd.notna(avg_overseas_weight) and avg_overseas_weight >= 0.15:
        return "主动权益/跨市场成长"
    if first in finance_cycle or len(names & {"银行", "非银金融", "房地产"}) >= 2:
        return "主动权益/金融周期均衡"
    if first in consumer or len(names & consumer) >= 3:
        return "主动权益/消费龙头"
    if first in medical:
        return "主动权益/医药科技成长"
    if (first in tech and second in tech) or len(names & tech) >= 3:
        return "主动权益/科技硬件成长"
    if ("电力设备" in names or "电气设备" in names or "有色金属" in names) and len(names & new_energy) >= 3:
        return "主动权益/新能源材料制造"
    if pd.notna(avg_top5_stock_weight_sum) and avg_top5_stock_weight_sum <= 25 and (
        safe_value(avg_industry_other_weight) + safe_value(avg_unmapped_weight) >= 0.25
    ):
        return "主动权益/大盘均衡配置"
    return "主动权益/多元均衡"


def safe_value(x) -> float:
    try:
        if pd.isna(x):
            return 0.0
        return float(x)
    except Exception:
        return 0.0


ACTIVE_THEME_ORDER = [
    ("AE_B01", "主动权益/TMT科技"),
    ("AE_B02", "主动权益/先进制造"),
    ("AE_B03", "主动权益/周期资源"),
    ("AE_B04", "主动权益/金融地产"),
    ("AE_B05", "主动权益/大消费"),
    ("AE_B06", "主动权益/医药生物"),
    ("AE_B07", "主动权益/公用基建"),
    ("AE_B08", "主动权益/跨市场成长"),
    ("AE_B09", "主动权益/板块轮动"),
    ("AE_B10", "主动权益/多元配置"),
]
ACTIVE_THEME_LABELS = dict(ACTIVE_THEME_ORDER)
ACTIVE_SECTOR_BASKETS = {
    "TMT科技": {"电子", "计算机", "通信", "传媒"},
    "先进制造": {"电力设备", "电气设备", "机械设备", "汽车", "国防军工"},
    "周期资源": {"有色金属", "石油石化", "煤炭", "基础化工", "钢铁", "建筑材料"},
    "金融地产": {"银行", "非银金融", "房地产"},
    "大消费": {"食品饮料", "家用电器", "商贸零售", "社会服务", "美容护理", "轻工制造", "纺织服饰", "农林牧渔"},
    "医药生物": {"医药生物"},
    "公用基建": {"公用事业", "环保", "建筑装饰", "交通运输"},
}
ACTIVE_SECTOR_TO_CLUSTER = {
    "TMT科技": "AE_B01",
    "先进制造": "AE_B02",
    "周期资源": "AE_B03",
    "金融地产": "AE_B04",
    "大消费": "AE_B05",
    "医药生物": "AE_B06",
    "公用基建": "AE_B07",
}
ACTIVE_INDUSTRY_TO_SECTOR = {
    industry: sector
    for sector, industries in ACTIVE_SECTOR_BASKETS.items()
    for industry in industries
}


def active_industry_weight(row: pd.Series, industry: str) -> float:
    return safe_value(row.get(f"industry_weight_{industry}", 0.0))


def active_basket_weight(row: pd.Series, industries: set[str]) -> float:
    return sum(active_industry_weight(row, industry) for industry in industries)


def active_sector_weights(row: pd.Series) -> dict[str, float]:
    return {
        sector: active_basket_weight(row, industries)
        for sector, industries in ACTIVE_SECTOR_BASKETS.items()
    }


def format_sector_weights(sector_weights: dict[str, float]) -> str:
    ranked = sorted(sector_weights.items(), key=lambda item: item[1], reverse=True)
    return ";".join(f"{sector}:{weight:.4f}" for sector, weight in ranked if weight > 0)


def active_top_sectors(sector_weights: dict[str, float]) -> tuple[str, float, list[str]]:
    ranked = sorted(sector_weights.items(), key=lambda item: item[1], reverse=True)
    positives = [(sector, weight) for sector, weight in ranked if weight > 0]
    if not positives:
        return "", 0.0, []
    top_sector, top_weight = positives[0]
    return top_sector, float(top_weight), [sector for sector, _ in positives[:4]]


def active_top_industries_for_row(row: pd.Series, industry_cols: list[str]) -> tuple[str, float, list[str]]:
    if not industry_cols:
        return "", 0.0, []
    weights = pd.to_numeric(row[industry_cols], errors="coerce").fillna(0.0).sort_values(ascending=False)
    top_names = [industry_feature_label(col) for col in weights[weights > 0].index[:6]]
    return top_names[0] if top_names else "", float(weights.iloc[0]) if len(weights) else 0.0, top_names


def active_subtheme_name(
    row: pd.Series,
    sector_name: str,
    text: str,
    top_industry: str,
) -> str:
    electronics = active_industry_weight(row, "电子")
    communication = active_industry_weight(row, "通信")
    computer = active_industry_weight(row, "计算机")
    media = active_industry_weight(row, "传媒")
    defense = active_industry_weight(row, "国防军工")
    electric = active_industry_weight(row, "电力设备") + active_industry_weight(row, "电气设备")
    auto = active_industry_weight(row, "汽车")
    machinery = active_industry_weight(row, "机械设备")
    chemical = active_industry_weight(row, "基础化工")
    nonferrous = active_industry_weight(row, "有色金属")
    petro = active_industry_weight(row, "石油石化")
    coal = active_industry_weight(row, "煤炭")
    bank = active_industry_weight(row, "银行")
    nonbank = active_industry_weight(row, "非银金融")
    real_estate = active_industry_weight(row, "房地产")
    agriculture = active_industry_weight(row, "农林牧渔")
    food = active_industry_weight(row, "食品饮料")
    digital_core = communication + computer + media
    new_energy_keyword = contains_any(text, [r"新能源", r"光伏", r"储能", r"电池", r"电力设备", r"智能车", r"汽车"])
    digital_keyword = contains_any(text, [r"人工智能", r"\bAI\b", r"计算机", r"数字", r"互联网", r"通信", r"软件", r"信息"])
    resource_keyword = contains_any(text, [r"黄金", r"贵金属", r"金银", r"珠宝", r"资源"])

    if sector_name == "TMT科技":
        if electronics >= 0.30:
            return "半导体电子"
        if digital_core >= 0.25 or digital_keyword:
            return "AI计算机通信"
        return "TMT综合"
    if sector_name == "先进制造":
        if electric >= 0.18 and (new_energy_keyword or electric + auto >= 0.30):
            return "新能源电力设备"
        if defense + machinery >= 0.25 or defense >= 0.12:
            return "高端制造军工"
        return "先进制造综合"
    if sector_name == "周期资源":
        if nonferrous >= 0.25 or (resource_keyword and nonferrous >= 0.12):
            return "有色贵金属"
        if petro + coal >= 0.25:
            return "能源煤化工"
        if chemical >= 0.20:
            return "基础化工材料"
        return "周期资源综合"
    if sector_name == "金融地产":
        if bank >= max(nonbank, real_estate):
            return "银行价值"
        if nonbank >= real_estate:
            return "非银金融"
        return "地产链价值"
    if sector_name == "大消费":
        if agriculture >= 0.18 and agriculture >= food:
            return "农业养殖"
        return "大消费综合"
    if sector_name == "公用基建":
        if top_industry == "交通运输":
            return "交运公用"
        return "公用基建综合"
    return sector_name


def active_theme_series(
    cluster_id: str,
    theme_type: str,
    confidence: float,
    top_names: list[str],
    top_sectors: list[str],
    sector_weights: dict[str, float],
    sector_name: str,
    sector_weight: float,
    subtheme_name: str,
) -> pd.Series:
    return pd.Series(
        {
            "cluster_id": cluster_id,
            "cluster_name": ACTIVE_THEME_LABELS[cluster_id],
            "active_theme_type": theme_type,
            "active_theme_confidence": min(1.0, max(0.0, confidence)),
            "active_theme_top_industries": ";".join(top_names),
            "active_sector_name": sector_name,
            "active_sector_weight": sector_weight,
            "active_top_sectors": ";".join(top_sectors),
            "active_sector_weights": format_sector_weights(sector_weights),
            "active_subtheme_name": subtheme_name,
        }
    )


def classify_active_theme_row(row: pd.Series, industry_cols: list[str]) -> pd.Series:
    top_industry, top_weight, top_names = active_top_industries_for_row(row, industry_cols)
    text = normalize_text(f"{row.get('master_fund_name', '')} {row.get('benchmark', '')}")
    overseas = safe_value(row.get("bench_overseas_equity_weight", 0.0))
    top5_stock_weight = safe_value(row.get("top5_stock_weight_sum", np.nan))
    sector_weights = active_sector_weights(row)
    top_sector, top_sector_weight, top_sectors = active_top_sectors(sector_weights)
    top_sector = top_sector or ACTIVE_INDUSTRY_TO_SECTOR.get(top_industry, "")
    top_sector_weight = top_sector_weight or sector_weights.get(top_sector, top_weight)

    if overseas >= 0.30 or (overseas >= 0.15 and top_sector_weight < 0.50):
        return active_theme_series(
            "AE_B08",
            "cross_border",
            overseas,
            top_names,
            top_sectors,
            sector_weights,
            "跨市场成长",
            overseas,
            "跨市场成长",
        )

    if top_sector in ACTIVE_SECTOR_TO_CLUSTER and (
        top_sector_weight >= 0.42
        or (top_sector_weight >= 0.35 and ACTIVE_INDUSTRY_TO_SECTOR.get(top_industry) == top_sector)
        or (top_sector == "周期资源" and top_sector_weight >= 0.32 and contains_any(text, [r"黄金", r"贵金属", r"金银", r"珠宝", r"资源", r"周期"]))
        or (top_sector == "TMT科技" and top_sector_weight >= 0.32 and contains_any(text, [r"科技", r"数字", r"信息", r"人工智能", r"\bAI\b"]))
        or (top_sector == "先进制造" and top_sector_weight >= 0.32 and contains_any(text, [r"新能源", r"制造", r"高端", r"军工", r"电力设备"]))
    ):
        cluster_id = ACTIVE_SECTOR_TO_CLUSTER[top_sector]
        return active_theme_series(
            cluster_id,
            "sector_focused",
            max(top_sector_weight, top_weight),
            top_names,
            top_sectors,
            sector_weights,
            top_sector,
            top_sector_weight,
            active_subtheme_name(row, top_sector, text, top_industry),
        )

    sector_count_15 = sum(1 for weight in sector_weights.values() if weight >= 0.15)
    if top_sector_weight <= 0.48 and sector_count_15 >= 2 and (
        pd.isna(top5_stock_weight) or top5_stock_weight <= ACTIVE_ROTATION_TOP5_STOCK_MAX_WEIGHT
    ):
        return active_theme_series(
            "AE_B09",
            "sector_rotation_candidate",
            max(0.35, 1.0 - top_sector_weight),
            top_names,
            top_sectors,
            sector_weights,
            top_sector or "板块轮动",
            top_sector_weight,
            "板块轮动",
        )

    return active_theme_series(
        "AE_B10",
        "multi_sector",
        max(0.30, top_sector_weight),
        top_names,
        top_sectors,
        sector_weights,
        top_sector or "多元配置",
        top_sector_weight,
        "多元配置",
    )


def build_active_clusters(feature_df: pd.DataFrame, feature_cols: list[str], best_k: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    ready = feature_df[feature_df["feature_ready_flag"] == 1].copy()
    x_raw = ready[feature_cols].apply(pd.to_numeric, errors="coerce").fillna(0.0)
    industry_cols = [col for col in feature_cols if col.startswith("industry_weight_")]
    if ACTIVE_CLUSTER_MODE in ACTIVE_RULE_CLUSTER_MODES:
        theme_df = ready.apply(lambda row: classify_active_theme_row(row, industry_cols), axis=1)
        ready = pd.concat([ready.reset_index(drop=True), theme_df.reset_index(drop=True)], axis=1)
        x_scaled = StandardScaler().fit_transform(x_raw.to_numpy())
        scaled_df = pd.DataFrame(x_scaled, index=ready.index, columns=feature_cols)
        distances = pd.Series(np.nan, index=ready.index, dtype=float)
        for cluster_id, idx in ready.groupby("cluster_id").groups.items():
            center = scaled_df.loc[list(idx)].mean(axis=0).to_numpy()
            distances.loc[list(idx)] = np.linalg.norm(scaled_df.loc[list(idx)].to_numpy() - center, axis=1)
        ready["distance_to_centroid"] = distances
    else:
        scaler = StandardScaler()
        x_scaled = scaler.fit_transform(x_raw.to_numpy())
        model = KMeans(n_clusters=best_k, random_state=42, n_init=20)
        labels = model.fit_predict(x_scaled)
        ready["cluster_id"] = [f"AE_{label + 1:02d}" for label in labels]
        ready["distance_to_centroid"] = np.linalg.norm(x_scaled - model.cluster_centers_[labels], axis=1)
        ready[
            [
                "cluster_name",
                "active_theme_type",
                "active_theme_confidence",
                "active_theme_top_industries",
                "active_sector_name",
                "active_sector_weight",
                "active_top_sectors",
                "active_sector_weights",
                "active_subtheme_name",
            ]
        ] = ""
    summary_rows = []
    for cluster_id, sub in ready.groupby("cluster_id", sort=False):
        center = sub[feature_cols].mean()
        top_industries_full = center[industry_cols].sort_values(ascending=False).head(6).index.tolist()
        top_industries_full = [industry_feature_label(name) for name in top_industries_full]
        top_industries = top_industries_full[:2]
        avg_overseas_weight = sub["bench_overseas_equity_weight"].mean()
        avg_top5_stock_weight_sum = sub["top5_stock_weight_sum"].mean()
        avg_industry_other_weight = sub["industry_other_weight"].mean() if "industry_other_weight" in sub.columns else np.nan
        avg_unmapped_weight = sub["industry_unmapped_weight"].mean() if "industry_unmapped_weight" in sub.columns else np.nan
        display_label = (
            str(sub["cluster_name"].iloc[0])
            if ACTIVE_CLUSTER_MODE in ACTIVE_RULE_CLUSTER_MODES and "cluster_name" in sub.columns
            else active_theme_label(
                top_industries_full,
                avg_overseas_weight,
                avg_top5_stock_weight_sum,
                avg_industry_other_weight,
                avg_unmapped_weight,
            )
        )
        raw_label_name = "/".join(top_industries) if top_industries else "均衡"
        summary_rows.append(
            {
                "cluster_id": cluster_id,
                "cluster_name": display_label,
                "raw_cluster_label": f"主动权益/{raw_label_name}",
                "top_industries_full": ";".join(top_industries_full),
                "member_count": len(sub),
                "top_industry_1": top_industries[0] if len(top_industries) >= 1 else "",
                "top_industry_2": top_industries[1] if len(top_industries) >= 2 else "",
                "avg_overseas_weight": avg_overseas_weight,
                "avg_bond_weight": sub["bench_bond_weight"].mean(),
                "avg_top5_stock_weight_sum": avg_top5_stock_weight_sum,
                "avg_industry_other_weight": avg_industry_other_weight,
                "avg_industry_unmapped_weight": avg_unmapped_weight,
                "avg_holding_profile_confidence": sub["holding_profile_confidence"].mean()
                if "holding_profile_confidence" in sub.columns
                else np.nan,
                "active_theme_type": sub["active_theme_type"].mode().iloc[0] if "active_theme_type" in sub.columns and not sub.empty else "",
                "avg_active_theme_confidence": sub["active_theme_confidence"].mean()
                if "active_theme_confidence" in sub.columns
                else np.nan,
                "main_sector_name": sub["active_sector_name"].mode().iloc[0]
                if "active_sector_name" in sub.columns and not sub.empty
                else "",
                "avg_active_sector_weight": sub["active_sector_weight"].mean()
                if "active_sector_weight" in sub.columns
                else np.nan,
                "top_subthemes": ";".join(sub["active_subtheme_name"].dropna().astype(str).value_counts().head(5).index.tolist())
                if "active_subtheme_name" in sub.columns and not sub.empty
                else "",
                "cluster_method": ACTIVE_CLUSTER_MODE,
            }
        )
    order = {cluster_id: rank for rank, (cluster_id, _) in enumerate(ACTIVE_THEME_ORDER)}
    summary_df = pd.DataFrame(summary_rows)
    summary_df["_sort_order"] = summary_df["cluster_id"].map(order).fillna(999)
    return ready, summary_df.sort_values(["_sort_order", "cluster_id"]).drop(columns=["_sort_order"])


def build_active_quant_subclusters(
    cluster_df: pd.DataFrame,
    returns_1y: pd.DataFrame,
    returns_3y: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    out = cluster_df.copy()
    out["cluster_name"] = out["cluster_name"].fillna(out["cluster_id"])
    out["parent_cluster_id"] = out["cluster_id"]
    out["parent_cluster_name"] = out["cluster_name"]
    out["strategy_subgroup"] = ""
    out["subcluster_id"] = ""
    out["subcluster_label"] = ""
    out["quant_subcluster_formal_flag"] = 0
    out["active_object_id"] = out["cluster_id"]
    out["active_object_label"] = out["cluster_name"]

    candidate_rows = []
    for cluster_id, sub in out.groupby("cluster_id"):
        cluster_name = str(sub["cluster_name"].iloc[0] or cluster_id)
        strong_sub = sub[sub["r1_quant_keyword_tier"].fillna("none") == ACTIVE_QUANT_STRONG_TIER].copy()
        weak_sub = sub[sub["r1_quant_keyword_tier"].fillna("none") == "weak"].copy()
        any_sub = sub[sub["r1_quant_keyword_flag"].fillna(0).astype(int) == 1].copy()

        strong_ret_1y = subset_group_returns(returns_1y, strong_sub["master_fund_code"].tolist())
        strong_ret_3y = subset_group_returns(returns_3y, strong_sub["master_fund_code"].tolist())

        strong_count = len(strong_sub)
        parent_count = len(sub)
        strong_share = strong_count / parent_count if parent_count else np.nan
        return_member_count_1y = int(strong_ret_1y.shape[1])
        return_member_count_3y = int(strong_ret_3y.shape[1])
        formal_flag = int(
            strong_count >= ACTIVE_QUANT_SUBCLUSTER_MIN_COUNT
            and strong_share >= ACTIVE_QUANT_SUBCLUSTER_MIN_SHARE
            and return_member_count_1y >= ACTIVE_QUANT_SUBCLUSTER_MIN_RETURN_COUNT
        )
        subcluster_id = f"{cluster_id}{ACTIVE_QUANT_SUBCLUSTER_SUFFIX}" if formal_flag else ""
        subcluster_label = f"{cluster_name}/{ACTIVE_QUANT_STRATEGY_SUBGROUP}" if formal_flag else ""

        candidate_rows.append(
            {
                "cluster_id": cluster_id,
                "cluster_name": cluster_name,
                "parent_member_count": parent_count,
                "quant_keyword_any_count": len(any_sub),
                "quant_keyword_weak_count": len(weak_sub),
                "quant_keyword_strong_count": strong_count,
                "quant_keyword_strong_share": strong_share,
                "return_member_count_1y": return_member_count_1y,
                "within_corr_1y": upper_triangle_mean(strong_ret_1y.corr()) if strong_ret_1y.shape[1] >= 2 else np.nan,
                "return_member_count_3y": return_member_count_3y,
                "within_corr_3y": upper_triangle_mean(strong_ret_3y.corr()) if strong_ret_3y.shape[1] >= 2 else np.nan,
                "quant_subcluster_formal_flag": formal_flag,
                "quant_subcluster_id": subcluster_id,
                "quant_subcluster_label": subcluster_label,
            }
        )

        if formal_flag:
            mask = (out["cluster_id"] == cluster_id) & (out["r1_quant_keyword_tier"].fillna("none") == ACTIVE_QUANT_STRONG_TIER)
            out.loc[mask, "strategy_subgroup"] = ACTIVE_QUANT_STRATEGY_SUBGROUP
            out.loc[mask, "subcluster_id"] = subcluster_id
            out.loc[mask, "subcluster_label"] = subcluster_label
            out.loc[mask, "quant_subcluster_formal_flag"] = 1
            out.loc[mask, "active_object_id"] = subcluster_id
            out.loc[mask, "active_object_label"] = subcluster_label

    candidate_df = pd.DataFrame(candidate_rows).sort_values("cluster_id").reset_index(drop=True)
    return out, candidate_df


def build_active_quant_anchor_views(cluster_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    quant_df = cluster_df[cluster_df["r1_quant_keyword_flag"].fillna(0).astype(int) == 1].copy()
    detail_columns = [
        "master_fund_code",
        "master_fund_name",
        "benchmark",
        "cluster_id",
        "cluster_name",
        "active_object_id",
        "active_object_label",
        "strategy_subgroup",
        "r1_quant_keyword_tier",
        "r1_quant_anchor_flag",
        "r1_quant_anchor_bucket",
        "r1_quant_anchor_index",
        "r1_quant_anchor_reason",
    ]
    summary_columns = [
        "active_object_id",
        "active_object_label",
        "cluster_id",
        "cluster_name",
        "strategy_subgroup",
        "quant_anchor_bucket_effective",
        "quant_anchor_index_effective",
        "member_count",
    ]
    if quant_df.empty:
        return pd.DataFrame(columns=detail_columns), pd.DataFrame(columns=summary_columns)
    for column, default in [
        ("cluster_name", ""),
        ("active_object_id", ""),
        ("active_object_label", ""),
        ("strategy_subgroup", ""),
        ("r1_quant_anchor_flag", 0),
        ("r1_quant_anchor_bucket", "none"),
        ("r1_quant_anchor_index", ""),
        ("r1_quant_anchor_reason", ""),
        ("benchmark", ""),
    ]:
        if column not in quant_df.columns:
            quant_df[column] = default
    quant_df["r1_quant_anchor_flag"] = quant_df["r1_quant_anchor_flag"].fillna(0).astype(int)
    quant_df["quant_anchor_bucket_effective"] = np.where(
        quant_df["r1_quant_anchor_flag"] == 1,
        quant_df["r1_quant_anchor_bucket"].replace("", "none"),
        "非指数锚量化",
    )
    quant_df["quant_anchor_index_effective"] = np.where(
        quant_df["r1_quant_anchor_flag"] == 1,
        quant_df["r1_quant_anchor_index"].replace("", "其他指数"),
        "none",
    )
    detail_df = quant_df[detail_columns].copy().sort_values(
        [
            "active_object_id",
            "r1_quant_anchor_flag",
            "r1_quant_anchor_bucket",
            "r1_quant_anchor_index",
            "master_fund_code",
        ],
        ascending=[True, False, True, True, True],
    )
    summary_df = (
        quant_df.groupby(
            [
                "active_object_id",
                "active_object_label",
                "cluster_id",
                "cluster_name",
                "strategy_subgroup",
                "quant_anchor_bucket_effective",
                "quant_anchor_index_effective",
            ],
            as_index=False,
        )
        .agg(member_count=("master_fund_code", "count"))
        .sort_values(["active_object_id", "member_count", "quant_anchor_index_effective"], ascending=[True, False, True])
        .reset_index(drop=True)
    )
    return detail_df, summary_df


def build_active_representatives(cluster_df: pd.DataFrame, returns_1y: pd.DataFrame) -> pd.DataFrame:
    group_col = "active_object_id" if "active_object_id" in cluster_df.columns else "cluster_id"
    label_col = "active_object_label" if "active_object_label" in cluster_df.columns else "cluster_name"
    rows = []
    for cluster_id, sub in cluster_df.groupby(group_col):
        codes = [c for c in sub["master_fund_code"].tolist() if c in returns_1y.columns]
        sub_ret = returns_1y[codes].dropna(how="all", axis=1) if codes else pd.DataFrame()
        scored = sub.copy()
        scored["avg_corr_to_cluster_1y"] = scored["master_fund_code"].map(
            average_group_correlations(sub_ret)
        )
        scored = scored.sort_values(
            ["distance_to_centroid", "avg_corr_to_cluster_1y", "history_months", "master_fund_code"],
            ascending=[True, False, False, True],
        )
        family_method = (
            "主动权益/板块映射+轮动分层+量化关键词切片"
            if "strategy_subgroup" in sub.columns and str(sub["strategy_subgroup"].iloc[0]) == ACTIVE_QUANT_STRATEGY_SUBGROUP
            else "主动权益/板块映射+轮动分层"
        )
        for rank, (_, row) in enumerate(scored.head(3).iterrows(), start=1):
            rows.append(
                {
                    "family_method": family_method,
                    "representative_group": cluster_id,
                    "representative_group_label": sub[label_col].iloc[0] if label_col in sub.columns else cluster_id,
                    "representative_rank": rank,
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "history_months": row["history_months"],
                    "distance_to_centroid": row["distance_to_centroid"],
                    "avg_corr_to_group_1y": row["avg_corr_to_cluster_1y"],
                    "strategy_subgroup": row["strategy_subgroup"] if "strategy_subgroup" in row.index else "",
                }
            )
    return pd.DataFrame(rows)


def build_passive_outputs(core_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    passive_df = core_df[core_df["r1_hard_class_lv1"] == "被动权益"].copy()
    passive_df[["index_proxy_key", "index_proxy_name"]] = passive_df.apply(lambda row: pd.Series(passive_index_proxy(row)), axis=1)
    passive_df["passive_subpool"] = passive_df.apply(lambda row: classify_passive_subpool(row["index_proxy_name"], row), axis=1)
    passive_df["cluster_object_id"] = passive_df.groupby(["passive_subpool", "index_proxy_key"]).ngroup().map(lambda x: f"OFF_R2A_{x + 1:04d}")
    same_index = (
        passive_df.groupby(["cluster_object_id", "passive_subpool", "index_proxy_key", "index_proxy_name"], as_index=False)
        .agg(
            member_count=("master_fund_code", "count"),
            member_fund_codes=("master_fund_code", lambda s: ";".join(sorted(s))),
            member_fund_names=("master_fund_name", lambda s: ";".join(s)),
            member_lv2s=("r1_hard_class_lv2", lambda s: ";".join(sorted(set(s)))),
        )
    )
    same_index["same_index_merge_flag"] = (same_index["member_count"] > 1).astype(int)
    returns_1y = weekly_returns(passive_df["master_fund_code"].tolist(), RETURN_START_1Y)
    returns_3y = weekly_returns(passive_df["master_fund_code"].tolist(), RETURN_START_3Y)
    validation_rows = []
    for _, group_row in same_index.iterrows():
        codes = str(group_row["member_fund_codes"]).split(";")
        sub_ret_1y = returns_1y[[c for c in codes if c in returns_1y.columns]].dropna(how="all", axis=1)
        sub_ret_3y = returns_3y[[c for c in codes if c in returns_3y.columns]].dropna(how="all", axis=1)
        validation_rows.append(
            {
                "cluster_object_id": group_row["cluster_object_id"],
                "passive_subpool": group_row["passive_subpool"],
                "member_count": group_row["member_count"],
                "return_count_1y": sub_ret_1y.shape[1],
                "within_corr_1y": upper_triangle_mean(sub_ret_1y.corr()) if sub_ret_1y.shape[1] >= 2 else np.nan,
                "return_count_3y": sub_ret_3y.shape[1],
                "within_corr_3y": upper_triangle_mean(sub_ret_3y.corr()) if sub_ret_3y.shape[1] >= 2 else np.nan,
            }
        )
    rep_rows = []
    for object_id, sub in passive_df.groupby("cluster_object_id"):
        codes = [c for c in sub["master_fund_code"].tolist() if c in returns_1y.columns]
        sub_ret = returns_1y[codes].dropna(how="all", axis=1) if codes else pd.DataFrame()
        scored = sub.copy()
        scored["avg_corr_to_group_1y"] = scored["master_fund_code"].map(
            average_group_correlations(sub_ret)
        )
        scored = scored.sort_values(["avg_corr_to_group_1y", "history_months", "master_fund_code"], ascending=[False, False, True])
        proxy_name = scored["index_proxy_name"].iloc[0]
        for rank, (_, row) in enumerate(scored.head(3).iterrows(), start=1):
            rep_rows.append(
                {
                    "family_method": "被动权益/同指数归并",
                    "representative_group": object_id,
                    "representative_rank": rank,
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "history_months": row["history_months"],
                    "avg_corr_to_group_1y": row["avg_corr_to_group_1y"],
                    "index_proxy_name": proxy_name,
                    "passive_subpool": row["passive_subpool"],
                }
            )
    return passive_df, same_index.sort_values(["passive_subpool", "index_proxy_name"]), pd.DataFrame(validation_rows), pd.DataFrame(rep_rows)


def build_family_method_matrix(core_df: pd.DataFrame, active_feature_df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    family_methods = {
        "被动权益": ("同benchmark/index_proxy归并 + 子池规则分组", "同组周频净值相关性验证", "index_proxy_object", "场外被动工具缺少统一 tracking_index_code，首轮先冻结同指数归并，不上复杂无监督聚类"),
        "主动权益": ("申万行业板块映射 + 强板块/轮动分层", "1年/3年周频净值行为验证", "master_fund", "主动权益先将申万行业聚合为经济板块，再识别强板块、跨市场、轮动和多元配置对象"),
        "债券类": ("benchmark/name 规则分组", "同组周频净值相关性验证", "rule_group_object", "债券底层仓位公开不足，先按收益来源结构做规则分组"),
        "固收+": ("benchmark结构规则分组", "同组周频净值相关性验证", "rule_group_object", "固收+ 可用 benchmark 股债结构拆分，先冻结收益来源组"),
        "QDII": ("区域+资产类别规则分组", "同组周频净值相关性验证", "rule_group_object", "QDII 持仓覆盖低且异质性高，先按区域与资产类别分组"),
        "FOF": ("养老目标/风险类型规则分组", "同组周频净值相关性验证", "rule_group_object", "FOF 先按目标日期/目标风险分组，不强上无监督聚类"),
        "商品": ("商品类别规则分组", "同组周频净值相关性验证", "rule_group_object", "商品家族样本小且结构清晰，规则分组已足够"),
        "现金管理": ("skip", "none", "direct_keep", "现金管理首轮不进入 R2 正式聚类，直接留给 R4 模板处理"),
    }
    for family_lv1, sub in core_df.groupby("r1_hard_class_lv1"):
        core_count = len(sub)
        feature_ready = int((active_feature_df["feature_ready_flag"] == 1).sum()) if family_lv1 == "主动权益" else 0
        pending = int((active_feature_df["feature_ready_flag"] == 0).sum()) if family_lv1 == "主动权益" else 0
        rows.append(
            {
                "family_lv1": family_lv1,
                "core_count": core_count,
                "feature_ready_count": feature_ready,
                "feature_ready_ratio": feature_ready / core_count if core_count else np.nan,
                "primary_method": family_methods[family_lv1][0],
                "validation_method": family_methods[family_lv1][1],
                "cluster_unit": family_methods[family_lv1][2],
                "method_reason": family_methods[family_lv1][3],
                "pending_count": pending,
                "formal_scope_flag": 0 if family_lv1 == "现金管理" else 1,
            }
        )
    return pd.DataFrame(rows).sort_values("family_lv1")


def main() -> None:
    core_df = read_csv(R1_CORE)

    passive_member_df, passive_group_df, passive_validation_df, passive_rep_df = build_passive_outputs(core_df)

    active_df = core_df[core_df["r1_hard_class_lv1"] == "主动权益"].copy()
    returns_active_1y = weekly_returns(active_df["master_fund_code"].tolist(), RETURN_START_1Y)
    returns_active_3y = weekly_returns(active_df["master_fund_code"].tolist(), RETURN_START_3Y)
    active_feature_df, active_industry_cols = build_active_feature_matrix(active_df)
    active_return_profile_df, active_return_cols = build_active_return_profile(active_df, returns_active_1y, returns_active_3y)
    active_feature_df = active_feature_df.merge(active_return_profile_df, on="master_fund_code", how="left")
    active_feature_cols = [
        "bench_domestic_equity_weight",
        "bench_overseas_equity_weight",
        "bench_bond_weight",
        "top1_stock_weight",
        "top3_stock_weight_sum",
        "top5_stock_weight_sum",
        "disclosed_stock_count",
        "holding_hhi",
    ] + active_industry_cols + active_return_cols
    active_compare = choose_active_k(active_feature_df, active_feature_cols, returns_active_1y)
    active_cluster_df, active_cluster_summary_df = build_active_clusters(active_feature_df, active_feature_cols, active_compare["best_k"])
    if "cluster_name" not in active_cluster_df.columns or active_cluster_df["cluster_name"].fillna("").eq("").all():
        active_cluster_df = active_cluster_df.merge(active_cluster_summary_df[["cluster_id", "cluster_name"]], on="cluster_id", how="left")
    active_cluster_df, active_quant_candidate_df = build_active_quant_subclusters(active_cluster_df, returns_active_1y, returns_active_3y)
    active_quant_anchor_detail_df, active_quant_anchor_summary_df = build_active_quant_anchor_views(active_cluster_df)
    active_cluster_summary_df = active_cluster_summary_df.merge(
        active_quant_candidate_df[
            [
                "cluster_id",
                "quant_keyword_any_count",
                "quant_keyword_weak_count",
                "quant_keyword_strong_count",
                "quant_keyword_strong_share",
                "quant_subcluster_formal_flag",
                "quant_subcluster_id",
                "quant_subcluster_label",
            ]
        ],
        on="cluster_id",
        how="left",
    )
    active_validation_1y = behavior_validation_sample(
        pd.Series(active_cluster_df["active_object_id"].values, index=active_cluster_df["master_fund_code"]),
        returns_active_1y,
    )
    active_validation_3y = behavior_validation_sample(
        pd.Series(active_cluster_df["active_object_id"].values, index=active_cluster_df["master_fund_code"]),
        returns_active_3y,
    )
    active_validation_df = pd.DataFrame(
        [
            {
                "best_k": active_compare["best_k"],
                "feature_ready_count": int((active_feature_df["feature_ready_flag"] == 1).sum()),
                "pending_count": int((active_feature_df["feature_ready_flag"] == 0).sum()),
                "sample_count_1y": active_validation_1y["sample_count"],
                "within_corr_1y": active_validation_1y["within_corr"],
                "between_corr_1y": active_validation_1y["between_corr"],
                "corr_spread_1y": active_validation_1y["corr_spread"],
                "sample_count_3y": active_validation_3y["sample_count"],
                "within_corr_3y": active_validation_3y["within_corr"],
                "between_corr_3y": active_validation_3y["between_corr"],
                "corr_spread_3y": active_validation_3y["corr_spread"],
            }
        ]
    )
    active_rep_df = build_active_representatives(active_cluster_df, returns_active_1y)
    active_cluster_map = active_cluster_df[
        [
            "master_fund_code",
            "cluster_id",
            "cluster_name",
            "parent_cluster_id",
            "parent_cluster_name",
            "strategy_subgroup",
            "subcluster_id",
            "subcluster_label",
            "quant_subcluster_formal_flag",
            "active_object_id",
            "active_object_label",
            "active_theme_type",
            "active_theme_confidence",
            "active_theme_top_industries",
            "active_sector_name",
            "active_sector_weight",
            "active_top_sectors",
            "active_sector_weights",
            "active_subtheme_name",
        ]
    ].drop_duplicates()
    active_object_df = active_feature_df.merge(active_cluster_map, on="master_fund_code", how="left")

    bond_df = core_df[core_df["r1_hard_class_lv1"] == "债券类"].copy()
    bond_public_profile = build_bond_public_profile(bond_df)
    if not bond_public_profile.empty:
        bond_df = bond_df.merge(bond_public_profile, on="master_fund_code", how="left")
    bond_df["rule_group"] = bond_df.apply(classify_bond_group, axis=1)
    returns_bond_1y = weekly_returns(bond_df["master_fund_code"].tolist(), RETURN_START_1Y)
    returns_bond_3y = weekly_returns(bond_df["master_fund_code"].tolist(), RETURN_START_3Y)
    bond_validation_df = build_group_validation(bond_df, returns_bond_1y, returns_bond_3y, "rule_group")
    bond_rep_df = build_group_representatives(bond_df, returns_bond_1y, "rule_group", "债券类/规则分组")

    fi_plus_df = core_df[core_df["r1_hard_class_lv1"] == "固收+"].copy()
    fi_plus_df["rule_group"] = fi_plus_df.apply(classify_fixed_income_plus_group, axis=1)
    returns_fi_1y = weekly_returns(fi_plus_df["master_fund_code"].tolist(), RETURN_START_1Y)
    returns_fi_3y = weekly_returns(fi_plus_df["master_fund_code"].tolist(), RETURN_START_3Y)
    fi_validation_df = build_group_validation(fi_plus_df, returns_fi_1y, returns_fi_3y, "rule_group")
    fi_rep_df = build_group_representatives(fi_plus_df, returns_fi_1y, "rule_group", "固收+/规则分组")
    bond_fi_group_df = pd.concat([bond_df, fi_plus_df], ignore_index=True)
    bond_fi_validation_df = pd.concat(
        [bond_validation_df.assign(family_lv1="债券类"), fi_validation_df.assign(family_lv1="固收+")],
        ignore_index=True,
    )
    bond_fi_rep_df = pd.concat([bond_rep_df, fi_rep_df], ignore_index=True)

    extra_df = core_df[core_df["r1_hard_class_lv1"].isin(["QDII", "FOF", "商品", "现金管理"])].copy()
    extra_df["rule_group"] = extra_df.apply(
        lambda row: classify_qdii_group(row)
        if row["r1_hard_class_lv1"] == "QDII"
        else classify_fof_group(row)
        if row["r1_hard_class_lv1"] == "FOF"
        else classify_direct_group(row),
        axis=1,
    )
    extra_eval_df = extra_df[extra_df["r1_hard_class_lv1"] != "现金管理"].copy()
    returns_extra_1y = weekly_returns(extra_eval_df["master_fund_code"].tolist(), RETURN_START_1Y)
    returns_extra_3y = weekly_returns(extra_eval_df["master_fund_code"].tolist(), RETURN_START_3Y)
    extra_validation_df = build_group_validation(extra_eval_df, returns_extra_1y, returns_extra_3y, "rule_group")
    extra_rep_df = build_group_representatives(extra_eval_df, returns_extra_1y, "rule_group", "QDII/FOF/商品/规则分组")

    family_method_df = build_family_method_matrix(core_df, active_feature_df)
    bond_rule_map = bond_df.set_index("master_fund_code").to_dict("index") if not bond_df.empty else {}

    object_rows = []
    for _, row in core_df.iterrows():
        if row["r1_hard_class_lv1"] == "被动权益":
            sub = passive_member_df.loc[passive_member_df["master_fund_code"] == row["master_fund_code"]].iloc[0]
            object_rows.append(
                {
                    "cluster_scope_version": "OFF_R2_v1",
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "formal_scope_flag": 1,
                    "primary_method": "被动权益/同指数归并",
                    "cluster_unit_key": sub["cluster_object_id"],
                    "passive_subpool": sub.get("passive_subpool", ""),
                    "index_proxy_name": sub.get("index_proxy_name", ""),
                    "feature_ready_flag": 1,
                    "method_reason": f"按 benchmark/index_proxy 归并，子池={sub['passive_subpool']}",
                }
            )
        elif row["r1_hard_class_lv1"] == "主动权益":
            sub = active_object_df.loc[active_object_df["master_fund_code"] == row["master_fund_code"]].iloc[0]
            active_object_id = sub["active_object_id"] if int(sub["feature_ready_flag"]) == 1 and str(sub.get("active_object_id", "")) else ""
            subcluster_formal_flag = int(
                int(sub["feature_ready_flag"]) == 1
                and str(sub.get("active_object_id", ""))
                and str(sub.get("active_object_id", "")) != str(sub.get("cluster_id", ""))
            )
            primary_method = (
                "主动权益/板块映射+轮动分层+量化关键词切片"
                if int(sub["feature_ready_flag"]) == 1 and subcluster_formal_flag == 1
                else "主动权益/板块映射+轮动分层"
            )
            if int(sub["feature_ready_flag"]) == 1 and subcluster_formal_flag == 1:
                method_reason = f"最新股票持仓可用，先进入 {sub['cluster_id']} 板块/轮动对象，再按量化关键词切出{ACTIVE_QUANT_STRATEGY_SUBGROUP}子群"
            elif int(sub["feature_ready_flag"]) == 1:
                method_reason = "最新股票持仓可用，进入正式主动权益板块/轮动对象"
            else:
                method_reason = "最新股票持仓覆盖不足，进入主动权益 pending 队列"
            object_rows.append(
                {
                    "cluster_scope_version": "OFF_R2_v1",
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "formal_scope_flag": 1,
                    "primary_method": primary_method,
                    "cluster_unit_key": active_object_id,
                    "parent_cluster_unit_key": sub["cluster_id"] if int(sub["feature_ready_flag"]) == 1 else "",
                    "feature_ready_flag": int(sub["feature_ready_flag"]),
                    "strategy_subgroup": sub.get("strategy_subgroup", ""),
                    "subcluster_formal_flag": subcluster_formal_flag,
                    "active_theme_type": sub.get("active_theme_type", ""),
                    "active_theme_confidence": sub.get("active_theme_confidence", np.nan),
                    "active_theme_top_industries": sub.get("active_theme_top_industries", ""),
                    "active_sector_name": sub.get("active_sector_name", ""),
                    "active_sector_weight": sub.get("active_sector_weight", np.nan),
                    "active_top_sectors": sub.get("active_top_sectors", ""),
                    "active_sector_weights": sub.get("active_sector_weights", ""),
                    "active_subtheme_name": sub.get("active_subtheme_name", ""),
                    "bench_overseas_equity_weight": sub.get("bench_overseas_equity_weight", np.nan),
                    "method_reason": method_reason,
                }
            )
        elif row["r1_hard_class_lv1"] == "债券类":
            bond_info = bond_rule_map.get(row["master_fund_code"], {})
            object_rows.append(
                {
                    "cluster_scope_version": "OFF_R2_v1",
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "formal_scope_flag": 1,
                    "primary_method": "债券类/规则分组",
                    "cluster_unit_key": bond_info.get("rule_group", classify_bond_group(row)),
                    "feature_ready_flag": 1,
                    "passive_subpool": "",
                    "index_proxy_name": "",
                    "bond_public_data_status": bond_info.get("bond_public_data_status", ""),
                    "bond_public_report_date": bond_info.get("bond_public_report_date", ""),
                    "bond_public_available_date": bond_info.get("bond_public_available_date", ""),
                    "bond_public_holding_count": bond_info.get("bond_public_holding_count", np.nan),
                    "bond_public_policy_weight": bond_info.get("bond_public_policy_weight", np.nan),
                    "bond_public_rate_weight": bond_info.get("bond_public_rate_weight", np.nan),
                    "bond_public_credit_weight": bond_info.get("bond_public_credit_weight", np.nan),
                    "bond_public_cd_weight": bond_info.get("bond_public_cd_weight", np.nan),
                    "bond_public_convertible_weight": bond_info.get("bond_public_convertible_weight", np.nan),
                    "bond_public_other_weight": bond_info.get("bond_public_other_weight", np.nan),
                    "bond_public_dominant_type": bond_info.get("bond_public_dominant_type", ""),
                    "bond_public_dominant_weight": bond_info.get("bond_public_dominant_weight", np.nan),
                    "bond_public_top_names": bond_info.get("bond_public_top_names", ""),
                    "method_reason": "按 benchmark 与名称语义冻结收益来源组",
                }
            )
        elif row["r1_hard_class_lv1"] == "固收+":
            object_rows.append(
                {
                    "cluster_scope_version": "OFF_R2_v1",
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "formal_scope_flag": 1,
                    "primary_method": "固收+/规则分组",
                    "cluster_unit_key": classify_fixed_income_plus_group(row),
                    "feature_ready_flag": 1,
                    "passive_subpool": "",
                    "index_proxy_name": "",
                    "method_reason": "按股债结构和名称语义冻结固收+组",
                }
            )
        elif row["r1_hard_class_lv1"] in {"QDII", "FOF", "商品"}:
            group = (
                classify_qdii_group(row)
                if row["r1_hard_class_lv1"] == "QDII"
                else classify_fof_group(row)
                if row["r1_hard_class_lv1"] == "FOF"
                else classify_direct_group(row)
            )
            object_rows.append(
                {
                    "cluster_scope_version": "OFF_R2_v1",
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "formal_scope_flag": 1,
                    "primary_method": f"{row['r1_hard_class_lv1']}/规则分组",
                    "cluster_unit_key": group,
                    "feature_ready_flag": 1,
                    "passive_subpool": "",
                    "index_proxy_name": "",
                    "method_reason": "按区域/资产类别/养老目标/商品类别冻结规则组",
                }
            )
        else:
            object_rows.append(
                {
                    "cluster_scope_version": "OFF_R2_v1",
                    "master_fund_code": row["master_fund_code"],
                    "master_fund_name": row["master_fund_name"],
                    "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                    "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                    "formal_scope_flag": 0,
                    "primary_method": "skip",
                    "cluster_unit_key": "现金管理/货币基金",
                    "feature_ready_flag": 0,
                    "passive_subpool": "",
                    "index_proxy_name": "",
                    "method_reason": "现金管理首轮不进入 R2 正式聚类",
                }
            )
    object_df = pd.DataFrame(object_rows).sort_values(["r1_hard_class_lv1", "master_fund_code"])
    tag_df = object_df.apply(lambda row: pd.Series(build_taxonomy_tags(row)), axis=1)
    object_df = pd.concat([object_df.reset_index(drop=True), tag_df.reset_index(drop=True)], axis=1)
    tag_distribution_df = (
        object_df.groupby(
            [
                "r1_hard_class_lv1",
                "risk_source_tag",
                "strategy_tag",
                "theme_tag",
                "tag_confidence",
                "tag_source",
                "tag_review_tier",
                "tag_review_priority",
            ],
            dropna=False,
            as_index=False,
        )
        .agg(
            object_count=("master_fund_code", "count"),
            sample_master_codes=("master_fund_code", lambda s: ";".join(s.head(5))),
        )
        .sort_values(["r1_hard_class_lv1", "object_count"], ascending=[True, False])
    )
    tag_review_summary_df = (
        object_df.groupby(["r1_hard_class_lv1", "tag_review_tier", "tag_review_priority", "tag_confidence"], dropna=False, as_index=False)
        .agg(
            object_count=("master_fund_code", "count"),
            sample_master_codes=("master_fund_code", lambda s: ";".join(s.head(5))),
            sample_reason=("tag_review_reason", lambda s: next((str(x) for x in s if str(x)), "")),
        )
        .sort_values(["tag_review_priority", "r1_hard_class_lv1", "object_count"], ascending=[True, True, False])
    )
    low_tag_df = object_df[
        (object_df["tag_confidence"] == "low")
        | (object_df["tag_review_priority"].isin(["high", "medium"]))
    ].copy()
    generic_watch_df = object_df[
        (object_df["tag_review_tier"] == "acceptable_generic")
        | (
            (object_df["tag_review_priority"] == "low")
            & (object_df["tag_review_reason"].fillna("").astype(str).str.len() > 0)
        )
    ].copy()

    combined_rep_df = pd.concat([passive_rep_df, active_rep_df, bond_fi_rep_df, extra_rep_df], ignore_index=True, sort=False)

    write_csv(family_method_df, R2_DATA_DIR / "R2_场外基金家族方法矩阵_首版.csv")
    write_csv(object_df, R2_DATA_DIR / "R2_场外基金正式聚类对象清单_首版.csv")
    write_csv(tag_distribution_df, R2_DATA_DIR / "R2_场外基金三级标签分布_首版.csv")
    write_csv(tag_review_summary_df, R2_DATA_DIR / "R2_场外基金标签复核分层摘要_首版.csv")
    write_csv(low_tag_df, R2_DATA_DIR / "R2_场外基金低置信度标签清单_首版.csv")
    write_csv(generic_watch_df, R2_DATA_DIR / "R2_场外基金泛标签观察清单_首版.csv")
    write_csv(passive_group_df, R2_DATA_DIR / "R2_A_场外被动权益同指数归并清单_首版.csv")
    write_csv(
        passive_member_df[
            [
                "cluster_object_id",
                "master_fund_code",
                "master_fund_name",
                "r1_hard_class_lv2",
                "passive_subpool",
                "index_proxy_key",
                "index_proxy_name",
                "benchmark",
                "history_months",
            ]
        ],
        R2_DATA_DIR / "R2_A_场外被动权益子池清单_首版.csv",
    )
    write_csv(passive_validation_df, R2_DATA_DIR / "R2_A_场外被动权益收益率验证_首版.csv")
    write_csv(passive_rep_df, R2_DATA_DIR / "R2_A_场外被动权益代表候选池_首版.csv")
    write_csv(active_feature_df, R2_DATA_DIR / "R2_B_场外主动权益结构特征矩阵_首版.csv")
    write_csv(active_compare["compare_df"], R2_DATA_DIR / "R2_B_场外主动权益方法对比_首版.csv")
    write_csv(active_cluster_df, R2_DATA_DIR / "R2_B_场外主动权益聚类结果_首版.csv")
    write_csv(active_cluster_summary_df, R2_DATA_DIR / "R2_B_场外主动权益聚类摘要_首版.csv")
    write_csv(active_quant_candidate_df, R2_DATA_DIR / "R2_B_量化关键词子群候选清单_首版.csv")
    write_csv(active_quant_anchor_detail_df, R2_DATA_DIR / "R2_B_量化关键词基金指数锚定清单_首版.csv")
    write_csv(active_quant_anchor_summary_df, R2_DATA_DIR / "R2_B_量化关键词基金指数锚定摘要_首版.csv")
    write_csv(active_validation_df, R2_DATA_DIR / "R2_B_场外主动权益收益率验证_首版.csv")
    write_csv(active_rep_df, R2_DATA_DIR / "R2_B_场外主动权益代表候选池_首版.csv")
    write_csv(bond_fi_group_df, R2_DATA_DIR / "R2_C_场外债券固收加规则分组_首版.csv")
    write_csv(bond_fi_validation_df, R2_DATA_DIR / "R2_C_场外债券固收加收益率验证_首版.csv")
    write_csv(bond_fi_rep_df, R2_DATA_DIR / "R2_C_场外债券固收加代表候选池_首版.csv")
    write_csv(extra_df, R2_DATA_DIR / "R2_D_场外QDII_FOF_商品现金规则分组_首版.csv")
    write_csv(extra_validation_df, R2_DATA_DIR / "R2_D_场外QDII_FOF_商品现金收益率验证_首版.csv")
    write_csv(extra_rep_df, R2_DATA_DIR / "R2_D_场外QDII_FOF_商品现金代表候选池_首版.csv")
    write_csv(combined_rep_df, R2_DATA_DIR / "R2_场外基金代表候选池_首版.csv")

    print("family_methods=", len(family_method_df))
    print("formal_objects=", len(object_df))
    print("passive_groups=", len(passive_group_df))
    print("active_ready=", int((active_feature_df['feature_ready_flag'] == 1).sum()))
    print("active_pending=", int((active_feature_df['feature_ready_flag'] == 0).sum()))
    print("active_best_k=", active_compare["best_k"])
    print("bond_fi_groups=", bond_fi_group_df["rule_group"].nunique())
    print("extra_groups=", extra_df["rule_group"].nunique())
    tag_full_mask = object_df[TAG_COLUMNS].fillna("").astype(str).ne("").all(axis=1)
    print("tag_coverage=", int(tag_full_mask.sum()))
    print("low_tag_objects=", len(low_tag_df))
    print("generic_tag_watch_objects=", len(generic_watch_df))
    print("combined_representatives=", len(combined_rep_df))


if __name__ == "__main__":
    args = parse_args()
    if args.return_end != RETURN_END:
        RETURN_END = args.return_end
        RETURN_START_1Y = trailing_window_start(RETURN_END, 1)
        RETURN_START_3Y = trailing_window_start(RETURN_END, 3)
    main()
