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


DATA_ROOT = resolve_data_root()
R0_MASTER = DATA_ROOT / "r0" / "data" / "R0_场外基金统一样本主表_首版.csv"
R0_SHARE_MAP = DATA_ROOT / "r0" / "data" / "R0_场外基金份额映射表_首版.csv"
R1_DATA_DIR = DATA_ROOT / "r1" / "data"
QUANT_STRONG_KEYWORDS = ["量化", "多因子"]
QUANT_WEAK_KEYWORDS = ["阿尔法", "多策略", "智选"]
QUANT_KEYWORD_EXCLUDES = [r"东方阿尔法"]
QUANT_INDEX_ANCHOR_RULES = [
    {"bucket": "宽基指数锚定", "index": "中证A500", "patterns": [r"中证A500", r"\bA500\b"]},
    {"bucket": "宽基指数锚定", "index": "沪深300", "patterns": [r"沪深300", r"CSI300"]},
    {"bucket": "宽基指数锚定", "index": "中证500", "patterns": [r"中证500", r"CSI500"]},
    {"bucket": "宽基指数锚定", "index": "中证1000", "patterns": [r"中证1000", r"CSI1000"]},
    {"bucket": "宽基指数锚定", "index": "上证50", "patterns": [r"上证50"]},
    {"bucket": "宽基指数锚定", "index": "创业板", "patterns": [r"创业板指数", r"创业板指"]},
    {"bucket": "宽基指数锚定", "index": "科创50", "patterns": [r"科创50"]},
    {"bucket": "扩展指数锚定", "index": "中证800", "patterns": [r"中证800"]},
    {"bucket": "扩展指数锚定", "index": "中证700", "patterns": [r"中证700"]},
    {"bucket": "扩展指数锚定", "index": "中证全指", "patterns": [r"中证全指"]},
    {"bucket": "扩展指数锚定", "index": "红利/高股息", "patterns": [r"中证红利", r"红利指数", r"高股息", r"国企红利"]},
    {"bucket": "扩展指数锚定", "index": "ESG", "patterns": [r"ESG"]},
    {"bucket": "扩展指数锚定", "index": "专精特新", "patterns": [r"专精特新"]},
    {"bucket": "扩展指数锚定", "index": "港股通综合", "patterns": [r"港股通综合"]},
    {"bucket": "扩展指数锚定", "index": "MSCI中国A股国际", "patterns": [r"MSCI中国A股国际", r"A股国际"]},
]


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


def normalize_keyword_text(text: str) -> str:
    value = str(text or "")
    value = value.replace("（", "(").replace("）", ")")
    return re.sub(r"\s+", "", value)


def matched_keywords(text: str, keywords: list[str]) -> list[str]:
    value = normalize_keyword_text(text)
    return [keyword for keyword in keywords if keyword in value]


def first_pattern_hit(text: str, patterns: list[str]) -> str:
    value = normalize_keyword_text(text)
    for pattern in patterns:
        match = re.search(pattern, value, re.I)
        if match:
            return match.group(0)
    return ""


def contains_any(text: str, patterns: list[str]) -> bool:
    value = text or ""
    return any(re.search(pattern, value) for pattern in patterns)


def strip_non_structural_parens(text: str) -> str:
    value = text or ""
    prev = None
    while prev != value:
        prev = value
        value = re.sub(r"\([^+*()]*\)", "", value)
    return value


def add_values(lhs, rhs):
    if isinstance(lhs, float):
        lhs = {"scalar": lhs}
    if isinstance(rhs, float):
        rhs = {"scalar": rhs}
    out = dict(lhs)
    for key, value in rhs.items():
        out[key] = out.get(key, 0.0) + value
    return out


def classify_benchmark_component(token: str) -> dict[str, float]:
    text = token.strip()
    if not text:
        return {"other": 1.0}
    if re.search(r"活期存款|定期存款|通知存款|存款利率", text):
        return {"cash": 1.0}
    if re.search(r"黄金现货|上海金|Au99\.99|AU99\.99|原油价格|WTI|BRENT|豆粕期货|商品期货|有色金属期货", text, re.I):
        return {"commodity": 1.0}
    if re.search(r"债|国债|政金|信用债|可转债|债券型基金指数|债券指数|中债|存单", text):
        return {"bond": 1.0}
    if re.search(
        r"纳斯达克|标普|道琼斯|MSCI全球|MSCI World|MSCI AC|日经|DAX|法国CAC|德国|欧洲|美国|海外|全球|新兴市场|印度|越南|REIT|恒生",
        text,
        re.I,
    ):
        return {"overseas_equity": 1.0}
    if re.search(r"沪深|中证|上证|深证|创业板|科创|A股|港股通|互联互通|北证|国证", text):
        return {"domestic_equity": 1.0}
    return {"other": 1.0}


class BenchmarkParser:
    def __init__(self, text: str):
        self.text = text
        self.pos = 0

    def skip(self) -> None:
        while self.pos < len(self.text) and self.text[self.pos].isspace():
            self.pos += 1

    def parse_expr(self):
        value = self.parse_term()
        while True:
            self.skip()
            if self.pos < len(self.text) and self.text[self.pos] == "+":
                self.pos += 1
                rhs = self.parse_term()
                value = add_values(value, rhs)
            else:
                break
        return value

    def parse_term(self):
        value = self.parse_factor()
        while True:
            self.skip()
            if self.pos < len(self.text) and self.text[self.pos] == "*":
                self.pos += 1
                rhs = self.parse_factor()
                if isinstance(value, dict) and isinstance(rhs, float):
                    value = {key: item * rhs for key, item in value.items()}
                elif isinstance(value, float) and isinstance(rhs, dict):
                    value = {key: item * value for key, item in rhs.items()}
                elif isinstance(value, float) and isinstance(rhs, float):
                    value = value * rhs
            else:
                break
        return value

    def parse_factor(self):
        self.skip()
        if self.pos >= len(self.text):
            return {"other": 1.0}
        if self.text[self.pos] == "(":
            self.pos += 1
            value = self.parse_expr()
            self.skip()
            if self.pos < len(self.text) and self.text[self.pos] == ")":
                self.pos += 1
            return value
        match = re.match(r"(\d+(?:\.\d+)?)%", self.text[self.pos :])
        if match:
            self.pos += len(match.group(0))
            return float(match.group(1)) / 100.0
        end = self.pos
        while end < len(self.text) and self.text[end] not in "+*()":
            end += 1
        token = self.text[self.pos : end]
        self.pos = end
        return classify_benchmark_component(token)


def parse_benchmark_weights(benchmark: str) -> dict[str, float]:
    cleaned = strip_non_structural_parens(benchmark or "")
    value = BenchmarkParser(cleaned).parse_expr()
    if isinstance(value, float):
        return {"scalar": float(value)}
    return value


def build_master_features(master_df: pd.DataFrame, share_map_df: pd.DataFrame) -> pd.DataFrame:
    codes = master_df["master_fund_code"].dropna().tolist()
    basic = query_dataframe(
        """
        select
            ts_code,
            name as raw_name,
            management,
            fund_type as fund_type_raw,
            invest_type as invest_type_raw,
            benchmark as benchmark_raw,
            found_date::date as found_date,
            type as operate_type_raw
        from tushare.fund_basic
        where ts_code = any(%(codes)s)
        """,
        {"codes": codes},
    )
    basic = basic.rename(columns={"ts_code": "master_fund_code"})
    df = master_df.merge(basic, on="master_fund_code", how="left", suffixes=("", "_basic"))

    share_agg = (
        share_map_df.assign(
            foreign_currency_flag=share_map_df["currency_type"].isin(["美元现汇", "美元现钞", "美元", "港币"]).astype(int),
            y_share_flag=(share_map_df["share_class_type"] == "Y").astype(int),
        )
        .groupby("master_fund_id", as_index=False)[["foreign_currency_flag", "y_share_flag"]]
        .max()
    )
    df = df.merge(share_agg, on="master_fund_id", how="left")
    df[["foreign_currency_flag", "y_share_flag"]] = df[["foreign_currency_flag", "y_share_flag"]].fillna(0).astype(int)

    weights = df["benchmark_raw"].fillna("").map(parse_benchmark_weights)
    weight_frame = weights.apply(pd.Series).fillna(0.0)
    weight_frame = weight_frame.rename(
        columns={
            "domestic_equity": "bench_domestic_equity_weight",
            "overseas_equity": "bench_overseas_equity_weight",
            "bond": "bench_bond_weight",
            "commodity": "bench_commodity_weight",
            "cash": "bench_cash_weight",
            "other": "bench_other_weight",
        }
    )
    for column in [
        "bench_domestic_equity_weight",
        "bench_overseas_equity_weight",
        "bench_bond_weight",
        "bench_commodity_weight",
        "bench_cash_weight",
        "bench_other_weight",
    ]:
        if column not in weight_frame.columns:
            weight_frame[column] = 0.0
    df = pd.concat([df, weight_frame], axis=1)

    df["bench_total_equity_weight"] = df["bench_domestic_equity_weight"] + df["bench_overseas_equity_weight"]
    df["bench_bond_cash_weight"] = df["bench_bond_weight"] + df["bench_cash_weight"]
    df["benchmark_fund_index_flag"] = df["benchmark_raw"].fillna("").str.contains("基金指数", regex=False).astype(int)
    df["benchmark_hidden_fof_flag"] = df["benchmark_raw"].fillna("").str.contains(
        r"开放式基金指数|财富动态配置基金指数|财富股票混合基金指数",
        regex=True,
    ).astype(int)
    return df


def domestic_qdii_exempt(text: str) -> bool:
    return contains_any(
        text,
        [
            r"恒生前海",
            r"中国A股",
            r"A50互联互通",
            r"互联互通",
            r"A股国际",
            r"港股通",
            r"沪港深",
            r"沪港通",
            r"深港通",
            r"沪深港黄金产业",
            r"上海金",
            r"中国A股国际",
        ],
    )


def strong_qdii_flag(row: pd.Series) -> bool:
    name = str(row["master_fund_name"])
    benchmark = str(row.get("benchmark_raw", ""))
    fund_type = str(row.get("fund_type_raw", ""))
    if domestic_qdii_exempt(name) or domestic_qdii_exempt(benchmark):
        return False
    if int(row.get("foreign_currency_flag", 0)) == 1:
        return True
    if fund_type in {"QDII"}:
        return True
    if contains_any(
        name,
        [
            r"全球",
            r"海外",
            r"美国",
            r"纳斯达克",
            r"标普",
            r"道琼斯",
            r"日经",
            r"DAX",
            r"德国",
            r"法国",
            r"欧洲",
            r"新兴市场",
            r"印度",
            r"越南",
            r"亚洲美元债",
            r"美元债",
            r"恒生",
            r"REIT",
            r"富时100",
            r"MSCI香港",
        ],
    ):
        return True
    if float(row.get("bench_overseas_equity_weight", 0.0)) >= 0.5:
        return True
    return False


def strong_commodity_flag(row: pd.Series) -> bool:
    fund_type = str(row.get("fund_type_raw", ""))
    name = str(row["master_fund_name"])
    if fund_type in {"商品型", "另类投资型"}:
        return True
    if float(row.get("bench_commodity_weight", 0.0)) >= 0.6:
        return True
    if contains_any(name, [r"黄金ETF联接", r"上海金ETF联接", r"原油", r"豆粕期货ETF联接", r"有色金属期货ETF联接", r"黄金ETF", r"上海金ETF"]):
        return True
    return False


def passive_subtype(row: pd.Series) -> str:
    if "ETF联接" in str(row["master_fund_name"]):
        return "ETF联接"
    if str(row.get("invest_type_raw", "")) == "增强指数型":
        return "指数增强"
    return "场外指数基金"


def commodity_subtype(row: pd.Series) -> str:
    text = f"{row['master_fund_name']} {row.get('benchmark_raw', '')}"
    if contains_any(text, [r"黄金", r"上海金", r"Au99\.99", r"AU99\.99"]):
        return "黄金"
    if contains_any(text, [r"原油", r"WTI", r"BRENT"]):
        return "原油"
    if contains_any(text, [r"豆粕"]):
        return "农产品"
    if contains_any(text, [r"有色金属期货"]):
        return "工业金属"
    return "商品工具"


def qdii_subtype(row: pd.Series) -> str:
    text = f"{row['master_fund_name']} {row.get('benchmark_raw', '')}"
    if row.get("fund_type_raw", "") == "债券型" or contains_any(text, [r"美元债", r"票息", r"高收益债", r"亚洲收益", r"全球债券"]):
        return "海外债/美元债"
    if str(row.get("invest_type_raw", "")) in {"被动指数型", "增强指数型"} or "ETF联接" in str(row["master_fund_name"]):
        return "海外指数工具"
    if float(row.get("bench_overseas_equity_weight", 0.0)) >= 0.6:
        return "海外权益"
    if float(row.get("bench_overseas_equity_weight", 0.0)) >= 0.25 and float(row.get("bench_bond_cash_weight", 0.0)) >= 0.25:
        return "海外混合配置"
    return "跨境工具"


def classify_master(row: pd.Series) -> dict[str, object]:
    name = str(row["master_fund_name"])
    fund_type = str(row.get("fund_type_raw", ""))
    invest_type = str(row.get("invest_type_raw", ""))
    eq = float(row.get("bench_total_equity_weight", 0.0))
    bc = float(row.get("bench_bond_cash_weight", 0.0))
    commodity = float(row.get("bench_commodity_weight", 0.0))

    if row["research_scope"] == "out_scope":
        return {
            "r1_hard_class_lv1": "特殊/观察",
            "r1_hard_class_lv2": "场内ETF映射份额",
            "r1_classification_status": "observation",
            "r1_classification_reason": "超出场外基金池研究边界",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "",
        }

    if contains_any(name, [r"FOF", r"养老目标", r"目标日期", r"目标风险"]):
        subtype = "养老FOF" if contains_any(name, [r"养老", r"目标"]) else "普通FOF"
        return {
            "r1_hard_class_lv1": "FOF",
            "r1_hard_class_lv2": subtype,
            "r1_classification_status": "verified",
            "r1_classification_reason": "名称明确暴露FOF/养老目标属性",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "retirement" if subtype == "养老FOF" else "",
        }

    if int(row.get("benchmark_hidden_fof_flag", 0)) == 1:
        return {
            "r1_hard_class_lv1": "FOF",
            "r1_hard_class_lv2": "待核验FOF",
            "r1_classification_status": "indicative",
            "r1_classification_reason": "benchmark 使用开放式/财富配置基金指数，疑似隐藏FOF",
            "hidden_fof_candidate_flag": 1,
            "r1_soft_flags": "review_needed",
        }

    if strong_commodity_flag(row):
        return {
            "r1_hard_class_lv1": "商品",
            "r1_hard_class_lv2": commodity_subtype(row),
            "r1_classification_status": "verified",
            "r1_classification_reason": "基金类型或 benchmark 明确暴露商品属性",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "",
        }

    if fund_type == "货币市场型":
        return {
            "r1_hard_class_lv1": "现金管理",
            "r1_hard_class_lv2": "货币基金",
            "r1_classification_status": "verified",
            "r1_classification_reason": "fund_type 明确为货币市场型",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "",
        }

    qdii_flag = strong_qdii_flag(row)
    if qdii_flag:
        return {
            "r1_hard_class_lv1": "QDII",
            "r1_hard_class_lv2": qdii_subtype(row),
            "r1_classification_status": "verified",
            "r1_classification_reason": "外币份额、海外指数/市场名称或 benchmark 暴露明确跨境属性",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "foreign_currency" if int(row.get("foreign_currency_flag", 0)) == 1 else "",
        }

    if invest_type in {"被动指数型", "增强指数型"}:
        return {
            "r1_hard_class_lv1": "被动权益",
            "r1_hard_class_lv2": passive_subtype(row),
            "r1_classification_status": "verified",
            "r1_classification_reason": "invest_type 明确为被动指数型或增强指数型",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "index_enhanced" if invest_type == "增强指数型" else "",
        }

    if fund_type == "债券型":
        if eq >= 0.08 or commodity >= 0.05:
            return {
                "r1_hard_class_lv1": "固收+",
                "r1_hard_class_lv2": "二级债/增强收益",
                "r1_classification_status": "verified",
                "r1_classification_reason": "债券型基金但 benchmark 已暴露明显权益或商品增强",
                "hidden_fof_candidate_flag": 0,
                "r1_soft_flags": "",
            }
        subtype = "债券指数" if invest_type in {"被动指数型", "增强指数型"} else "纯债"
        return {
            "r1_hard_class_lv1": "债券类",
            "r1_hard_class_lv2": subtype,
            "r1_classification_status": "verified",
            "r1_classification_reason": "fund_type 明确为债券型，且未观察到明显权益增强",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "",
        }

    if fund_type == "股票型":
        return {
            "r1_hard_class_lv1": "主动权益",
            "r1_hard_class_lv2": "普通股票",
            "r1_classification_status": "verified",
            "r1_classification_reason": "fund_type 明确为股票型且不属于被动指数或跨境工具",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "hongkong_connect" if contains_any(name, [r"港股通"]) else "",
        }

    if fund_type == "混合型":
        if eq >= 0.65 and bc <= 0.35:
            return {
                "r1_hard_class_lv1": "主动权益",
                "r1_hard_class_lv2": "偏股混合",
                "r1_classification_status": "verified",
                "r1_classification_reason": "benchmark 解析显示权益权重占优",
                "hidden_fof_candidate_flag": 0,
                "r1_soft_flags": "",
            }
        if bc >= 0.65 and eq <= 0.35 and commodity <= 0.15:
            return {
                "r1_hard_class_lv1": "固收+",
                "r1_hard_class_lv2": "低权益增强",
                "r1_classification_status": "verified",
                "r1_classification_reason": "benchmark 解析显示债券与现金权重占优",
                "hidden_fof_candidate_flag": 0,
                "r1_soft_flags": "",
            }
        if eq >= 0.45 and bc >= 0.35:
            if eq >= bc:
                return {
                    "r1_hard_class_lv1": "主动权益",
                    "r1_hard_class_lv2": "平衡配置",
                    "r1_classification_status": "verified",
                    "r1_classification_reason": "benchmark 解析显示股债较平衡但权益略占优",
                    "hidden_fof_candidate_flag": 0,
                    "r1_soft_flags": "",
                }
            return {
                "r1_hard_class_lv1": "固收+",
                "r1_hard_class_lv2": "平衡配置",
                "r1_classification_status": "verified",
                "r1_classification_reason": "benchmark 解析显示股债较平衡但债券略占优",
                "hidden_fof_candidate_flag": 0,
                "r1_soft_flags": "",
            }
        return {
            "r1_hard_class_lv1": "特殊/观察",
            "r1_hard_class_lv2": "混合边界待核验",
            "r1_classification_status": "indicative",
            "r1_classification_reason": "混合基金 benchmark 结构仍不够清晰，继续观察",
            "hidden_fof_candidate_flag": 0,
            "r1_soft_flags": "review_needed",
        }

    return {
        "r1_hard_class_lv1": "特殊/观察",
        "r1_hard_class_lv2": "待核验",
        "r1_classification_status": "observation",
        "r1_classification_reason": "基础字段不足以支持稳定分类",
        "hidden_fof_candidate_flag": 0,
        "r1_soft_flags": "review_needed",
    }


def admission_tier(row: pd.Series) -> tuple[str, str]:
    if row["r1_hard_class_lv2"] == "场内ETF映射份额":
        return "exclude", "超出场外基金池研究范围"
    if row["r1_classification_status"] == "verified" and int(row["data_complete_flag"]) == 1 and int(row["history_months"]) >= 12:
        return "core", "分类已verified，且历史与数据完备度满足正式研究要求"
    if row["r1_classification_status"] == "verified" and (int(row["data_complete_flag"]) == 0 or int(row["history_months"]) < 12):
        return "observe", "分类已verified，但历史长度或数据完备度不足"
    return "observe", "分类仍为indicative/observation，继续观察"


def build_quant_keyword_fields(row: pd.Series) -> pd.Series:
    if str(row.get("r1_hard_class_lv1", "")) != "主动权益":
        return pd.Series(
            {
                "r1_quant_keyword_flag": 0,
                "r1_quant_keyword_tier": "none",
                "r1_quant_keyword_reason": "",
            }
        )
    name = normalize_keyword_text(row.get("master_fund_name", ""))
    if contains_any(name, QUANT_KEYWORD_EXCLUDES):
        return pd.Series(
            {
                "r1_quant_keyword_flag": 0,
                "r1_quant_keyword_tier": "none",
                "r1_quant_keyword_reason": "",
            }
        )
    strong_hits = matched_keywords(name, QUANT_STRONG_KEYWORDS)
    weak_hits = [] if strong_hits else matched_keywords(name, QUANT_WEAK_KEYWORDS)
    hits = strong_hits or weak_hits
    tier = "strong" if strong_hits else ("weak" if weak_hits else "none")
    return pd.Series(
        {
            "r1_quant_keyword_flag": int(bool(hits)),
            "r1_quant_keyword_tier": tier,
            "r1_quant_keyword_reason": f"基金简称命中：{','.join(hits)}" if hits else "",
        }
    )


def build_quant_anchor_fields(row: pd.Series) -> pd.Series:
    if str(row.get("r1_hard_class_lv1", "")) != "主动权益" or int(row.get("r1_quant_keyword_flag", 0)) != 1:
        return pd.Series(
            {
                "r1_quant_anchor_flag": 0,
                "r1_quant_anchor_bucket": "none",
                "r1_quant_anchor_index": "",
                "r1_quant_anchor_reason": "",
            }
        )
    benchmark = normalize_keyword_text(row.get("benchmark_raw", ""))
    name = normalize_keyword_text(row.get("master_fund_name", ""))
    for source_name, text in [("benchmark", benchmark), ("name", name)]:
        if not text:
            continue
        for rule in QUANT_INDEX_ANCHOR_RULES:
            hit = first_pattern_hit(text, rule["patterns"])
            if hit:
                return pd.Series(
                    {
                        "r1_quant_anchor_flag": 1,
                        "r1_quant_anchor_bucket": rule["bucket"],
                        "r1_quant_anchor_index": rule["index"],
                        "r1_quant_anchor_reason": f"{source_name}命中：{hit} -> {rule['index']}",
                    }
                )
    generic_index_flag = (
        ("指数" in benchmark or "CSI" in benchmark.upper() or "MSCI" in benchmark.upper())
        and float(row.get("bench_domestic_equity_weight", 0.0)) >= 0.5
    )
    if generic_index_flag:
        return pd.Series(
            {
                "r1_quant_anchor_flag": 1,
                "r1_quant_anchor_bucket": "扩展指数锚定",
                "r1_quant_anchor_index": "其他指数",
                "r1_quant_anchor_reason": "benchmark 含国内权益指数锚，但未命中标准白名单",
            }
        )
    return pd.Series(
        {
            "r1_quant_anchor_flag": 0,
            "r1_quant_anchor_bucket": "none",
            "r1_quant_anchor_index": "",
            "r1_quant_anchor_reason": "",
        }
    )


def build_classification_frame(master_df: pd.DataFrame, share_map_df: pd.DataFrame) -> pd.DataFrame:
    feature_df = build_master_features(master_df, share_map_df)
    classified = feature_df.apply(classify_master, axis=1, result_type="expand")
    out = pd.concat([feature_df, classified], axis=1)
    out = pd.concat([out, out.apply(build_quant_keyword_fields, axis=1)], axis=1)
    out = pd.concat([out, out.apply(build_quant_anchor_fields, axis=1)], axis=1)
    out[["r1_sample_tier", "r1_admission_reason"]] = out.apply(
        lambda row: pd.Series(admission_tier(row)),
        axis=1,
    )
    out["r1_eligibility_flag"] = (out["r1_sample_tier"] == "core").astype(int)
    out["r1_qdii_strong_flag"] = out.apply(lambda row: int(strong_qdii_flag(row)), axis=1)
    out["r1_commodity_flag"] = out.apply(lambda row: int(strong_commodity_flag(row)), axis=1)
    out["r1_family_changed_flag"] = (
        out["fund_family"].fillna("") != out["r1_hard_class_lv1"].map(
            {
                "现金管理": "cash_mgmt",
                "债券类": "bond",
                "固收+": "fixed_income_plus",
                "被动权益": "passive_equity",
                "主动权益": "active_equity",
                "商品": "commodity",
                "QDII": "qdii",
                "FOF": "fof",
                "特殊/观察": "special",
            }
        ).fillna("")
    ).astype(int)
    return out


def build_level1_dict() -> pd.DataFrame:
    rows = [
        ("现金管理", "低波动现金管理工具", "货币基金", "正式硬分类"),
        ("债券类", "以债券票息和久期收益为主", "纯债、债券指数", "正式硬分类"),
        ("固收+", "以债券为底并叠加权益或商品增强", "低权益增强、平衡配置、二级债/增强收益", "正式硬分类"),
        ("被动权益", "境内被动指数权益工具", "场外指数基金、ETF联接、指数增强", "正式硬分类"),
        ("主动权益", "主动股票与偏股混合产品", "普通股票、偏股混合、平衡配置", "正式硬分类"),
        ("商品", "以黄金、原油、期货等商品暴露为主", "黄金、原油、农产品、工业金属", "正式硬分类"),
        ("QDII", "以海外市场或跨境资产暴露为主", "海外指数工具、海外权益、海外债/美元债、海外混合配置", "正式硬分类"),
        ("FOF", "以基金组合为主要投资载体", "普通FOF、养老FOF、待核验FOF", "正式硬分类"),
        ("特殊/观察", "样本不足、超边界或仍需专项复核的对象", "场内ETF映射份额、混合边界待核验、待核验", "观察/排除类"),
    ]
    return pd.DataFrame(rows, columns=["hard_class_lv1", "definition", "typical_lv2", "usage"])


def build_level2_dict(class_df: pd.DataFrame) -> pd.DataFrame:
    records = []
    definitions = {
        "货币基金": "现金管理主样本",
        "纯债": "不含明显权益增强的债券基金",
        "债券指数": "以债券指数跟踪为主的基金",
        "二级债/增强收益": "债券型基金中带明显权益或商品增强",
        "低权益增强": "债券与现金权重明显占优的混合基金",
        "平衡配置": "股债权重大致平衡的混合基金",
        "场外指数基金": "非ETF联接的场外指数工具",
        "ETF联接": "跟踪场内ETF的联接基金",
        "指数增强": "以指数为锚并做增强的场外基金",
        "普通股票": "主动股票基金",
        "偏股混合": "权益权重占优的混合基金",
        "黄金": "以黄金现货或上海金为核心暴露",
        "原油": "以原油价格为核心暴露",
        "农产品": "以豆粕等农产品期货为核心暴露",
        "工业金属": "以有色金属期货为核心暴露",
        "商品工具": "其他商品暴露工具",
        "海外指数工具": "跨境被动指数与ETF联接工具",
        "海外权益": "海外主动权益工具",
        "海外债/美元债": "海外债券与美元债工具",
        "海外混合配置": "股债或多资产混合的跨境产品",
        "跨境工具": "仍需继续细分的跨境工具",
        "普通FOF": "普通基金中基金",
        "养老FOF": "养老目标日期/目标风险等FOF",
        "待核验FOF": "疑似隐藏FOF，需继续复核",
        "场内ETF映射份额": "场内ETF在 fund_basic 中的 .OF 映射",
        "混合边界待核验": "混合基金边界仍待复核",
        "待核验": "基础字段不足的异常样本",
    }
    for (lv1, lv2), sub in class_df.groupby(["r1_hard_class_lv1", "r1_hard_class_lv2"]):
        records.append(
            {
                "hard_class_lv1": lv1,
                "hard_class_lv2": lv2,
                "definition": definitions.get(lv2, ""),
                "master_fund_count": sub["master_fund_id"].nunique(),
            }
        )
    return pd.DataFrame(records).sort_values(["hard_class_lv1", "hard_class_lv2"]).copy()


def build_hard_soft_dict() -> pd.DataFrame:
    rows = [
        ("hard_class_lv1", "一级硬分类", "直接决定家族归属与准入", "现金管理/债券类/固收+/被动权益/主动权益/商品/QDII/FOF/特殊观察"),
        ("hard_class_lv2", "二级硬分类", "决定家族内比较口径", "纯债/ETF联接/偏股混合/海外债/养老FOF 等"),
        ("r1_quant_keyword_flag", "量化关键词标记", "主动权益基金简称命中量化相关关键词", "R2-B 子群切片种子"),
        ("r1_quant_keyword_tier", "量化关键词分层", "strong/weak/none；strong 默认仅含量化与多因子", "决定是否进入正式量化子群候选"),
        ("r1_quant_keyword_reason", "量化关键词依据", "记录简称命中的量化相关关键词", "人工复核与审计"),
        ("r1_quant_anchor_flag", "量化指数锚定标记", "量化关键词基金是否能识别出 300/500/1000 等指数锚", "量化子群内继续细分"),
        ("r1_quant_anchor_bucket", "量化指数锚定层级", "宽基指数锚定/扩展指数锚定/none", "量化子群标签"),
        ("r1_quant_anchor_index", "量化指数锚定对象", "标准化后的指数锚名称，如沪深300/中证500/中证1000", "量化子群标签"),
        ("r1_quant_anchor_reason", "量化指数锚定依据", "记录命中来源与归并后的指数锚", "人工复核与审计"),
        ("retirement", "养老标签", "FOF 养老目标产品的附加软标签", "展示与检索"),
        ("foreign_currency", "外币份额标签", "存在美元/港币份额的跨境产品", "份额层展示"),
        ("index_enhanced", "指数增强标签", "增强指数工具", "被动权益辅助标签"),
        ("hongkong_connect", "港股通标签", "港股通暴露的境内工具", "辅助检索"),
        ("review_needed", "待复核标签", "仍需专项研究或人工复核", "观察池和异常样本"),
    ]
    return pd.DataFrame(rows, columns=["field_or_flag", "cn_name", "meaning", "usage"])


def build_status_rules() -> pd.DataFrame:
    rows = [
        ("verified", "分类证据充分且口径稳定", "可进入正式主样本，若历史和数据完整"),
        ("indicative", "方向基本清楚，但仍有结构边界或专项待复核", "进入观察样本"),
        ("observation", "样本不足、字段不足或超研究边界", "观察或排除"),
    ]
    return pd.DataFrame(rows, columns=["classification_status", "definition", "default_permission"])


def build_admission_rules() -> pd.DataFrame:
    rows = [
        ("core", "classification_status=verified 且 history_months>=12 且 data_complete_flag=1", "正式进入 R2-R5"),
        ("observe", "classification_status!=verified 或 history/data 不足", "进入观察池与专项研究"),
        ("exclude", "超出场外研究范围或明确排除对象", "不进入首轮正式研究"),
    ]
    return pd.DataFrame(rows, columns=["sample_tier", "rule", "usage"])


def build_anomaly_list(class_df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for _, row in class_df.iterrows():
        reasons = []
        if int(row.get("hidden_fof_candidate_flag", 0)) == 1:
            reasons.append("隐藏FOF候选")
        if row["fund_family"] == "qdii" and row["r1_hard_class_lv1"] not in {"QDII", "商品"}:
            reasons.append("R0 跨境候选被回收为境内分类")
        if row["fund_family"] == "active_mixed_candidate" and row["r1_hard_class_lv1"] == "特殊/观察":
            reasons.append("混合基金仍未完成一级拆分")
        if row["r1_sample_tier"] == "observe" and row["r1_classification_status"] == "verified":
            reasons.append("分类已明确但样本长度/数据完备度不足")
        if not reasons:
            continue
        rows.append(
            {
                "master_fund_id": row["master_fund_id"],
                "master_fund_code": row["master_fund_code"],
                "master_fund_name": row["master_fund_name"],
                "r1_hard_class_lv1": row["r1_hard_class_lv1"],
                "r1_hard_class_lv2": row["r1_hard_class_lv2"],
                "r1_sample_tier": row["r1_sample_tier"],
                "anomaly_reason": "；".join(reasons),
                "r1_classification_reason": row["r1_classification_reason"],
            }
        )
    return pd.DataFrame(rows).sort_values(["r1_sample_tier", "r1_hard_class_lv1", "master_fund_name"]).copy()


def main() -> None:
    master_df = read_csv(R0_MASTER)
    share_map_df = read_csv(R0_SHARE_MAP)
    class_df = build_classification_frame(master_df, share_map_df)

    class_output = class_df[
        [
            "master_fund_id",
            "master_fund_code",
            "master_fund_name",
            "manager_name",
            "fund_type_raw",
            "invest_type_raw",
            "benchmark_raw",
            "history_months",
            "data_complete_flag",
            "fund_family",
            "sample_tier",
            "classification_status",
            "r1_hard_class_lv1",
            "r1_hard_class_lv2",
            "r1_classification_status",
            "r1_classification_reason",
            "r1_soft_flags",
            "r1_quant_keyword_flag",
            "r1_quant_keyword_tier",
            "r1_quant_keyword_reason",
            "r1_quant_anchor_flag",
            "r1_quant_anchor_bucket",
            "r1_quant_anchor_index",
            "r1_quant_anchor_reason",
            "foreign_currency_flag",
            "y_share_flag",
            "bench_domestic_equity_weight",
            "bench_overseas_equity_weight",
            "bench_bond_weight",
            "bench_commodity_weight",
            "bench_cash_weight",
            "benchmark_fund_index_flag",
            "benchmark_hidden_fof_flag",
            "hidden_fof_candidate_flag",
            "r1_qdii_strong_flag",
            "r1_commodity_flag",
            "r1_sample_tier",
            "r1_eligibility_flag",
            "r1_admission_reason",
        ]
    ].copy()
    class_output = class_output.rename(
        columns={
            "fund_type_raw": "fund_type",
            "invest_type_raw": "invest_type",
            "benchmark_raw": "benchmark",
        }
    )

    core_df = class_output[class_output["r1_sample_tier"] == "core"].copy()
    observe_df = class_output[class_output["r1_sample_tier"] == "observe"].copy()
    exclude_df = class_output[class_output["r1_sample_tier"] == "exclude"].copy()
    summary_df = (
        class_output.groupby(["r1_hard_class_lv1", "r1_hard_class_lv2", "r1_sample_tier"], as_index=False)
        .size()
        .rename(columns={"size": "master_fund_count"})
        .sort_values(["r1_hard_class_lv1", "r1_hard_class_lv2", "r1_sample_tier"])
        .copy()
    )
    mixed_split_df = class_output[class_output["fund_family"] == "active_mixed_candidate"].copy()

    write_csv(class_output, R1_DATA_DIR / "R1_场外基金分类结果_首版.csv")
    write_csv(core_df, R1_DATA_DIR / "R1_场外基金主样本清单_首版.csv")
    write_csv(observe_df, R1_DATA_DIR / "R1_场外基金观察样本清单_首版.csv")
    write_csv(exclude_df, R1_DATA_DIR / "R1_场外基金排除样本清单_首版.csv")
    write_csv(summary_df, R1_DATA_DIR / "R1_分类分布摘要_首版.csv")
    write_csv(mixed_split_df, R1_DATA_DIR / "R1_混合基金拆分结果_首版.csv")
    write_csv(build_level1_dict(), R1_DATA_DIR / "R1_一级分类字典_首版.csv")
    write_csv(build_level2_dict(class_output), R1_DATA_DIR / "R1_二级子类字典_首版.csv")
    write_csv(build_hard_soft_dict(), R1_DATA_DIR / "R1_hard_class_soft_flag字典_首版.csv")
    write_csv(build_status_rules(), R1_DATA_DIR / "R1_classification_status规则_首版.csv")
    write_csv(build_admission_rules(), R1_DATA_DIR / "R1_准入排除规则_首版.csv")
    write_csv(build_anomaly_list(class_output), R1_DATA_DIR / "R1_异常样本清单_首版.csv")

    print("r1_master_total=", len(class_output))
    print("r1_level1_counts=", class_output["r1_hard_class_lv1"].value_counts().to_dict())
    print("r1_sample_tier_counts=", class_output["r1_sample_tier"].value_counts().to_dict())
    print(
        "r1_status_counts=",
        class_output["r1_classification_status"].value_counts().to_dict(),
    )


if __name__ == "__main__":
    main()
