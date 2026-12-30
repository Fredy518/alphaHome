"""Build a versioned routing list from the installed Python catalog + CRAN source.
Only the official type codes are compared. Nothing from R is executed.
"""

import csv
import json
import re
import sys
import tarfile
from collections import Counter
from pathlib import Path

ROUTES = {
    "Global Q": ("P1", "q5 规模、投资、盈利、预期增长", "按源文件年分版，核对最新年份"),
    "Goyal-Welch": ("P2", "长期市场预测变量", "rp_div 是未来收益，只作标签"),
    "WRDS": ("许可前置", "个股、财报、映射、公司债", "需 WRDS 账户及相应库权限"),
    "Pseudo Data": ("排除", "模拟数据", "仅单测，禁止作为真实市场数据"),
    "FRED": ("复用", "宏观单序列", "核查已有 FRED 及多源重叠"),
    "Stock Prices": ("复用", "Yahoo 美股行情", "复用 Massive 与现有 Yahoo 口径"),
    "Index Constituents": (
        "P2",
        "20 个指数持仓代理",
        "仅从首次采集日起建快照，不能回溯替代历史成分",
    ),
    "Damodaran": ("P2", "行业资本成本", "限 WACC，核对财年、地区、币种和缺年"),
    "Ludvigson": ("P1", "宏观、金融和实体不确定性", "保留预测期限、发布批次及历史修订"),
    "Economic Policy Uncertainty": ("P1", "美国政策不确定性", "区分新闻版与三分项版"),
    "Baker-Wurgler": ("P1", "投资者情绪", "区分原始与正交化口径，保留缺失"),
    "Pastor-Stambaugh": ("P1", "市场流动性", "区分水平、创新和可交易组合"),
    "Stambaugh-Yuan": ("P2", "错误定价因子", "历史样本，先核对末期"),
    "Open Source Asset Pricing": (
        "P1",
        "信号字典与多空组合",
        "固定发行版，个股文件另核许可与容量",
    ),
    "Global Factor Data": (
        "P1-限用",
        "跨国 GICS 行业与特征因子",
        "CC BY-NC 4.0，仅非商业隔离；不同产品有不同覆盖",
    ),
}
TF = {
    "risk_free": ("复用", "国库券拼接 RF", "与 French RF 分源，不覆盖"),
    "high_frequency_sp500": ("P2", "S&P 500 高频样本", "只覆盖 2007 年短期样本"),
    "factor_library_grid": ("P1", "组合规格目录", "固定 grid_revision"),
    "factor_library": ("P1", "指定组合收益", "双版本按 ID 取，区分零值和不可计算"),
    "factor_library_costs": (
        "P1",
        "组合成本及微盘暴露",
        "按 ID 取，不能直接套为实盘费率",
    ),
    "factor_library_persistence": (
        "P1",
        "排序变量时效",
        "按变量、滞后期、调仓频率分组",
    ),
}
EXTRA = {
    "Global Factor Data": [
        "jkp",
        "jkp_industry",
        "china_gics",
        "world_gics",
        "usa_ff49",
        "jkp_mom",
        "hk_gics",
        "us_gics",
        "jkp_ports",
    ],
    "Open Source Asset Pricing": ["osap_doc", "osap_ls"],
    "Goyal-Welch": ["goyal"],
    "Pastor-Stambaugh": ["ps"],
    "Stambaugh-Yuan": ["sy"],
    "Stock Prices": ["stock"],
    "Index Constituents": ["members"],
}


def route(domain, key, name):
    if domain == "Tidy Finance":
        return TF[key]
    if key in ("FRED-MD", "FRED-QD"):
        return "P0", "宏观多版本面板", "按真实版本取原值，保留转换码和发布证据"
    if domain != "Fama-French":
        return ROUTES[domain]
    if re.fullmatch(
        r"factors_ff_(3|5_2x3|size|momentum_factor|30_industry_portfolios|49_industry_portfolios)_(daily|monthly)",
        key,
    ):
        return "已接入", "美国基线", "现有 kenfrench 原文件多区块直采"
    if "reversal_factor" in key or (
        key.endswith("_monthly")
        and ("Momentum Factor" in name or name.endswith("5 Factors"))
    ):
        return "P0", "美国反转或区域五因子与动量", "全表比对，先识别缺失再缩放"
    if "breakpoints" in key:
        return "P1", "分组断点", "原始量纲，不能统一除以 100"
    if "exdividends" in key:
        return "P2", "不含分红组合", "同口径含息对照，不能混接"
    if "industry_portfolios" in key:
        return "P2", "其他行业粒度", "多区块直采，保留分类版本"
    if "weekly" in key:
        return "P2", "周频对照", "不与日频累计静默互换"
    if "Momentum Factor" in name or "5 Factors" in name or "3 Factors" in name:
        return "P1", "区域日频或三因子", "按模型和区域分开，避免重叠"
    if "reversal" in key or "momentum" in key:
        return "P1", "动量与反转分组", "多区块直采，分清形成期"
    if re.search(r"(_25_|_32_|_100_|_10x10|_5_x_5)", key):
        return "P2", "细分特征组合", "按明确需求取，核对多区块和薄样本"
    return "P1", "风格或特征组合", "保留权重、分组维度与日期口径"


def check_r(path):
    with tarfile.open(path) as src:
        text = (
            src.extractfile("tidyfinance/R/list_supported_datasets.R").read().decode()
        )
    keys = []
    for section in ("q", "macro_predictors", "ff", "wrds", "pseudo", "other"):
        block = text.split("list_supported_datasets_" + section + " <- function() {")[
            1
        ].split("\n}")[0]
        if section == "other":
            keys.extend(
                re.findall(r'"([^"]+)"', block.split('"type" = c(')[1].split("),")[0])
            )
        else:
            vals = re.findall(
                r'"([^"]*)"', block.split("  tribble(")[1].split(") |>")[0]
            )
            keys.extend(vals[:: 3 if section == "ff" else 2])
    return keys


def main(root, out):
    from tidyfinance.supported_datasets import _FF_DATASETS

    files = {x["type"]: x["file_url"] for x in _FF_DATASETS}
    with (root / "trial/catalog.csv").open(encoding="utf-8-sig", newline="") as src:
        items = list(csv.DictReader(src))
    checks = [
        json.loads(line)
        for line in (root / "trial/checks.jsonl").read_text("utf8").splitlines()
    ]
    if len(items) != 338 or Counter(x["type"] for x in items) != Counter(
        check_r(root / "r.tar.gz")
    ):
        raise ValueError("registry changed")
    for x in items:
        domain, key, name = x["domain"], x["type"], x["dataset_name"]
        selected = []
        for probe in checks:
            ds = probe["dataset"]
            if domain != probe["domain"]:
                continue
            if domain == "Goyal-Welch" and key != "macro_predictors_monthly":
                continue
            if domain == "Global Q" and key == "factors_q5_monthly":
                selected.append(probe)
            elif (
                ds in [key, name]
                or probe["name"] in EXTRA.get(domain, [])
                or (key == "fred" and ds is None)
            ):
                selected.append(probe)
        x["priority"], x["purpose"], x["guard"] = route(domain, key, name)
        x["checks"] = " | ".join(s["name"] + "=" + s["state"] for s in selected)
        x["source"] = (
            "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/" + files[key]
            if key in files
            else "https://python.tidy-finance.org/reference/"
        )
    with out.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(items[0]))
        writer.writeheader()
        writer.writerows(items)
    print(Counter(x["priority"] for x in items), sum(bool(x["checks"]) for x in items))


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
