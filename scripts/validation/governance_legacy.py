"""Register legacy dependencies without opening private business records or calling vendors."""

from __future__ import annotations
import argparse
from pathlib import Path
from collections import Counter
from alphahome.governance.local import read, save, now
from alphahome.governance.coverage import profile
from scripts.validation.operating_inventory import write

# Reviewed source footprints. Unknown producers remain disabled even if views still reference them.
LEGACY = {
    "akshare.stock_analyst_rank_em": ("历史来源待核", "as_of_date"),
    "tinysoft.fund_category_index_ret": ("基金分类指数历史", "end_date"),
    "tinysoft.fund_manager_perf_ext": ("经理业绩区间历史", "end_date"),
    "tinysoft.fund_manager_risk_ext": ("经理风险区间历史", "end_date"),
    "tinysoft.fund_style_ext": ("基金风格历史", "report_date"),
    "tinysoft.stock_minute_quality_checks": ("分钟质量回执", "window_end"),
    "tushare.cbond_price_chg": ("转债转股价历史参照", "publish_date"),
    "tushare.macro_yieldcurve": ("曲线历史，来源待核", "trade_date"),
    "tushare.hk_daily": ("港股日线，授权待核", "trade_date"),
    "excel.macro_dr007_history": ("旧表与当前系列分别核对", "trade_date"),
    "excel.macro_style_rotation_legacy": ("历史宏观版本", "period_end_date"),
}


def classify(name):
    if name in LEGACY:
        return LEGACY[name][0]
    if name == "public.task_status":
        return "旧任务状态，不作为验收结论"
    if name.startswith("public."):
        return "非本轮业务，限结构登记"
    if name.startswith("wind."):
        return "Wind 终端配套表，按授权核查"
    if name == "tushare.financial_source_observation":
        return "财务收件与改前版本证据"
    if name == "issuer.valuation_attempt":
        return "月度估值请求记录"
    if "_pitrepair_" in name:
        return "历史时点修复快照"
    return "待归属，不自动执行"


def check(baseline, out):
    assets = read(baseline / "assets.json")
    start = read(baseline / "coverage.json")["sessions"][-1]
    rows = []
    for name, data in sorted(assets.items()):
        if data["classification"] != "unregistered_review":
            continue
        used_by = sorted(t for t, v in assets.items() if name in v["parents"])
        record = dict(
            object=name,
            usage=classify(name),
            dependents=" | ".join(used_by),
            auto="禁用自动接管",
            scope="metadata_only",
            count="",
            first="",
            last="",
        )
        if name in LEGACY:
            col = LEGACY[name][1]
            result = profile(name, data["columns"], [col], start)
            first, last = result["date_ranges"][col]
            record.update(
                scope="read_only_counts", count=result["count"], first=first, last=last
            )
        rows.append(record)
    out.mkdir(exist_ok=True, parents=True)
    write(out / "legacy.csv", rows)
    result = dict(
        at=now(),
        objects=len(rows),
        matched=sum(x["usage"] != classify("unknown") for x in rows),
        references=sum(bool(x["dependents"]) for x in rows),
        coverage=Counter(x["scope"] for x in rows),
    )
    save(out / "legacy.json", result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    print(check(args.baseline, args.out))
