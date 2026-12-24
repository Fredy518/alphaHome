"""Compile the observed cells into a conservative offline index. No live requests."""

import json
import math
from collections import Counter

import ftm_review
import fyroll
import history_review
import revision_review
from probe import DAY, HERE, OUT, ROOT

DEST = ROOT / "outputs" / "01a2a215-ec0b-7c20-8704-ff99d48b5229"
PACKAGE = ROOT / "alphahome/fetchers/sources/wind/wind_excel"
P0 = ROOT / "artifacts" / "wind_p0_20261224"
P0_GROUPS = ("p0_first", "p0_equity", "p0_series", "p0_yields", "p0_month")
INDEX_GROUPS = ("index_pilot", "index_compare", "index_bond")
BASE_DAY = "2026-11-18"
INDEX_NAMES = {
    "HSI.HI": "恒生指数",
    "SPX.GI": "标普500",
    "000300.SH": "沪深300",
    "801120.SI": "申万食品饮料",
    "CBA00101.CS": "中债新综合财富指数",
    "CBA00601.CS": "中债国债总财富指数",
    "CBA00602.CS": "中债国债总净价指数",
    "CBA00603.CS": "中债国债总全价指数",
}
BOND_TYPES = {"CBA00601.CS": "财富", "CBA00602.CS": "净价", "CBA00603.CS": "全价"}
GROUPS = (
    "funds",
    "equity",
    "bonds",
    "global",
    "extra",
    "controls",
    "series",
    "extended",
    "macro",
    "tables",
    "holdings",
    *INDEX_GROUPS,
    *history_review.GROUPS,
    *fyroll.GROUPS,
    *ftm_review.GROUPS,
    *revision_review.GROUPS,
    *P0_GROUPS,
)
PASS = "样本可取"
REVIEW = "需复核"
BLANK = "空白"
FAIL = "报错"
CHECK = "对照项"


def read(name):
    return json.loads((OUT / f"{name}.json").read_text(encoding="utf8"))


def call(row):
    api = row["api"].lower()
    a = row["arguments"]
    if not a:
        return ""
    if api == "wss":
        if not a["trade_date"]:
            return f"wind.wss_jobs([{ {'code': a['code'], 'field': a['field'], 'options': a['options']}!r}])"
        x = [a["code"], a["field"], a["trade_date"]]
        if a["options"]:
            x.append(a["options"])
        return "wind.wss(" + ", ".join(map(repr, x)) + ")"
    if api == "wsd":
        x = [a["code"], a["field"], a["start"], a["end"]]
        if a["options"]:
            x.append(a["options"])
        return "wind.wsd(" + ", ".join(map(repr, x)) + ")"
    return (
        f"wind.{api}("
        + ", ".join(f"{k}={v!r}" for k, v in a.items() if v is not False)
        + ")"
    )


def period(r):
    a = r["arguments"]
    if a.get("start"):
        return a["start"] + " 至 " + a["end"]
    if a.get("date") or a.get("trade_date"):
        return a.get("date") or a["trade_date"]
    if r["api"] == "RTD_SNAPSHOT":
        return r["tested_at"][:19].replace("T", " ")
    if not a:
        return "见公式"
    return a["options"].split(";")[0].split("=")[-1]


def assess(r):
    f, c, api = r["field"], r["code"], r["api"]
    a = r["arguments"]
    if r["category"] == "无效字段对照":
        return CHECK, "刻意使用不存在的名称。配置字段可能返回伪零。"
    if r["status"] == "error":
        return FAIL, r["error"][:170]
    if r["status"] == "blank":
        return BLANK, "本次未见有效返回，不能据此判断权限或覆盖。"
    if c in ("CBA00101.CS", "CBA00601.CS") and f in ("duration", "convexity"):
        return (
            PASS,
            "两期截面与中债发布的现金流法数值吻合。属于样本对照，其他指数需要另核。",
        )
    if c in ("SPX.GI", "HSI.HI") and f in ("pe_ttm", "pb_lf", "dividendyield2"):
        return (
            PASS,
            "2026-12-18 截面与短序列末值一致，另有 2025-12-30 截面。各指数估值口径及历史修订另核。",
        )
    if r["batch"] == "P0采集" and api == "EDB":
        if not r["identity_match"] or len(r["observations"]) != 1 or r["value"] == 0:
            return REVIEW, "指标名称、单位、日期或零值需核查。"
        if r["arguments"]["frequency"] == "D":
            return (
                PASS,
                "中债收益率曲线节点，百分数。与指数到期收益率分开使用，当日同期限利差可另算。",
            )
        return PASS, "月末为观察期。发布时间另核，政府债券初值和当月值按各自代码保存。"
    if r["batch"] == ftm_review.BATCH:
        return PASS, ftm_review.note(r)
    if r["batch"] == revision_review.BATCH:
        return PASS, revision_review.note(r)
    if r["batch"] == fyroll.BATCH:
        return PASS, fyroll.note(r)
    if r["batch"] == history_review.BATCH:
        return PASS, history_review.note(r)
    if r["batch"] == "指数专题":
        if f == "sec_name":
            return PASS, "用于核对国债指数的财富、净价、全价口径。"
        if (
            not isinstance(r["value"], (float, int))
            or not math.isfinite(r["value"])
            or r["value"] <= 0
        ):
            return REVIEW, "当前指数样本应为正数，结果异常。"
        if f.startswith("estpe_fy"):
            return (
                PASS,
                "同日不同预测年度的预测市盈率乘预测净利润近似一致。仅验证样本内部关系，未确认历史可见时间。",
            )
        if f == "west_netprofit_fy1":
            return (
                PASS,
                "只作基期。跨期总额变化可能来自预测财年滚动、成分或预测覆盖变化。",
            )
        if f in ("west_eps_ftm", "west_netprofit_ftm"):
            return (
                PASS,
                "FTM 为滚动未来十二个月，单点返回。不可直接用指数点位除以指数 EPS 估算 PE。",
            )
        if f in ("duration", "convexity"):
            return (
                PASS,
                "单日正值，未区分市值法和现金流法。久期类型待确认，不能直接当修正久期使用。",
            )
        if f == "close":
            return (
                PASS,
                "指数身份已核对，用同代码首尾点位计算区间收益。不同指数的收益差不能直接当作票息或到期收益率。",
            )
    if f.startswith("prt_") and r["value"] == 0:
        return REVIEW, "同一前缀的无效字段也返回零，勿当作真实持仓或比例。"
    if c == "USDCNY.FX":
        return REVIEW, "12月16至18日收盘价不变，与CFETS不符。另见 USDCNY.IB。"
    if c == "250210.IB" and f.endswith("_csi"):
        return REVIEW, "中证收益率和久期的截面与序列不符，同组净价和全价也需单独核实。"
    if c == "USDCNY.IB" and f == "close":
        return PASS, "12月16至18日与 EDB M0067855 逐日一致。"
    if c == "USDCNY.EX" and f == "close":
        return PASS, "人民币中间价，与银行间即期报价不同。"
    if f in (
        "fund_initial",
        "ev",
        "ev2",
        "rating_avg",
        "share_pct_Ntofreefloat",
        "fund_etfpr_cashratio",
        "prt_hkstocktonav",
    ):
        return REVIEW, "有返回值，字段含义、时点或分母需另核。"
    if r.get("complete") is False:
        return REVIEW, "部分成分无权重或日期不一致，不可补零或归一化。"
    if api == "WSET":
        if not a:
            return REVIEW, "持仓标识尚未验证。"
        if f == "indexconstituent" and r.get("date") != a["date"]:
            return REVIEW, "权重表日期与请求日期不同。"
        return PASS, "已核对成员数量、日期和重复代码。权重以表内日期为准。"
    if api == "WSI":
        return PASS, "实测本地时间和间隔。1分钟序列含09:30，5分钟从09:35开始。"
    if api == "RTD_SNAPSHOT":
        return PASS, "盘后单次快照。更新时钟没有日期，不能证明盘中连续推送。"
    if api.startswith("TDAYS"):
        return PASS, "指定市场的计划交易日。用日期列表和计数相互核对。"
    if api == "EDB":
        if any(x["value"] == 0 for x in r["observations"]):
            return REVIEW, "包含零值，可能是插件补空。"
        return PASS, "已核对插件表头的代码和频率。观测日不同于数据发布时间。"
    if f == "fund_fundmanager":
        return REVIEW, "历史日期可能仍返回当前经理，改用 fund_fundmanageroftradedate。"
    if f == "fund_fundmanageroftradedate":
        return PASS, "指定日期的经理。与普通经理字段在2023年样本有别。"
    if f == "fund_benchindexcode" and a.get("trade_date") != DAY:
        return REVIEW, "历史基准变更尚未核实。"
    if f == "prt_netasset" and c in ("110027.OF", "110028.OF"):
        return PASS, "本例为单类份额净资产。复算组合债券仓位需合并 A、B 类。"
    if f.startswith("prt_"):
        return PASS, "按报告期查询，披露日需另查。组合市值和仓位勿按份额重复相加。"
    if (
        f
        in (
            "west_netprofit_fy1_1m",
            "west_netprofit_fy1_3m",
            "west_eps_fy1_1m",
            "west_eps_fy1_3m",
        )
        and c == "600519.SH"
    ):
        return PASS, "12月18日用对应基期反算一致。百分数，跨年度前核对 FY1 指向。"
    if f.startswith(("west_", "wrating")):
        return PASS, "历史样本可取，滚动财年、券商覆盖和事后修订仍需核实。"
    if f in ("nav", "nav_adj", "nav_acc", "iopv", "discount_ratio", "unit_total"):
        return PASS, "区分收盘价、IOPV 和公告净值，核对净值日期及可见时间。"
    if f.startswith("fund_") or r["category"] in ("公募基本资料", "证券身份"):
        return PASS, "资料类字段可能返回当前信息，历史研究另核生效日。"
    if r["category"] in ("财务三表", "财报比率", "机构与股东"):
        return PASS, "按报告期取值，历史研究需核公告日、重述和合并范围。"
    if (
        f in ("convvalue", "convpremiumratio", "doublelow", "dirtyprice", "cleanprice")
        and c == "113052.SH"
    ):
        return PASS, "本例双低按全价与转股溢价率相加，不能直接用净价代替全价。"
    if f == "outstandingbalance":
        return REVIEW, "存量余额和发行规模的数值量级不同，先核单位。"
    if api == "WSD":
        return PASS, "核对日期范围、重复值和非空值。样本长度不代表完整历史。"
    return PASS, "本次样本返回有效值，未独立认证全部历史和单位。"


def unit(row):
    f = row["field"]
    if f in ("G0002323", "G0002324"):
        return "指数点"
    if row["batch"] in (
        history_review.BATCH,
        fyroll.BATCH,
        ftm_review.BATCH,
        revision_review.BATCH,
    ) and f.startswith("west_netprofit_"):
        return "元"
    if f.startswith("estpe_fy"):
        return "倍"
    if row["code"] in BOND_TYPES and f == "close":
        return "点"
    if row["api"] == "EDB":
        return row["metadata"].get("单位") or "见指标"
    if f in ("pe_ttm", "pe_lyr", "pb_lf", "ps_ttm", "pcf_ocf_ttm", "pcf_ncf_ttm"):
        return "倍"
    if f in (
        "pct_chg",
        "turn",
        "free_turn",
        "swing",
        "discount_ratio",
        "dividendyield2",
        "convpremiumratio",
        "couponrate",
        "fund_managementfeeratio",
        "fund_custodianfeeratio",
        "yield_cnbd",
        "yield_csi",
        "roe",
        "roe_avg",
        "roe_deducted",
        "roa",
        "roic",
        "grossprofitmargin",
        "netprofitmargin",
        "debttoassets",
        "mmf_annualizedyield",
    ) or f.endswith(("tonav", "_1m", "_3m", "_6m")):
        return "%（百分数）"
    if f in ("duration", "modidura_cnbd", "modidura_csi", "ptmyear", "term"):
        return "年"
    if f == "unit_total":
        return "份"
    if f == "TDAYS_COUNT":
        return "交易日"
    if (
        f
        in (
            "prt_netasset",
            "prt_stockvalue",
            "prt_bondvalue",
            "prt_totalasset",
            "prt_hkstockvalue",
        )
        or row["category"] == "财务三表"
    ):
        return "元"
    return "原始返回"


def compile_index():
    docs = {}
    for group in GROUPS:
        for r in read(group):
            key = r["formula"] or r["field"]
            if key in docs:
                previous = docs[key]
                previous["repeats"] += 1
                if previous["value"] != r["value"]:
                    previous["conflict"] = True
                continue
            docs[key] = {
                **r,
                "repeats": 1,
                "batch": "P0采集"
                if group in P0_GROUPS
                else revision_review.BATCH
                if group in revision_review.GROUPS
                else ftm_review.BATCH
                if group in ftm_review.GROUPS
                else fyroll.BATCH
                if group in fyroll.GROUPS
                else history_review.BATCH
                if group in history_review.GROUPS
                else "指数专题"
                if group in INDEX_GROUPS
                else "",
            }
    rows = []
    for r in docs.values():
        st, note = assess(r)
        if r.get("conflict"):
            st, note = REVIEW, "同一公式重复请求结果不一致。"
        if r["field"] == "fund_initial":
            r["title"] = "首发标志候选"
        if r["code"] in BOND_TYPES and r["field"] == "close":
            part = "期初" if period(r) == BASE_DAY else "期末"
            r["title"] = f"国债{BOND_TYPES[r['code']]}指数{part}点位"
        if r["code"] in BOND_TYPES and r["field"] == "sec_name":
            r["title"] = f"国债{BOND_TYPES[r['code']]}指数简称"
        if r["field"] == "ev":
            r["title"] = "估值字段 EV"
        if r["field"] == "ev2":
            r["title"] = "估值字段 EV2"
        if r["field"] == "volume" and r["title"] == "volume":
            r["title"] = "成交量"
        if r["field"] == "fund_etfpr_cashratio":
            r["title"] = "现金替代比例候选"
        if r["field"] == "close" and r["code"] == "113052.SH":
            note = "本例收盘价与净价相同，复算双低请用全价。"
        if r["field"] == "fund_fundmanager" and r["arguments"].get("trade_date") == DAY:
            st, note = (
                PASS,
                "普通经理字段可能返回最新经理。回测请用 fund_fundmanageroftradedate。",
            )
        api = r["api"]
        if (
            st == PASS
            and r["code"] in (history_review.CSI, history_review.SW)
            and (
                r["field"].startswith("estpe_")
                or r["field"].startswith("west_netprofit_")
            )
        ):
            note += " 仅限探索性回测，缺少当时留存版本。"
        row = {
            "category": r["category"],
            "title": r["title"],
            "api": api,
            "field": r["field"],
            "code": r["code"],
            "status": st,
            "period": period(r),
            "unit": unit(r) if st not in (FAIL, BLANK, CHECK) else "—",
            "note": note,
            "python": call(r),
            "tested": r["tested_at"][:10],
            "batch": r["batch"],
            "index_name": INDEX_NAMES.get(r["code"], ""),
        }
        row.update(
            formula=r["formula"],
            sample=r["value"],
            observations=r.get("observations", []),
            checked_at=r["tested_at"],
            metadata=r.get("metadata", {}),
            repeats=r["repeats"],
            raw_status=r["status"],
            error=r.get("error", ""),
        )
        rows.append(row)
    rows.sort(
        key=lambda x: (
            [PASS, REVIEW, BLANK, FAIL, CHECK].index(x["status"]),
            x["api"] != "WSS",
        )
    )
    assert len({r["formula"] or r["field"] for r in rows}) == len(rows)
    for row in rows:
        if row["python"]:
            compile(row["python"], "<catalog>", "eval")
    return rows


def validate(rows):
    def scalar(c, f, d=DAY):
        # Compare bond snapshots to WSD using the same valuation option.
        # A control without that option was also run on the final day.
        rows_for_key = [
            r
            for r in rows
            if (r["api"], r["code"], r["field"], r["period"]) == ("WSS", c, f, d)
        ]
        if c == "250210.IB" and f.endswith(("_csi", "_cnbd")):
            rows_for_key = [
                r for r in rows_for_key if '"credibility=1"' in r["formula"]
            ]
        if len(rows_for_key) != 1:
            raise ValueError(f"Expected a unique WSS control for {c} {f} {d}")
        return float(rows_for_key[0]["sample"])

    def obs(c, f):
        r = next(
            r for r in rows if r["api"] == "WSD" and r["code"] == c and r["field"] == f
        )
        return {p["date"]: float(p["value"]) for p in r["observations"]}

    checks = []

    def check(name, a, b, tol, note):
        checks.append(
            {
                "name": name,
                "result": a,
                "control": b,
                "tolerance": tol,
                "passed": math.isclose(a, b, abs_tol=tol, rel_tol=0),
                "note": note,
            }
        )

    for field in ["west_eps_fy1", "west_netprofit_fy1"]:
        for month, dt in [("1", "2026-11-18"), ("3", "2026-09-18")]:
            a = scalar("600519.SH", field + "_" + month + "m")
            b = (scalar("600519.SH", field) / scalar("600519.SH", field, dt) - 1) * 100
            check(
                ("每股收益" if "eps" in field else "净利润")
                + "预期修正 "
                + month
                + " 个月",
                a,
                b,
                1e-8,
                "600519.SH，12 月 18 日与 " + dt + " 的 FY1 预测值复算，单位为百分数。",
            )
    q = "2026-06-30"
    a, b = "110027.OF", "110028.OF"
    check(
        "安心回报债券仓位",
        scalar(a, "prt_bondtonav", q),
        scalar(a, "prt_bondvalue", q)
        / (scalar(a, "prt_netasset", q) + scalar(b, "prt_netasset", q))
        * 100,
        0.0001,
        "A、B 份额共用债券市值，分母合并两类净资产，单位为百分数。",
    )
    check(
        "优质精选股票仓位",
        scalar("110011.OF", "prt_stocktonav", q),
        scalar("110011.OF", "prt_stockvalue", q)
        / scalar("110011.OF", "prt_netasset", q)
        * 100,
        0.0001,
        "2026 年中报。股票市值除以净资产，单位为百分数。",
    )
    for c in ["159915.SZ", "510300.SH"]:
        check(
            c + " 折溢价率",
            scalar(c, "discount_ratio"),
            (scalar(c, "close") / scalar(c, "nav") - 1) * 100,
            1e-6,
            "按收盘价和单位净值复算，单位为百分数。",
        )
    check(
        "转债双低",
        scalar("113052.SH", "doublelow"),
        scalar("113052.SH", "dirtyprice") + scalar("113052.SH", "convpremiumratio"),
        0.001,
        "兴业转债全价加转股溢价率的百分数值。",
    )
    check(
        "中债估值全价",
        scalar("250210.IB", "dirty_cnbd"),
        scalar("250210.IB", "net_cnbd") + scalar("250210.IB", "accruedinterest"),
        0.0002,
        "25 国开 10，估值净价加应计利息。",
    )
    edb = next(r for r in rows if r["api"] == "EDB" and r["code"] == "M0067855")
    values = {p["date"]: float(p["value"]) for p in edb["observations"]}
    for code in ["USDCNY.IB", "USDCNY.FX"]:
        diffs = [abs(v - values[d]) for d, v in obs(code, "close").items()]
        check(
            code + " 对照 CFETS",
            max(diffs),
            0,
            1e-7,
            "12 月 16 至 18 日与 EDB M0067855 的最大绝对差。",
        )
    for f in ["yield_cnbd", "modidura_cnbd", "yield_csi", "modidura_csi"]:
        diffs = [
            abs(scalar("250210.IB", f, d) - v) for d, v in obs("250210.IB", f).items()
        ]
        check(
            f,
            max(diffs),
            0,
            1e-6,
            "25 国开 10，三天 WSS 与 WSD 的最大绝对差，收益率单位为百分点，久期单位为年。",
        )
    for cal in ("SSE", "HKEX", "NYSE"):
        ss = {r["api"]: r["sample"] for r in rows if r["code"] == cal}
        check(
            cal + " 交易日",
            ss["TDAYS_COUNT"],
            len(ss["TDAYS"].split(",")),
            0,
            "12 月 21 至 25 日交易日列表和交易日数量。",
        )
    for code, horizons in [("000300.SH", (2, 3)), ("801120.SI", (2,))]:
        implied = scalar(code, "estpe_fy1") * scalar(code, "west_netprofit_fy1")
        for year in horizons:
            check(
                f"{INDEX_NAMES[code]} FY{year} 预测PE",
                scalar(code, f"estpe_fy{year}"),
                implied / scalar(code, f"west_netprofit_fy{year}"),
                0.0002,
                f"同日 FY1 预测PE × FY1 净利润 ÷ FY{year} 净利润。允许四位小数舍入误差，单位为倍。",
            )
    prices = obs("CBA00101.CS", "close")
    check(
        "中债新综合财富指数单日涨跌幅",
        scalar("CBA00101.CS", "pct_chg"),
        (prices[DAY] / prices["2026-12-17"] - 1) * 100,
        1e-6,
        "用 12 月 17 日和 18 日历史点位复算，核对 WSS 涨跌幅，单位为百分数。",
    )
    if not all(x["passed"] for x in checks[-4:]):
        raise ValueError("Review index cross-checks before publishing")
    issuer = json.loads((P0 / "issuer.json").read_text(encoding="utf8"))
    cache = json.loads((P0 / "reuse.json").read_text(encoding="utf8"))
    first = len(checks)
    for code, data in issuer.items():
        check(
            code + " 财富点位",
            scalar(code, "close"),
            data["CFZS"][DAY],
            0.0001,
            "与中债总值财富指数同日点位核对。",
        )
        for stamp in ("2025-12-30", DAY):
            for field, cf, mv in (
                ("duration", "PJXJLFJQ", "PJSZFJQ"),
                ("convexity", "PJXJLFTX", "PJSZFTX"),
            ):
                check(
                    f"{code} {field} {stamp}",
                    scalar(code, field, stamp),
                    data[cf][stamp],
                    1e-5,
                    f"中债公开现金流法对照。同日市值法为 {data[mv][stamp]}。",
                )
    for code in ("HSI.HI", "SPX.GI"):
        check(
            code + " 收盘",
            scalar(code, "close"),
            cache["index_close_20261218"][code.split(".")[0]],
            0.005,
            "2026-12-18 与 AlphaDB index_global 收盘核对，允许末位四舍五入。",
        )
        for field in ("pe_ttm", "pb_lf", "dividendyield2"):
            check(
                f"{code} {field}",
                scalar(code, field),
                obs(code, field)[DAY],
                1e-5,
                "2026-12-18 同代码同日 WSS 与 WSD 数值，不能独立证明历史可见。",
            )
    if not all(x["passed"] for x in checks[first:]):
        raise ValueError([x for x in checks[first:] if not x["passed"]])
    return checks


def derived_indices(rows):
    """Create only local ratios. Keep them outside the searchable Wind field list."""
    metrics = []

    def price_input(code, field, stamp):
        (row,) = [
            r
            for r in rows
            if (r["api"], r["code"], r["field"], r["period"])
            == ("WSS", code, field, stamp)
        ]
        if row["status"] != PASS or float(row["sample"]) <= 0:
            raise ValueError(f"Invalid input: {code} {field} {stamp}")
        return {"field": field, "date": stamp, "value": row["sample"]}

    def ratio(code, name, base, end, note):
        metrics.append(
            {
                "code": code,
                "index_name": INDEX_NAMES[code],
                "name": name,
                "base": price_input(code, *base),
                "end": price_input(code, *end),
                "note": note,
            }
        )
        item = metrics[-1]
        item["ratio"] = item["end"]["value"] / item["base"]["value"] - 1

    for code in ("000300.SH", "801120.SI"):
        ratio(
            code,
            "FY2 相对 FY1 预测净利润增幅",
            ("west_netprofit_fy1", DAY),
            ("west_netprofit_fy2", DAY),
            "12 月 18 日 FY2 预测净利润 ÷ FY1 预测净利润 − 1。该数值为预测增幅。",
        )
        ratio(
            code,
            "FY1 预测净利润总额月变化",
            ("west_netprofit_fy1", BASE_DAY),
            ("west_netprofit_fy1", DAY),
            "11 月 18 日至 12 月 18 日。成分、预测覆盖或财年变化也会影响总额。",
        )
    for code, kind in BOND_TYPES.items():
        (identity,) = [
            r
            for r in rows
            if r["code"] == code and r["field"] == "sec_name" and r["period"] == DAY
        ]
        if identity["sample"] != f"中债-国债总{kind}(总值)指数":
            raise ValueError(f"Unexpected bond universe: {code}")
        ratio(
            code,
            f"国债{kind}区间收益",
            ("close", BASE_DAY),
            ("close", DAY),
            "11 月 18 日至 12 月 18 日。按同一代码首尾点位计算，未年化。",
        )
    return metrics


def main():
    rows = compile_index()
    checks = validate(rows)
    derived = derived_indices(rows)
    history = history_review.evaluate(rows)
    rollover = fyroll.evaluate(rows)
    ftm = ftm_review.evaluate([r for r in rows if r["batch"] != revision_review.BATCH])
    revision = revision_review.evaluate(rows, ftm, history)
    DEST.mkdir(parents=True, exist_ok=True)
    meta = [
        {
            k: v
            for k, v in r.items()
            if k
            in (
                "category",
                "title",
                "api",
                "field",
                "code",
                "status",
                "period",
                "unit",
                "note",
                "python",
                "tested",
                "batch",
                "index_name",
            )
        }
        for r in rows
    ]
    (PACKAGE / "catalog.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf8"
    )
    data = {
        "rows": rows,
        "checks": checks,
        "derived": derived,
        "history": history,
        "rollover": rollover,
        "ftm": ftm,
        "revision": revision,
        "version": "0.3.0",
        "updated": revision["as_of"],
        "date": DAY,
    }
    payload = json.dumps(data, ensure_ascii=False, allow_nan=False)
    (DEST / "Wind实测目录.json").write_text(payload, encoding="utf8")
    (DEST / "盈利修正月度样本.json").write_text(
        json.dumps(
            revision_review.monthly_signals(revision),
            ensure_ascii=False,
            allow_nan=False,
            indent=1,
        ),
        encoding="utf8",
    )
    template = HERE / "catalog.html"
    if template.exists():
        html = template.read_text(encoding="utf8").replace(
            "__WIND_JSON__", payload.replace("<", "\\u003c")
        )
        (DEST / "Wind数据目录.html").write_text(html, encoding="utf8")
    for k in ("status", "api"):
        print(len(rows), k, Counter(r[k] for r in rows))
    print("distinct WSS fields", len({r["field"] for r in rows if r["api"] == "WSS"}))
    print(
        "distinct passing WSS fields",
        len({r["field"] for r in rows if r["api"] == "WSS" and r["status"] == PASS}),
    )
    print(
        "runs",
        sum(r["repeats"] for r in rows),
        "checks",
        len(checks),
        "differences",
        [c["name"] for c in checks if not c["passed"]],
    )


if __name__ == "__main__":
    main()
