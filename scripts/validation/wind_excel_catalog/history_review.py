"""Rebuild the December 2026 event checks offline from recorded WSS cells and local controls."""

import json
import math

from probe import OUT

GROUPS = ("history_roll", "history_rebalance", "history_repeat")
CSI = "000300.SH"
SW = "801120.SI"
BATCH = "历史有效性"
PE = "estpe_fy1"
NP = "west_netprofit_fy1"
FY2 = "west_netprofit_fy2"
EVENTS = (
    (CSI, "2024-12-31", "2025-01-02", "早期跨年"),
    (SW, "2024-12-31", "2025-01-02", "早期跨年"),
    (CSI, "2025-12-31", "2026-01-05", "跨年对照"),
    (SW, "2025-12-31", "2026-01-05", "跨年对照"),
    (CSI, "2025-12-12", "2025-12-15", "沪深300调样"),
    (SW, "2026-03-04", "2026-03-05", "申万归属变更"),
    (SW, "2026-03-05", "2026-03-06", "申万次交易日"),
)
VERDICT = "预测 PE 可作探索性回测。未取得当时保存的 Wind 快照，无法排除事后回填或修订。指数利润变动不能直接视为盈利修正。"
GUIDE = {
    "早期跨年": "此组只取 FY1 利润。跨年变化小，不能据此确定目标财年。",
    "跨年对照": "首日 FY1 更接近前期 FY1。不能按自然年自动滚动或拼接固定财年。",
    "沪深300调样": "11 进 11 出。市值与当期口径吻合，利润变化混有成分影响。",
    "申万归属变更": "万辰集团 3 月 5 日转入商贸零售，当日指数隐含市值仍更接近原组合。",
    "申万次交易日": "3 月 6 日的变化更接近移出万辰集团。不能把利润下降直接解读为下调。",
}


def note(row):
    if row["field"] == PE:
        return "仅作探索性估值。以同日 FY1 预测净利润复核隐含市值，未验证原始发布时点。"
    if row["field"] == FY2:
        return "用作年后 FY1 的对照。不能预设元旦后首个交易日 FY1 会接续年前 FY2。"
    if row["category"] == "跨年复核":
        return "跨年总额变化很小，目标年度未核实。按实际预测年度对齐后再计算修正。"
    return (
        "调样前后总额包含成分影响。先固定成分与财年，或将事件窗口剔除，历史版本未认证。"
    )


def evaluate(rows):
    data = json.loads((OUT / "controls_history" / "alphadb.json").read_text("utf8"))
    daily = {r["d"]: r for r in data["daily"]}
    names = data["members"]
    if len(set(names["added"])) != 11 or len(set(names["removed"])) != 11:
        raise ValueError("Check the CSI constituent changes")
    if [(r["l1_code"], r["in_date"], r["out_date"]) for r in names["reclass"]] != [
        (SW, "2024-07-30", "2026-03-04"),
        ("801200.SI", "2026-03-05", None),
    ]:
        raise ValueError("Check the SW classification window")
    sw = {r["d"]: r for r in data["sw"]}
    subset = [r for r in rows if r["batch"] == BATCH]
    cells = {(r["code"], r["period"], r["field"]): r["sample"] for r in subset}
    if (
        len(subset) != 24
        or len(cells) != 24
        or not all(
            r["api"] == "WSS"
            and r["raw_status"] == "value"
            and math.isfinite(r["sample"])
            and r["sample"] > 0
            for r in subset
        )
    ):
        raise ValueError("Expected 24 distinct, positive history observations")
    observed = []
    obs = {}
    for code, d in sorted({(c, d) for c, d, _ in cells}):
        stock = daily[d]
        pe = cells.get((code, d, PE))
        np = cells[code, d, NP]
        implied = pe * np if pe else None
        reference = stock["hm"] if code == CSI else stock["sm"] * 10000
        point = {
            "code": code,
            "date": d,
            "pe": pe,
            "np": np,
            "fy2": cells.get((code, d, FY2)),
            "implied": implied,
            "cap": reference,
            "gap": implied / reference - 1 if pe else None,
            "close": stock["hs" if code == CSI else "sw"],
        }
        obs[code, d] = point
        observed.append(point)
    windows = []
    for code, start, end, event in EVENTS:
        if daily[end]["prev"] != start:
            raise ValueError("Event dates must be adjacent trading sessions")
        x, y = obs[code, start], obs[code, end]
        windows.append(
            {
                "code": code,
                "start": start,
                "end": end,
                "event": event,
                "np_change": y["np"] / x["np"] - 1,
                "pe_change": y["pe"] / x["pe"] - 1 if x["pe"] else None,
                "prior_fy2": y["np"] / x["fy2"] - 1 if x["fy2"] else None,
                "price_change": y["close"] / x["close"] - 1,
                "note": GUIDE[event],
            }
        )
    # Same-day CSI counterfactual: remove entrants and restore departures.
    hs_changes = next(item for item in data["hs"] if item["d"] == "2025-12-15")
    if int(hs_changes["n"]) != 22:
        raise ValueError("Missing market cap of a CSI change")
    post = obs[CSI, "2025-12-15"]
    old = post["cap"] - hs_changes["net_cap"]
    csi = {"old_cap": old, "gap_old": post["implied"] / old - 1, "gap_new": post["gap"]}
    # Difference in changes, not levels. The pricing subset is held constant.
    bridges = []
    for _, start, end, _ in EVENTS[-2:]:
        if any(
            int(sw[d]["priced"]) != 128 or int(sw[d]["names"]) != 134
            for d in (start, end)
        ):
            raise ValueError("Review SW fixed-basket coverage")
        actual = obs[SW, end]["implied"] - obs[SW, start]["implied"]
        fixed = sw[end]["fixed"] - sw[start]["fixed"]
        excluded = fixed - sw[end]["wan"]
        bridges.append(
            {
                "start": start,
                "end": end,
                "actual": actual,
                "fixed": fixed,
                "excluded": excluded,
                "wan_cap": sw[end]["wan"],
                "keep_error": abs(actual - fixed),
                "remove_error": abs(actual - excluded),
            }
        )
    if not (
        abs(csi["gap_new"]) < abs(csi["gap_old"])
        and bridges[0]["keep_error"] < bridges[0]["remove_error"]
        and bridges[1]["keep_error"] > bridges[1]["remove_error"]
        and all(abs(w["np_change"]) < abs(w["prior_fy2"]) for w in windows[2:4])
    ):
        raise ValueError("Reassess the written conclusions before updating")
    return {
        "as_of": data["as_of"],
        "verdict": VERDICT,
        "observed": observed,
        "windows": windows,
        "csi": csi,
        "sw": bridges,
        "official": data["official"],
        "method": "市值按元比较。申万取 3 月 4 日行业中三天都有报价的 128 只股票，另 6 只未覆盖。每日用两种情景比较隐含市值变化，移出情景按当日万辰集团市值扣除。结果只提示可能的反映时间。",
        "sources": "Wind Excel WSS 与 AlphaDB 的 others_calendar、index_member_versioned、index_swmember、index_dailybasic、index_swdaily、index_factor_pro、stock_dailybasic。",
    }
