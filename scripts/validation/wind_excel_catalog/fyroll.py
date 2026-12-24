"""Annual-report boundary test. All inputs are archived. This module never calls Wind."""

import json
import math

from probe import OUT

BATCH = "FY1切换"
GROUPS = ("fyroll_window", "fyroll_bridge", "fyroll_pe")
N1, N2 = "west_netprofit_fy1", "west_netprofit_fy2"
P1, P2 = "estpe_fy1", "estpe_fy2"
NAMES = {"000300.SH": "沪深300", "801120.SI": "申万食品饮料"}
VERDICT = "两只指数在 2025、2026 年均呈现整体换年。4 月 30 日仍沿用旧 FY1，5 月 6 日首个交易日的 FY1 已更接近原 FY2。"
LIMIT = "样本无法区分休市期间切换、首个交易日切换或等最后一批年报披露后切换，不能外推为每年固定的日历规则。"
RULE = "跨界先用节前 FY2 对比节后 FY1，并另做剔除跨界窗口的检验。差额仍受覆盖与数据修订影响，不能直接当作盈利上调或下调。"


def note(row):
    if row["trade_date"].endswith("05-06"):
        return "节后首个交易日，FY1 更接近节前 FY2。跨界先核对目标年度，剔除换年跳变。"
    if row["field"] in (N2, P2):
        return "原 FY2 是节后 FY1 的同年度候选参照。两者未必相等，仍需核实覆盖变化。"
    return "样本中 4 月末仍沿用旧 FY1。不能用单只股票的披露日替代指数切换日。"


def evaluate(rows):
    meta = json.loads((OUT / "controls_fyroll" / "alphadb.json").read_text("utf8"))
    actual = {(r["code"], r["day"]): r for r in meta["actuals"]}
    records = [r for r in rows if r["batch"] == BATCH]
    cells = {(r["code"], r["period"], r["field"]): r["sample"] for r in records}
    if (
        len(cells) != 24
        or len(records) != 24
        or not all(
            r["status"] == "样本可取"
            and r["api"] == "WSS"
            and math.isfinite(r["sample"])
            and r["sample"] > 0
            for r in records
        )
    ):
        raise ValueError("Review annual boundary inputs before publishing")
    points = {}
    for item in meta["calendar_and_disclosures"]:
        c, d = item["code"], item["day"]
        if item["joined"] or item["prev"] is None:
            raise ValueError(f"Check membership and trading calendar: {c} {d}")
        points[c, d] = {
            "name": NAMES[c],
            "code": c,
            "day": d,
            "prev": item["prev"],
            "reported": item["published"],
            "dated": item["known"],
            "members": item["n"],
            "np1": cells[c, d, N1],
            "np2": cells.get((c, d, N2)),
            "pe1": cells.get((c, d, P1)),
            "pe2": cells.get((c, d, P2)),
            "cap": item["cap"],
            "price": item["price"],
        }
    windows = []
    for year in (2025, 2026):
        d, e = f"{year}-04-30", f"{year}-05-06"
        for c, name in NAMES.items():
            a, b = points[c, d], points[c, e]
            ref = actual[c, d]
            if (
                b["prev"] != d
                or a["members"] != b["members"]
                or a["reported"] != ref["n_pub"]
                or a["reported"] != a["dated"]
            ):
                raise ValueError(
                    f"Check annual disclosure and calendar data: {c} {year}"
                )
            direct = b["np1"] / a["np1"] - 1
            linked = b["np1"] / a["np2"] - 1
            actual1 = a["np1"] / ref["actual_pub"] - 1
            actual2 = a["np2"] / ref["actual_pub"] - 1
            if not (abs(linked) < abs(direct) and abs(actual1) < abs(actual2)):
                raise ValueError("Reassess FY1 alignment")
            w = {
                "year": year,
                "code": c,
                "name": name,
                "before": d,
                "after": e,
                "direct": direct,
                "linked": linked,
                "actual": ref["actual_pub"],
                "reported": ref["n_pub"],
                "actual1": actual1,
                "actual2": actual2,
                "pe_direct": None,
                "pe_linked": None,
            }
            if year == 2026:
                w.update(
                    pe_direct=b["pe1"] / a["pe1"] - 1,
                    pe_linked=b["pe1"] / a["pe2"] - 1,
                    implied_ratio=a["pe1"] * a["np1"] / (a["pe2"] * a["np2"]) - 1,
                    cap_gap_before=a["pe1"] * a["np1"] / a["cap"] - 1,
                    cap_gap_after=b["pe1"] * b["np1"] / b["cap"] - 1,
                )
                if (
                    abs(w["pe_linked"]) >= abs(w["pe_direct"])
                    or abs(w["implied_ratio"]) > 0.00001
                ):
                    raise ValueError("Review PE vs aggregate earnings")
            windows.append(w)
    return {
        "as_of": meta["as_of"],
        "source": meta["source"],
        "verdict": VERDICT,
        "limit": LIMIT,
        "rule": RULE,
        "method": "Wind 本机说明将个股 FY1 与年报实际披露日关联。这里用指数实测值判断换年区间，未找到指数统一切换时刻的明文规则。",
        "windows": windows,
        "points": list(points.values()),
    }
