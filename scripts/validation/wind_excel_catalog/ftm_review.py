"""Reproduce the small FTM boundary study using only saved observations."""

import calendar
import json
import math
from datetime import date

from probe import OUT, wind

GROUPS = ("ftm_year", "ftm_annual", "ftm_controls")
BATCH = "FTM核验"
NAMES = {"000300.SH": "沪深300", "801120.SI": "申万食品饮料"}
FTM = "west_netprofit_ftm"
NP = "west_netprofit_fy"
PE = "estpe_fy"
DATES = (
    ("2025-04-30", "2025-05-06", "年报换年"),
    ("2025-12-31", "2026-01-05", "跨年"),
    ("2026-04-30", "2026-05-06", "年报换年"),
)
METHOD = "年内第 d 个自然日（含当日），全年 D 天。FTM = 本年利润 × (D−d)/D + 次年利润 × d/D。年报换年前用 FY2、FY3，换年后用 FY1、FY2。"
CAUTION = "仅用于探索性回测。未核实历史版本，不保证连续无跳变。控制成分与预测覆盖，按实际可得时间滞后使用。"


def note(row):
    day = row["trade_date"]
    if day in ("2025-04-30", "2025-05-06"):
        return "仅作连续性对照。该日年度预测不齐，不纳入权重复算。"
    if day == "2024-07-01":
        return "闰年 183/366。沪深300 当日 FTM 与两个年度预测均值吻合。"
    if day == "2025-12-31":
        return "年末次年权重为 100%，该日 FTM 等于 FY2。"
    pair = "FY2、FY3" if day in ("2026-01-05", "2026-04-30") else "FY1、FY2"
    return f"本年和次年对应 {pair}。按含当日的自然日进度加权，财年映射仅限已核样本。"


def evaluate(rows):
    control = json.loads((OUT / "controls_ftm" / "alphadb.json").read_text("utf8"))
    prices = {item["day"]: item for item in control["values"]}
    cells = {}
    for r in rows:
        if (
            r["code"] not in NAMES
            or r["status"] != "样本可取"
            or not r["field"].startswith((FTM, NP, PE))
        ):
            continue
        if r["field"] not in (FTM, NP + "1", NP + "2", NP + "3", PE + "1", PE + "2"):
            continue
        if r["api"] == "WSS":
            items = [(r["period"], r["sample"])]
        elif r["api"] == "WSD":
            items = [(p["date"], p["value"]) for p in r["observations"]]
        else:
            continue
        for stamp, value in items:
            target = cells.setdefault((r["code"], stamp), {})
            f = r["field"]
            if f in target and not math.isclose(
                target[f], float(value), abs_tol=0.01, rel_tol=0
            ):
                raise ValueError(f"Conflicting observations {stamp} {f}")
            target[f] = float(value)
    if sum(r["batch"] == BATCH and r["status"] == "样本可取" for r in rows) != 23:
        raise ValueError("Audit the 23 single-cell observations")
    points = {}
    for (code, stamp), r in sorted(cells.items()):
        if FTM not in r:
            continue
        dt = date.fromisoformat(stamp)
        # Labels are mapped for the observed endpoints only, not a production roll calendar.
        pair = 2 if stamp in ("2026-01-05", "2025-04-30", "2026-04-30") else 1
        u, v = r.get(NP + str(pair)), r.get(NP + str(pair + 1))
        value = r[FTM]
        d = dt.timetuple().tm_yday
        length = 365 + calendar.isleap(dt.year)
        fit = err = None
        if u is not None and v is not None:
            fit = wind.ftm_netprofit(stamp, current_year_profit=u, next_year_profit=v)
            err = abs(fit - value)
            if err > 1:
                raise ValueError(f"Revisit the interpolation at {code} {stamp}")

        def implied(k, values=r, ftm=value):
            if PE + k not in values:
                return None
            return wind.ftm_pe(
                fy_pe=values[PE + k], fy_profit=values[NP + k], ftm_profit=ftm
            )

        pe, alt = implied("1"), implied("2")
        local = prices[stamp]["h_cap" if code == "000300.SH" else "s_cap"] / value
        points[code, stamp] = dict(
            code=code,
            name=NAMES[code],
            date=stamp,
            day=d,
            days=length,
            pair=f"FY{pair}/FY{pair + 1}",
            near=u,
            far=v,
            ftm=value,
            fit=fit,
            error=err,
            fy1=r[NP + "1"],
            pe1=r.get(PE + "1"),
            pe=pe,
            pe_alt=alt,
            local_pe=local,
            local_gap=pe / local - 1 if pe else None,
            fy2=r.get(NP + "2"),
            pe2=r.get(PE + "2"),
        )

    def change(left, right):
        return right / left - 1 if left and right else None

    windows = []
    for start, end, event in DATES:
        if prices[end]["prev"] != start:
            raise ValueError("The dates must be consecutive trading sessions")
        for code, name in NAMES.items():
            a, b = points[code, start], points[code, end]
            diff = change(a["ftm"], b["ftm"])
            time = other = None
            if b["fit"] is not None:
                # Hold the ending estimates fixed. Dec 31 already has 100% in the new current year.
                weight = 0 if event == "跨年" else a["day"] / a["days"]
                time = (
                    (b["day"] / b["days"] - weight) * (b["far"] - b["near"]) / a["ftm"]
                )
                other = diff - time
            windows.append(
                dict(
                    code=code,
                    name=name,
                    event=event,
                    start=start,
                    end=end,
                    fy_change=change(a["fy1"], b["fy1"]),
                    ftm_change=diff,
                    time=time,
                    other=other,
                    pe1_change=change(a["pe1"], b["pe1"]),
                    pe_change=change(a["pe"], b["pe"]),
                    local_pe_change=change(a["local_pe"], b["local_pe"]),
                )
            )
    all_points = list(points.values())
    errors = [p["error"] for p in all_points if p["error"] is not None]
    pe_pairs = [
        abs(p["pe"] - p["pe_alt"]) for p in all_points if p["pe_alt"] is not None
    ]
    if (
        len(all_points),
        len(errors),
        len(pe_pairs),
        sum(p["pe"] is not None for p in all_points),
    ) != (17, 13, 4, 10):
        raise ValueError("Unexpected FTM coverage")
    return dict(
        as_of=control["as_of"],
        source=control["source"],
        method=METHOD,
        caution=CAUTION,
        points=all_points,
        windows=windows,
        max_error=max(errors),
        pe_check=max(pe_pairs),
    )
