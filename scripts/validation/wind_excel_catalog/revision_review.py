"""Combine cached Wind inputs and the independent AlphaDB experiment offline."""

import json
from datetime import date
from statistics import median

from history_review import CSI, SW
from probe import OUT, wind

BATCH = "盈利修正"
GROUPS = ("revision_events",)
METHOD = "将期末的本年和次年预测还原到期初日历权重。期末扣新增股，期初扣移出股，再用两期共同成分的利润总额计算变化率。两期的贡献都用期初权重。"
RULE = "本地按自然月末回看六个月，保留两期共同成分。每只股票要求至少三家相同机构在两期都覆盖两个目标年度。先逐年度取机构预测中位数，按期初权重加权，再按股票求和计算环比。"
LIMIT = "按研报日期重建，缺少真实到库时间。月末后按可得时间滞后使用。仍需检查历史修订与样本覆盖，尚未验证收益预测能力。"


def note(r):
    if r["code"] == CSI:
        return (
            "剔除时间后仍混有 11 进 11 出的影响。缺少同口径调入调出利润，调样窗口留空。"
        )
    if r["code"] == SW:
        return "行业变更日与指数可能反映的日期相差一个交易日。两天均标记事件，剔除万辰仅作情景核算。"
    return "用作次日移出情景的期初贡献。个股 FTM 与指数汇总方法是否完全一致尚未验证。"


def monthly_signals(revision):
    """Flat, research-only monthly output. Never infer an execution date."""
    result = []
    for r in revision["monthly"]:
        m = r["matched"]["3"]
        result.append(
            dict(
                code=r["code"],
                name=r["name"],
                start_date=r["start"],
                obs_date=r["end"],
                revision_1m=m["rate"],
                breadth_1m=m["breadth"],
                n_stocks=m["n"],
                n_common=r["common"],
                n_entry=r["in_count"],
                n_exit=r["out_count"],
                n_up=m["up"],
                n_down=m["down"],
                raw_local_1m=r["raw"],
                ex_time_local_1m=r["raw"] - r["roll"] / r["np0"],
                fixed_stocks_1m=r["fixed_names"],
                min1_revision_1m=r["matched"]["1"]["rate"],
                min5_revision_1m=r["matched"]["5"]["rate"],
                source="AlphaDB.stock_report_rc",
                availability="report_date_reconstructed",
                as_of=revision["as_of"],
            )
        )
    return result


def summary(months):
    rates = [row["matched"]["3"] for row in months]

    def opposite(selector, threshold=0):
        return sum(
            selector(r) * m["rate"] < 0
            and min(abs(selector(r)), abs(m["rate"])) >= threshold
            for r, m in zip(months, rates, strict=True)
        )

    return dict(
        name=months[0]["name"],
        n=len(months),
        common=median(r["n"] for r in rates),
        coverage=median(r["covered"] for r in rates),
        raw=opposite(lambda r: r["raw"]),
        large=opposite(lambda r: r["raw"], 0.001),
        flat=opposite(lambda r: (r["np1"] - r["roll"]) / r["np0"] - 1),
        names=opposite(lambda r: r["fixed_names"]),
        one=opposite(lambda r: r["matched"]["1"]["rate"]),
        five=opposite(lambda r: r["matched"]["5"]["rate"]),
    )


def evaluate(rows, ftm, history):
    local = json.loads(
        (OUT / "controls_revision" / "alphadb.json").read_text(encoding="utf8")
    )
    subset = [r for r in rows if r["batch"] == BATCH]
    assert len(subset) == 11 and all(
        r["status"] == "样本可取" and r["sample"] > 0 for r in subset
    )
    cells = {
        (r["code"], r["period"], r["field"].removeprefix("west_netprofit_")): r[
            "sample"
        ]
        for r in rows
        if r["api"] == "WSS"
        and r["status"] == "样本可取"
        and r["field"].startswith("west_netprofit_")
    }
    prev = {
        (r["code"], r["start"], r["end"]) for r in history["windows"] + ftm["windows"]
    }
    known = {(r["code"], r["start"], r["end"]): r for r in ftm["windows"]}
    cases = []
    for event in local["events"]:
        c, a, b = event["code"], event["start"], event["end"]
        if (
            (c, a, b) not in prev
            or (c, b, "ftm") not in cells
            or (c, a, "ftm") not in cells
        ):
            continue
        pair = 2 if b in ("2026-01-05", "2026-03-05", "2026-03-06") else 1
        if b == "2025-05-06":  # No complete annual legs for this control window.
            continue
        near, far = cells[c, b, f"fy{pair}"], cells[c, b, f"fy{pair + 1}"]
        f0, f1 = cells[c, a, "ftm"], cells[c, b, "ftm"]
        added = removed = None
        if b == "2025-12-15":
            assert (event["in_count"], event["out_count"]) == (11, 11)
            policy = "11 进 11 出，留空"
        elif b == "2026-03-05":
            assert event["out_count"] == 1
            policy = "行业变更日，留空"
        elif b == "2026-03-06":
            policy = "假设当日移出万辰"
            added, removed = 0, cells["300972.SZ", a, "ftm"]
        else:
            assert not (event["in_count"] or event["out_count"])
            policy = "名单未变，仍含覆盖变化"
            added = removed = 0
        stats = wind.ftm_revision(
            a,
            b,
            start_ftm=f0,
            end_ftm=f1,
            current_year_profit=near,
            next_year_profit=far,
            added_at_start_weight=added,
            removed_at_start_weight=removed,
        )
        dt0, dt1 = date.fromisoformat(a), date.fromisoformat(b)

        def weight(d):
            return d.timetuple().tm_yday / date(d.year, 12, 31).timetuple().tm_yday

        w0 = weight(dt0) if dt0.year == dt1.year else 0
        w1 = weight(dt1)
        assert abs((1 - w1) * near + w1 * far - f1) < 1
        assert abs(((1 - w0) * near + w0 * far) / f0 - 1 - stats["ex_time"]) < 1e-10
        if (c, a, b) in known:
            assert abs(known[c, a, b]["other"] - stats["common_rate"]) < 1e-10
        cases.append(
            dict(
                name=event["name"],
                code=c,
                start=a,
                end=b,
                policy=policy,
                f0=f0,
                f1=f1,
                near=near,
                far=far,
                pair=f"FY{pair}/FY{pair + 1}",
                w0=w0,
                w1=w1,
                added=added,
                removed=removed,
                local_rate=event["matched"]["3"]["rate"],
                **stats,
            )
        )
    cases.sort(key=lambda t: (t["start"], t["code"]))
    assert len(cases) == 7 and len(local["monthly"]) == 116
    stats = [
        summary([m for m in local["monthly"] if m["code"] == c]) for c in (CSI, SW)
    ]
    for t in local["monthly"] + local["events"]:
        assert (
            abs(
                t["np1"]
                - t["np0"]
                - t["roll"]
                - t["add"]
                + t["drop"]
                - t["coverage"]
                - t["stable"]
            )
            < 1e-6
        )
    return dict(
        as_of=local["as_of"],
        method=METHOD,
        rule=RULE,
        limit=LIMIT,
        windows=cases,
        stats=stats,
        monthly=local["monthly"],
        local_events=local["events"],
    )
