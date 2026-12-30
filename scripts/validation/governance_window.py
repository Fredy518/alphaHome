"""Local-only window accounting. It never imports a collection runner or changes business data."""

from __future__ import annotations
from datetime import date, timedelta
from pathlib import Path
from html import escape
import argparse, os, sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from alphahome.governance.local import now, read, save, fingerprint
from alphahome.governance.morning import LABELS
from alphahome.governance.vault import exclusive
from scripts.validation.governance_scorecard import score, on_day


def morning_result(row):
    result = row["report"]
    settle = row["settle"]
    reasons = []
    if not result["on_time"]:
        reasons.append("晨报缺失或迟到")
    if not row.get("heartbeat"):
        reasons.append("巡检未证实")
    if any(row.get("actions", {}).get(k) != ["completed"] for k in ("early", "repair")):
        reasons.append("清晨任务待查")
    for name, record in [("晨报", result), ("日间", settle)]:
        if (
            record["status"] != "passed"
            or record.get("quality", {}).get("hard_anomalies") != 0
            or not record.get("quality", {}).get("checks")
            or set(record["replayed"]) != set(LABELS)
        ):
            reasons.append(name + "待核")
    if settle.get("pool", {}).get("status") != "success":
        reasons.append("基金池待核")
    return reasons


def macro_days(path, fence):
    result = {}
    if (
        not (path / "binding.json").exists()
        or fingerprint(read(path / "binding.json")) != fence
    ):
        return result
    for f in (path / "macro" / "runs").glob("scheduled_*/receipt.json"):
        try:
            run = read(f)
            day = date.fromisoformat(run["cutoff"]) + timedelta(days=1)
            if not run.get("execute") or run.get("attempt") != f.parent.name:
                continue
            start = on_day(run["started"], day)
            end = on_day(run["finished"], day)
            names = {
                "tushare_macro_dr007",
                "tushare_macro_cpi",
                "akshare_macro_bond_rate",
            }
            ok = (
                run["state"] == "completed"
                and set(run["results"]) == names
                and start <= end
            )
            for name in names:
                part = run["results"].get(name, {})
                doc = path / "macro" / name / run["attempt"] / "verified.json"
                ok = (
                    ok
                    and part.get("state") == "verified"
                    and doc.exists()
                    and read(doc) == part
                )
            value = bool(ok and str(day) not in result)
            result[str(day)] = value
        except (KeyError, ValueError, TypeError, OSError):
            continue
    return result


def summary(scores, cohort, macros):
    days = []
    current = 0
    best = 0
    for key, values in sorted(scores["sessions"].items()):
        issues = morning_result(values)
        if not macros.get(key):
            issues.append("宏观回执待查")
        current = current + 1 if not issues else 0
        best = max(best, current)
        days.append(
            dict(
                day=key,
                cutoff=values["expected"],
                issues=issues,
                streak=current,
                on_time=values["report"]["on_time"],
                verified=len(values["report"]["replayed"]),
                blocked=values["report"]["blocked"],
                recovered=values["recovered_at_settle"],
                settled=values["settle"].get("status"),
                pool=values["settle"].get("pool", {}).get("status", "待运行"),
            )
        )
    weekends = [
        label
        for label in scores["weekends"]
        if macros.get(label)
        and macros.get(str(date.fromisoformat(label) + timedelta(days=1)))
    ]
    full = current >= 5 and bool(weekends)
    state = (
        "window_verified"
        if full
        else (
            "needs_review"
            if now().date() >= date.fromisoformat(cohort["end"])
            else "observing"
        )
    )
    return dict(
        rows=days,
        streak=current,
        best=best,
        weekends=weekends,
        window=state,
        scheduled_groups=len(cohort["groups"]),
    )


def render(report):
    def esc(value):
        return escape(str(value))

    stats = report["totals"]

    def metric(data):
        return f"{data['n']} / {data['total']}" if data["total"] else "尚未到期"

    lines = []
    for row in stats["rows"]:
        issues = "、".join(row["issues"]) or "本日通过"
        problems = "；".join(
            LABELS.get(k, k) + "（" + ", ".join(v) + "）"
            for k, v in row["blocked"].items()
        )
        recovery = "、".join(LABELS.get(k, k) for k in row["recovered"]) or "无"
        cells = [
            row["day"],
            row["cutoff"],
            "准时" if row["on_time"] else "待查",
            f"{row['verified']} / {stats['scheduled_groups']}",
            issues + (" · " + problems if problems else ""),
            recovery,
            row["pool"],
        ]
        lines.append(
            "<tr>" + "".join("<td>" + esc(v) + "</td>" for v in cells) + "</tr>"
        )
    message = {
        "observing": "等待真实运行",
        "needs_review": "观察窗口已结束，仍有未通过项",
        "window_verified": "本次连续运行窗口通过",
    }[stats["window"]]
    cards = [
        ("晨报准时", metric(report["morning_reports"])),
        ("到期组准时通过", metric(report["on_time_groups"])),
        ("发布版本复核", metric(report["verified_releases"])),
        ("连续达标日", str(stats["streak"]) + " / 5"),
        ("完整周末", len(stats["weekends"])),
    ]
    blocks = "".join(
        f"<section>{esc(title)}<strong>{esc(value)}</strong></section>"
        for title, value in cards
    )
    return f"""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>AlphaDB · 自动验收</title><style>body{{font:15px/1.7 'Microsoft YaHei UI',sans-serif;margin:35px auto;max-width:1140px;padding:0 18px;color:#183449;background:#f6f8fc}}h1{{font-size:24px}}p{{color:#4a6271}}main{{display:flex;gap:10px;flex-wrap:wrap}}section{{background:white;padding:12px 15px;flex:1;min-width:136px;border-top:3px solid #287e73}}strong{{display:block;font-size:22px}}table{{width:100%;background:white;border-collapse:collapse}}th,td{{text-align:left;padding:10px;border-bottom:1px solid #dbe4eb}}th{{background:#193950;color:white}}td{{vertical-align:top}}a{{color:#12635d}}</style>
    <h1>AlphaDB · {esc(message)}</h1><p>本机复核于 {esc(str(report["at"])[:19])}　上海时间　{esc(report["start"])} 至 {esc(report["end"])}</p>
    <main>{blocks}</main><p>宏观专项 · {esc(report["macro_status"])}　天软最近回执 · {esc(report["tinysoft"])}</p>
    <div style="overflow:auto"><table><tr><th>检查日</th><th>业务日</th><th>晨报</th><th>回放</th><th>未通过项</th><th>日间补齐</th><th>基金池</th></tr>
    {''.join(lines) or '<tr><td colspan="7">首个交易日检查尚未到期。</td></tr>'}</table></div>
    <p>只按首次晨报记准时率，迟到或未执行保留在分母里。日间补齐单列。完整周末要求周六与周日共十份休市回执和两日宏观回执。连续窗口通过不代表所有历史数据、全部供应商或未到期的低频产品通过。</p>
    <p>本页按有限排程更新。若最新复核时间早于应运行时间，请查 Windows 任务记录及本目录的错误回执。不会自动改库、切换主库或调用付费服务。</p></html>"""


def account(conf):
    state = Path(conf["state"])
    base = Path(conf["baseline"])
    frozen = read(base)
    if frozen["hash"] != conf["frozen"]:
        raise ValueError("baseline_changed")
    cohort = frozen["cohort"]
    out = Path(conf["out"])
    scores_file = score(state, base)
    scores = read(scores_file)
    macros = macro_days(Path(conf["macro"]), conf["macro_binding"])
    proofs = sorted(Path(conf["evidence"]).glob("admission-macro-*.json"))
    status = "待 23:15 预检"
    if proofs:
        rec = read(proofs[-1])
        status = "已就绪" if rec.get("status") == "ready" else "暂停启用，查看预检回执"
    elif now().date() >= date.fromisoformat(cohort["start"]):
        status = "未找到准入回执"
    today = str(now().date())
    if today in macros:
        status = "本日通过" if macros[today] else "本日待查"
    elif now().date() >= date.fromisoformat(cohort["start"]) and now().hour >= 5:
        status += "，本日未见执行回执"
    scope = Path(conf["scope"])
    tiny = "未见回执"
    if scope.exists():
        try:
            original = read(scope)
            tiny = str(original.get("as_of")) + " " + str(original.get("status"))
            save(
                out / "scope" / (now().strftime("%Y%m%d_%H%M%S") + ".json"),
                {
                    k: original.get(k)
                    for k in ("as_of", "started", "ended", "status", "checks", "days")
                },
            )
        except (ValueError, OSError):
            tiny = "正在更新或不可读"
    result = dict(
        at=now(),
        start=cohort["start"],
        end=cohort["end"],
        score=scores_file.name,
        totals=summary(scores, cohort, macros),
        macro_status=status,
        tinysoft=tiny,
        macros=macros,
        **{
            k: scores[k]
            for k in ("morning_reports", "on_time_groups", "verified_releases")
        },
    )
    save(out / "history" / (now().strftime("%Y%m%d_%H%M%S%f") + ".json"), result)
    save(out / "latest.json", result)
    temp = out / "pending.html"
    temp.write_text(render(result), encoding="utf8")
    os.replace(temp, out / "index.html")
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--digest", required=True)
    args = p.parse_args()
    cfg = read(args.config)
    if fingerprint(cfg) != args.digest or any(
        not Path(cfg[k]).is_absolute() or Path(cfg[k]).drive.startswith("\\\\")
        for k in ("out", "state", "baseline", "macro", "scope", "evidence")
    ):
        return 1
    out = Path(cfg["out"])
    try:
        with exclusive(out / "locks"):
            account(cfg)
        return 0
    except Exception as e:
        save(
            out / "error" / (now().strftime("%Y%m%d_%H%M%S%f") + ".json"),
            dict(at=now(), error=type(e).__name__),
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
