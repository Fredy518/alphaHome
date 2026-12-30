"""Scheduled laptop-only governance. A missing report is never a successful day."""

from __future__ import annotations

from datetime import datetime, time
import html
from pathlib import Path
import uuid

from .local import local_target, snapshot, save, read, now
from .planning import resolve, verify_plan, previous_session
from .vault import exclusive
from .acceptance import evaluate
from . import fund_intake, nav
from .verification import single

SUPPORTED = {
    "early": "preopen",
    "repair": "preopen",
    "report": "morning",
    "heartbeat": "watchdog",
    "settle": "morning",
}
LABELS = {
    "equity": "股票日线和复权",
    "index": "指数行情",
    "etf": "场内基金行情和复权",
    "financial": "财报与时点指标",
    "pg": "P/G 截面",
    "rates": "中美国债共同观察期",
    "french": "French 批次",
    "global": "海外版本目录",
    "crosscheck": "天软口径对照",
    "nav": "基金净值",
    "shares": "场内份额",
    "cpi": "CPI 已发布期",
    "dr007": "DR007 已存观察",
    "usbill": "美国短债月收益",
    "holder": "股东变动",
    "calendar": "交易日历",
}
SUCCESS = ("published", "unchanged")


def receipt_status(report):
    rows = report["results"]
    if report.get("quality", {}).get("hard_anomalies", 0) and all(
        r["status"] in SUCCESS for r in rows.values()
    ):
        return "error"
    if set(rows) != set(LABELS) or any(
        x.get("status") == "error" for x in rows.values()
    ):
        return "error"
    return "passed" if all(r["status"] in SUCCESS for r in rows.values()) else "partial"


def runtime_guard(stamp, action):
    if action not in SUPPORTED:
        raise ValueError("unknown_schedule")
    if action in ("early", "repair") and not time(4, 30) <= stamp.time() < time(5, 50):
        raise ValueError("outside_fund_intake_window")


def quality(day):
    from scripts.maintenance.alpha_quality import ReadOnlyDatabase, build_report
    from alphahome.common.config_manager import get_database_url

    local_target()
    db = ReadOnlyDatabase(get_database_url())
    try:
        db._conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with db._conn.cursor() as cur:
            cur.execute(
                "set local lock_timeout='2s';set local statement_timeout='130s'"
            )
            cur.execute(
                "select current_database(),inet_server_addr()=inet_client_addr(),current_setting('transaction_read_only')"
            )
            if cur.fetchone() != ("alphadb", True, "on"):
                raise ValueError("quality_target")
        result = build_report(db, day, database_label="local/alphadb")
        if (
            str(result["expected_trading_day"]) != day.isoformat()
            or not result["summary"]["checks"]
        ):
            raise ValueError("bad_expected_day")
        return result
    finally:
        db.close()


def has_data(q, table, cutoff):
    if table not in fund_intake.COLUMNS:
        raise ValueError("non_fund_table")
    return (
        single(
            q, f"select count(*) from tushare.{table} where trade_date=%s", (cutoff,)
        )
        > 0
    )


def recover_pending(root, group):
    """Compare a lost commit acknowledgement against a fresh read only connection.

    Never execute the old plan here. A later mutation is a conflict to inspect.
    """
    from .vault import get
    from .local import fingerprint
    from datetime import date

    for receipt in (root / "receipts").glob("*.json"):
        pending = read(receipt)
        if pending["state"] != "pending":
            continue
        if pending["plan"] != receipt.stem:
            raise ValueError("unidentified_receipt")
        plan = get(root, pending["plan"])
        day = date.fromisoformat(plan["day"])
        with snapshot(timeout=90) as q:
            if group:
                if (
                    set(plan["groups"]) != set(group)
                    or fund_intake.identity(q) != plan["target"]
                ):
                    raise ValueError("unknown_partition")
                if not all(
                    fingerprint(fund_intake.baseline(q, t, day))
                    == plan["groups"][t]["candidate"]
                    for t in group
                ):
                    raise ValueError("uncertain_commit")
            else:
                if nav.identity(q) != plan["target"]:
                    raise ValueError("unknown_target")
                expected = fingerprint(
                    {
                        **get(root, plan["before"]),
                        **{r[0]: r for r in get(root, plan["additions"])},
                    }
                )
                if (
                    expected != pending["expected_hash"]
                    or fingerprint(nav.stored(q, day)) != expected
                ):
                    raise ValueError("uncertain_commit")
        save(
            receipt,
            dict(
                state="verified",
                status="recovered_by_readback",
                day=day,
                plan=pending["plan"],
                pending=pending,
                checked=now(),
            ),
        )


def write_early(root, cutoff, action, plan, folder):
    """Use only the four explicit additive tasks. Meta and periodic tasks remain at 09:05."""
    verify_plan(plan)
    if plan["profile"] != "preopen" or plan["cutoff"] != str(cutoff):
        raise ValueError("invalid_fund_scope")
    probes = [u for u in plan["units"] if u["name"] == "halt_check"]
    if (
        len(probes) != 1
        or probes[0].get("source") != "tinysoft.127"
        or probes[0].get("max_symbols") != 64
        or probes[0]["mode"] != "read_only"
    ):
        raise ValueError("preopen_probe_changed")
    names = {n for u in plan["units"] for n in u["tasks"]}
    allowed = {"tushare_" + n for n in fund_intake.COLUMNS} | {"tushare_fund_nav"}
    if names != allowed:
        raise ValueError("intake_plan_changed")
    result = {}
    for key, group in [
        ("quotes", ("fund_daily", "fund_adjfactor")),
        ("shares", ("fund_share",)),
        ("nav", ()),
    ]:
        try:
            runtime_guard(now(), action)
            recover_pending(root / "intake" / key, group)
            if group:
                with snapshot() as q:
                    completed = all(has_data(q, k, cutoff) for k in group)
                    if completed and action == "repair":
                        from .verification import median_size, volume_floor

                        completed = all(
                            volume_floor(
                                single(
                                    q,
                                    f"select count(*) from tushare.{k} where trade_date=%s",
                                    (cutoff,),
                                ),
                                median_size(q, "tushare." + k, "trade_date", cutoff),
                            )
                            for k in group
                        )
                    if completed:
                        result[key] = {
                            "state": "existing_partition",
                            "requires_validation": True,
                        }
                        continue
                path = root / "intake" / key
                expected = fund_intake.preview(path, cutoff, group)
                runtime_guard(now(), action)
                verify_plan(plan)
                result[key] = fund_intake.apply(path, expected["plan"])
            else:
                path = root / "intake" / "nav"
                expected = nav.preview(path, cutoff)
                runtime_guard(now(), action)
                verify_plan(plan)
                if (
                    expected["issues"]["unstable"]
                    or expected["issues"]["stored_not_seen"]
                ):
                    raise ValueError("source_incomplete")
                if expected["insert_count"]:
                    res = nav.apply(path, expected["plan"])
                else:
                    res = dict(plan=expected["plan"], state="no_new_keys")
                result[key] = dict(**res, issues=expected["issues"])
        except Exception as exc:
            result[key] = dict(state="blocked", error=type(exc).__name__)
        finally:
            save(folder / "fund.json", result)
    from .exceptions import capture_halts

    try:
        runtime_guard(now(), action)
        result["halts"] = capture_halts(root, cutoff)
    except Exception as exc:
        result["halts"] = dict(state="blocked", error=type(exc).__name__)
    save(folder / "halts.json", result["halts"])
    return result


def production_receipts(day):
    home = Path.home() / ".alphahome" / "fund_pool_runs"
    for item in sorted(
        home.glob(day.strftime("%Y%m%d") + "_*" + "/result.json"), reverse=True
    ):
        try:
            data = read(item)
            if data["after"]["run_date"] == str(day):
                return dict(
                    run=item.parent.name,
                    status=data["status"],
                    day=data["after"]["cutoff"],
                    on_daily=data["after"]["on_daily_date"],
                    off=data["after"]["off_date"],
                )
        except (KeyError, OSError, ValueError):
            continue
    return dict(status="missing")


def report_page(report):
    esc = lambda s: html.escape(str(s))
    lines = []
    for key in LABELS:
        r = report["results"].get(key, {})
        status = r.get("status", "missing")
        good = status in SUCCESS
        title = "通过" if good else "阻断" if status == "blocked" else "待核"
        desc = ", ".join(r.get("failed", [])) or r.get("error", "")
        if good:
            desc = " · ".join(f"{k} {n:,}" for k, n in r.get("counts", {}).items())
        if r.get("halt_count") is not None:
            desc += f" · 停牌核对 {r['halt_count']} 只，未解释 {len(r.get('unexplained', []))} 只"
        if r.get("missing_count"):
            desc += f" · 待查 {r['missing_count']:,} 只"
        note = " · ".join(
            str(x)
            for x in [
                r.get("data_period"),
                r.get("last_verified") and "上期 " + str(r["last_verified"]),
            ]
            if x
        )
        lines.append(
            f"<tr><th>{esc(LABELS[key])}</th><td>{esc(r.get('period', '—'))}</td>"
            f'<td class="{"ok" if good else "fail"}">{title}</td><td>{esc(note or "—")}</td><td>{esc(desc)}</td></tr>'
        )
    quality = report.get("quality", {})
    appendix = []
    for key, r in report["results"].items():
        if r.get("release"):
            appendix.append(
                f"<li>{esc(LABELS[key])} <code>{esc(r['release'])}</code></li>"
            )
    gaps = []
    for key in ("nav", "shares", "index", "equity"):
        item = report["results"].get(key, {})
        pending = item.get("members") or []
        if pending:
            gaps.append(
                f"<details><summary>{esc(LABELS[key])} · {len(pending)} 项待核</summary><p>{esc('　'.join(pending))}</p></details>"
            )
    return f"""<!doctype html><html lang="zh"><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>AlphaDB · 研究可用性</title><style>
    body{{color:#17324b;background:#f4f7fa;font:15px/1.55 "Microsoft YaHei UI",sans-serif;margin:28px auto;max-width:1080px;padding:0 16px}}
    h1{{font-size:24px}} p{{color:#4b6170}}.ok{{color:#00644d}}.fail{{color:#a23d11}}
    table{{background:white;border-collapse:collapse;width:100%;min-width:680px}}
    td,th{{text-align:left;padding:10px;border-bottom:1px solid #deebef}}td:nth-child(3){{font-weight:700;min-width:3em}}
    td:last-child{{overflow-wrap:anywhere;max-width:330px}}thead{{background:#183e59;color:white}}
    </style><h1>AlphaDB · {esc(report["caption"])}</h1>
    <p>业务截止 {esc(report["cutoff"])}　核对完成 {esc(str(report["finished"])[:19])}　状态 {esc(report["status"])}</p>
    <p>专项检查 {quality.get("checks", 0)} 项　硬异常 {quality.get("hard_anomalies", 0)}　提醒 {quality.get("warnings", 0)}
    <br>基金池 {esc(report["pool"].get("status"))}　{esc(report["pool"].get("day", "09:05 单独启动"))}</p>
    <div style="overflow:auto"><table><thead><tr><th>数据组</th><th>查询截止</th><th>验收</th><th>实际期或上次通过</th><th>记录数或阻断原因</th></tr></thead>
    <tbody>{"".join(lines)}</tbody></table></div>
    {''.join(gaps)}
    <details><summary>查询版本与回执</summary><p>{esc(report.get("run",""))}</p><ul style="overflow-wrap:anywhere">{''.join(appendix)}</ul></details>
    <p>清晨缺项在 09:05 基金池专项和原有采集后，于 11:32 复验。披露滞后与定期开放只作排查线索，未核实的产品不视为已到。</p>
    <p>范围限于本次列出的投影。历史公开日重建不证明系统在当时已收到数据。宏观与海外按已接收版本展示，尚未发布的统计期不自动补值。未迁移的直接查询不获得版本保证。</p>
    <p>硬异常 {esc(", ".join(quality.get("hard_check_ids", [])) or "无")}　提醒 {esc(", ".join(quality.get("warning_check_ids", [])) or "无")}</p></html>"""


def verify_reporting(root, cutoff, folder, action, *, quality_fn=quality):
    try:
        findings = quality_fn(cutoff)
        save(folder / "quality.json", findings)
        summary = findings["summary"]
        if bool(summary.get("hard_anomalies")) != bool(summary["hard_check_ids"]):
            raise ValueError("missing_hard_check_details")
    except Exception as exc:
        summary = dict(
            checks=0,
            hard_anomalies=1,
            hard_check_ids=["audit_unavailable"],
            error=type(exc).__name__,
        )
    report = evaluate(
        root,
        cutoff,
        source=action,
        quality=summary,
        scheduled_on=now().date() if action in ("report", "settle") else None,
    )
    run = root / "runs" / report["run"]
    for name, item in report["results"].items():
        path = run / (name + ".json")
        if path.exists():
            details = read(path)["details"]
            period = (
                details.get("last")
                or details.get("common_day")
                or details.get("latest")
            )
            if name == "global":
                period = "各版独立"
            if period:
                item["data_period"] = str(period)
            if name in ("shares", "nav"):
                item["missing_count"] = details["missing_count"]
                item["members"] = [
                    f"{m['code']} {m['name'] or ''}（{m['reason']}）"
                    for m in details.get("triage", [])
                ] or details["missing"]
            if name == "index":
                item.update(missing_count=details["missing"], members=details["codes"])
            if name == "equity" and "halts" in details:
                halts = details["halts"]
                item.update(
                    halt_count=len(halts["missing"]),
                    members=halts["unexplained"],
                    unexplained=halts["unexplained"],
                )
    report["pool"] = (
        production_receipts(now().date())
        if action == "settle"
        else dict(status="09:05 独立计算")
    )
    try:
        with snapshot() as q:
            on_day = single(
                q, "select max(facts_as_of) from fund_pool_on.etf_usable_pool_batch"
            )
            off_day = single(
                q,
                "select max(snapshot_date) from fund_pool_off.pool_membership_current",
            )
        report["pool"].update(on_latest=str(on_day), off_latest=str(off_day))
        if action != "settle":
            report["pool"].update(day=f"场内 {on_day} / 场外 {off_day}")
        elif (
            on_day != cutoff
            or off_day != cutoff
            or report["pool"].get("day") != str(cutoff)
        ):
            report["pool"].update(status="cutoff_mismatch")
    except Exception as error:
        report["pool"].update(status="unverified", error=type(error).__name__)
    report["quality"] = summary
    report["caption"] = {
        "report": "开盘前可用性",
        "settle": "日间复验",
        "rehearsal": "隔离验收示例",
    }.get(action, "只读核验")
    report["status"] = receipt_status(report)
    if (
        action == "settle"
        and report["pool"]["status"] != "success"
        and report["status"] == "passed"
    ):
        report["status"] = "partial"
    report["finished"] = now()
    save(folder / "report.json", report)
    (folder / "index.html").write_text(report_page(report), encoding="utf8")
    return report


def monitor(root, day):
    path = root / "history" / day.isoformat() / "report.json"
    if not path.exists():
        return dict(health="missing")
    r = read(path)
    from .local import TZ

    captured = datetime.fromisoformat(r["finished"])
    if captured.tzinfo is None or captured.astimezone(TZ).date() != day:
        return dict(health="wrong_day")
    captured = captured.astimezone(TZ)
    return dict(
        health="on_time" if captured.time() <= time(8, 30) else "late",
        status=r["status"],
        finished=r["finished"],
        report=r["run"],
    )


def run(root, action, *, armed=False):
    root = Path(root)
    start = now()
    runtime_guard(start, action)
    if not armed:
        raise RuntimeError("explicit_schedule_required")
    day = start.date()
    folder = root / "attempts" / day.isoformat() / (action + "_" + uuid.uuid4().hex)
    lock_name = "fund_intake" if action in ("early", "repair") else action
    with exclusive(root / "locks" / lock_name):
        receipt = dict(
            started=start, action=action, state="running", attempt=folder.name
        )
        save(folder / "receipt.json", receipt)
        try:
            with snapshot() as q:
                cutoff, opened = previous_session(q, day)
            if not opened:
                receipt.update(state="closed", cutoff=cutoff)
            else:
                plan = resolve(SUPPORTED[action], cutoff, origin="windows")
                save(folder / "plan.json", plan)
                receipt.update(cutoff=cutoff, plan_hash=plan["plan_hash"])
                if action in ("early", "repair"):
                    result = write_early(root, cutoff, action, plan, folder)
                    receipt.update(
                        state=(
                            "partial"
                            if any(x["state"] == "blocked" for x in result.values())
                            else "completed"
                        ),
                        results=result,
                    )
                elif action == "heartbeat":
                    m = monitor(root, day)
                    receipt.update(
                        state="completed" if m["health"] == "on_time" else "alert",
                        monitor=m,
                    )
                else:
                    report = verify_reporting(root, cutoff, folder, action)
                    receipt.update(state=report["status"], run=report["run"])
                    dest = root / "history" / str(day) / (action + ".json")
                    if not dest.exists():
                        save(dest, report)
                    save(root / "last" / f"{action}.json", report)
                    (root / "last" / (action + ".html")).write_text(
                        report_page(report), encoding="utf8"
                    )
        except Exception as exc:
            receipt.update(state="error", error=type(exc).__name__)
        receipt["finished"] = now()
        save(folder / "receipt.json", receipt)
        save(root / "last" / ("task_" + action + ".json"), receipt)
        return receipt
