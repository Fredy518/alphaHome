"""Materialize the complete release register and its evidence gaps. No scheduling side effects."""

from __future__ import annotations
from collections import Counter, defaultdict
from pathlib import Path
from datetime import timedelta
from .local import read, save, fingerprint, now
from .planning import configuration, validate
from .vault import load_release


def policy(name, spec, assignment):
    if spec["cadence"] == "manual_only":
        return "manual_only", "按需核验，禁止自动扩展"
    if name == "fred_macro_ted":
        return "history_review", "保留现有历史，核对停更及替代序列"
    if name.startswith(("excel_", "wind_")):
        return "licensed_or_file", "权限或输入文件就绪后人工复核"
    if assignment:
        return assignment, "执行前核对排程、覆盖和版本回执"
    if spec["kind"] in ("pit", "feature", "factor"):
        return "dependent", "验证依赖与检查点后按需重算"
    if spec["cadence"] == "non_workday":
        return "low_frequency", "核对最近两个应到周期，按计划评估"
    if any(
        term in name
        for term in (
            "macro_",
            "_monthly",
            "_release",
            "_vintage",
            "_annual",
            "_calendar",
        )
    ):
        return "release_calendar", "核对披露日及修订版本"
    if name.startswith("tinysoft_"):
        return "vendor_review", "核对供应商额度、单位和授权"
    return "daily_review", "确认日历和实际到数时间后纳入自动排程"


def lifecycle(evidence, catalog, out, prior=None):
    from scripts.validation.operating_inventory import write

    evidence, catalog, out = map(Path, (evidence, catalog, out))
    cfg, reg = configuration()
    assignment = validate(cfg, reg)
    out.mkdir(parents=True, exist_ok=True)
    assets = read(evidence / "assets.json")
    payload = read(catalog / "catalog.json")
    source = {t["name"]: t for t in read(evidence / "fetch_evidence.json")}
    producers = defaultdict(list)
    logs = read(evidence / "activity.json")
    control = {t["name"]: t for t in read(evidence / "schedule_owners.json")}
    target_evidence = {}
    tasks = []
    for name, spec in reg.items():
        target = spec["target"]
        sec, reason = policy(name, spec, assignment.get(name))
        producers[target].append(name)
        t = control[name]
        status = source.get(name, {})
        if target not in assets:
            action = "缺少对象"
        elif t["temporary"] and not t["writers"]:
            action = "观察期只核对，退出后检查责任交接"
        elif t["writers"]:
            action = "保留现有专项，核对业务回执"
        elif sec == "manual_only":
            action = "禁止常规调度"
        else:
            action = "待核生产范围"
        event_dates = {
            str(e["end"])
            for e in logs["pit"]
            if e["task"] == name and e["status"] == "success"
        }
        event_dates.update(
            str(e["date"])
            for e in logs["factor"]
            if e["task"] == name and e["status"] == "success" and e["current"]
        )
        event_dates.update(
            str(e["end"]) for e in logs["features"] if e["name"] in (name, target)
        )
        row = dict(
            name=name,
            kind=spec["kind"],
            target=target,
            policy=sec,
            reason=reason,
            action=action,
            writer=" | ".join(t["writers"]),
            observed=t["temporary"],
            future_owner=assignment.get(name, "待核"),
            proof=status.get("evidence", "领域回执"),
            successful_periods=len(event_dates),
            latest=max(event_dates, default=""),
            available_rows=status.get("source_rows"),
            last_store=status.get("timestamp") or "",
            baseline_signature=assets.get(target, {}).get("signature", ""),
            status="待核" if target not in assets else "已登记",
        )
        if spec["kind"] == "fetch":
            target_evidence[target] = status.get("evidence")
        tasks.append(row)
    objects = []
    for obj in sorted(assets):
        info = assets[obj]
        cat = info["classification"]
        owner = " | ".join(producers.get(obj) or info["responsibility"])
        if not owner:
            owner = {
                "archive_candidate": "归档范围待核",
                "excluded_infrastructure": "排除基础设施",
                "sequence": "对象依赖",
                "unregistered_review": "待核生产者",
            }.get(cat, "待核")
        objects.append(
            dict(
                object=obj,
                category=cat,
                owner=owner,
                signature=info["signature"],
                parent=" | ".join(info["parents"]),
                evidence=target_evidence.get(obj, ""),
                next_review="仅元数据"
                if cat in ("excluded_infrastructure", "sequence")
                else "按定义变更及月度复核",
            )
        )
    products = defaultdict(list)
    for t in payload["extensions"]:
        products[(t["group"], t["product"])].append(t)
    extensions = []
    for (group, product), items in sorted(products.items()):
        extensions.append(
            dict(
                group=group,
                product=product,
                sections=len(items),
                rows=sum(int(r["rows"]) for r in items),
                policy="仅个人非商业"
                if group in ("jkp", "jst")
                else "固定样本"
                if group == "teaching"
                else "到期检查",
                dates=" | ".join(sorted(set(x["to"] for x in items if x["to"]))[-3:]),
            )
        )
    current = {r["object"]: r["signature"] for r in objects}
    delta = {}
    if prior:
        previous = read(Path(prior) / "signatures.json")
        delta = dict(
            missing=sorted(previous.keys() - current.keys()),
            new=sorted(current.keys() - previous.keys()),
            changed=sorted(
                k for k in previous.keys() & current.keys() if previous[k] != current[k]
            ),
        )
    summary = dict(
        as_of=read(evidence / "coverage.json")["date"],
        tasks=len(tasks),
        objects=len(objects),
        registered_targets=len(producers),
        unresolved_owner=[x["object"] for x in objects if x["owner"] == "待核生产者"],
        ownership=Counter(x["action"] for x in tasks),
        policies=Counter(x["policy"] for x in tasks),
        category=Counter(x["category"] for x in objects),
        overseas_products=len(extensions),
        sections=sum(r["sections"] for r in extensions),
        drift=delta,
        scope="registration_only",
        definition_hash=fingerprint([cfg, reg]),
    )
    assert len(tasks) == len(payload["tasks"]) and len(objects) == len(
        payload["objects"]
    )
    for name, data in [
        ("objects", objects),
        ("assignments", tasks),
        ("editions", extensions),
    ]:
        write(out / (name + ".csv"), data)
    save(out / "signatures.json", current)
    save(out / "summary.json", summary)
    return summary


def observation(root, days, end):
    """Only independently evidenced, punctual sessions count. Holidays never stand in for trading days."""
    root = Path(root)
    sessions = []
    for day in sorted(set(days)):
        if day > end:
            continue
        history = root / "history" / str(day)
        row = {"day": day, "on_time": False, "qualifies": False, "reason": "missing"}
        if not (history / "report.json").is_file():
            sessions.append(row)
            continue
        from .morning import monitor, receipt_status

        try:
            report = read(history / "report.json")
            result = monitor(root, day)
            marker = [
                read(f)
                for f in (root / "attempts" / str(day)).glob("report_*/receipt.json")
            ]
            receipt_ok = any(
                e.get("run") == report["run"]
                and e.get("state") == "passed"
                and e.get("action") == "report"
                for e in marker
            )
            ready = report.get("quality", {})
            ok = (
                receipt_status(report) == "passed"
                and result["health"] == "on_time"
                and receipt_ok
                and report.get("origin") == "report"
                and ready.get("checks", 0) > 0
                and ready.get("hard_anomalies") == 0
            )
            if ok:
                for key, v in report["results"].items():
                    rec = load_release(
                        root / "vault",
                        key,
                        business_date=v["period"],
                        release=v["release"],
                    )
                    if rec["version"] != v["version"]:
                        raise ValueError("wrong_version")
            row.update(
                on_time=result["health"] == "on_time",
                qualifies=ok,
                reason="verified" if ok else result["health"] + "/" + result["status"],
                blocked=sorted(
                    k
                    for k, v in report["results"].items()
                    if v["status"] not in ("published", "unchanged")
                ),
            )
        except (ValueError, KeyError, TypeError, OSError, LookupError):
            row["reason"] = "receipt_not_verified"
        sessions.append(row)
    streak = 0
    for r in sessions:
        streak = streak + 1 if r["qualifies"] else 0
    weekends = []
    if sessions:
        for delta in range((end - sessions[0]["day"]).days):
            d = sessions[0]["day"] + timedelta(days=delta)
            if d.weekday() != 5:
                continue
            pair = (d, d + timedelta(days=1))
            if all(
                any(
                    read(f).get("state") == "closed"
                    and read(f).get("action") == "heartbeat"
                    for f in (root / "attempts" / str(dt)).glob(
                        "heartbeat_*/receipt.json"
                    )
                )
                for dt in pair
            ):
                weekends.append(str(d))
    return dict(
        sessions=sessions,
        verified_streak=streak,
        weekends=weekends,
        morning_window_complete=bool(streak >= 5 and weekends),
        requires_weekly_checks=True,
    )


def observe_days(root, start, end):
    from .local import snapshot

    if end > now().date() or start > end or (end - start).days > 366:
        raise ValueError("observation_bounds")
    with snapshot() as q:
        q.execute(
            """select cal_date,is_open from rawdata.others_calendar
           where exchange='SSE' and cal_date between %s and %s order by 1""",
            (start, end),
        )
        rows = q.fetchall()
    if len(rows) != (end - start).days + 1 or any(
        flag not in (0, 1) or d != start + timedelta(days=i)
        for i, (d, flag) in enumerate(rows)
    ):
        raise ValueError("missing_calendar")
    result = observation(root, [d for d, f in rows if f], end)
    result.update(start=start, end=end)
    save(Path(root) / "observations" / (str(start) + "_" + str(end) + ".json"), result)
    return result
