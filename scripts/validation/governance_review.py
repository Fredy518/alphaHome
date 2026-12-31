"""Local read-only monthly review of the frozen registry against current activity and objects."""

from __future__ import annotations

from collections import Counter
import argparse
from pathlib import Path
import shutil
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from alphahome.governance.inventory import capture
from alphahome.governance.coverage import scan
from alphahome.governance.local import fingerprint, now, read, records, save, snapshot
from alphahome.governance.nav import identity
from alphahome.governance.planning import configuration, validate
from alphahome.governance.quality_review import export_coverage, sample_numeric
from alphahome.governance.vault import exclusive
from scripts.validation.operating_inventory import inventory_windows, write


def classify(task, assignment, found, receipt, dependency):
    from alphahome.governance.lifecycle import policy
    from alphahome.governance.planning import identifiers

    name = identifiers(task["name"])
    kind, condition = policy(
        name, dict(kind=task["kind"], cadence=task["gui"]), assignment
    )
    if not found:
        return 0, kind, "缺少目标", "核对迁移和真实写入目标"
    if kind == "manual_only":
        return 4, kind, "按需", "用户指定范围后核对授权、样本和费用"
    if kind in ("licensed_or_file", "vendor_review"):
        return 4, kind, "受限待核", condition
    if kind == "history_review":
        return 5, kind, "冻结待核", condition
    if task["temporary"]:
        return 1, kind, "保留观察任务", "退出后确认责任交接并核对同范围排程"
    if task["writers"]:
        return 1, kind, "已配置，核对终态", "分别核对启动、完整性、版本及下游回执"
    if assignment in ("macro", "rates"):
        return 1, kind, "待准入", "双次来源核验和联动回退通过后才登记"
    if kind in ("low_frequency", "release_calendar", "kenfrench"):
        return 3, kind, "按披露周期待核", condition
    if kind == "dependent":
        return 2, kind, "重算条件待核", "核对上游、最新检查点与重算代价"
    if not receipt:
        return (
            1 if dependency else 2,
            kind,
            "缺少终态证据",
            "先查授权与运行入口，不据此直接补数",
        )
    return 2, kind, "频率与责任待核", condition


def target_state(job):
    return (job["action"], job["trigger"], job["state"] == "Disabled", job["mode"])


def run(config):
    base = Path(config["base"])
    logs = Path(config["logs"])
    out = Path(config["out"])
    now_at = now()
    folder = out / now_at.strftime("%Y-%m") / now_at.strftime("%Y%m%d_%H%M%S%f")
    prior = read(base / "coverage.json")
    sources = read(base / "assets.json")
    csv_path = base / "inventory" / "tasks.csv"
    tasks = records(csv_path)
    cfg, registry = configuration()
    assignment = validate(cfg, registry)
    if (
        config["registry"] != fingerprint([cfg, registry])
        or fingerprint(tasks) != config["tasks"]
    ):
        raise ValueError("review_baseline_changed")
    with snapshot() as q:
        if identity(q) != config["target"]:
            raise ValueError("wrong_database")
    folder.mkdir(parents=True)
    inv = folder / "inventory"
    inv.mkdir()
    shutil.copyfile(csv_path, inv / "tasks.csv")
    jobs = inventory_windows()
    write(inv / "schedule.csv", jobs)
    old = {
        s["task"]: target_state(s) for s in records(base / "inventory" / "schedule.csv")
    }
    current = {s["task"]: target_state(s) for s in jobs}
    # Compare action, trigger, disabled state and logon mode, not changing last-run codes.
    drift = sorted(
        k for k in old.keys() | current.keys() if old.get(k) != current.get(k)
    )
    captured = capture(folder)
    summary = scan(folder, logs)
    previous = read(folder / "activity.json")
    fetched = {row["name"]: row for row in read(folder / "fetch_evidence.json")}
    assets = read(folder / "assets.json")
    owners = {r["name"]: r for r in read(folder / "schedule_owners.json")}
    references = Counter(parent for a in assets.values() for parent in a["parents"])
    reviews = []
    for name, task in owners.items():
        target = task["target"]
        spec = registry[name]
        ev = fetched.get(name, {})
        if spec["target"] != target:
            raise ValueError("wrong_registry")
        event_count = ev.get("receipt_count", 0)
        priority, category, status, follow = classify(
            {**task, "gui": task["cadence"]},
            assignment.get(name),
            target in assets,
            event_count,
            references[target],
        )
        history = previous["previous"].get(name, [])[:2]
        reviews.append(
            dict(
                priority=priority,
                task=name,
                object=target,
                category=category,
                state=status,
                next_check=follow,
                writer=" | ".join(task["writers"]),
                registration=assignment.get(name)
                or spec["kind"] + "." + target.split(".")[0],
                dependents=references[target],
                last_two_recorded=history,
                terminal_receipts=event_count,
                evidence=ev.get("evidence", "领域回执单列"),
                time=ev.get("timestamp"),
                latest_business=ev.get("date_ranges"),
                accepted_by_this_scan=False,
            )
        )
    reviews.sort(key=lambda r: (r["priority"], -r["dependents"], r["task"]))
    if len(reviews) != len(registry):
        raise ValueError("missing_task")
    write(folder / "review.csv", reviews)
    dimensions = []
    for name in sorted(assets.keys() | sources.keys()):
        info = assets.get(name, {})
        old_info = sources.get(name, {})
        state = (
            "新增"
            if not old_info
            else (
                "缺失"
                if not info
                else (
                    "结构变化"
                    if info["signature"] != old_info["signature"]
                    else "无结构变化"
                )
            )
        )
        dimensions.append(
            dict(
                object=name,
                state=state,
                classification=info.get("classification", "待核"),
                owner=" | ".join(info.get("responsibility", [])) or "仅登记例外",
                dependents=references[name],
                growth_bytes=info.get("bytes", 0) - old_info.get("bytes", 0),
            )
        )
    write(folder / "objects.csv", dimensions)
    quality = export_coverage(folder, assets, registry)
    with snapshot(timeout=2) as q:
        if identity(q) != config["target"]:
            raise ValueError("wrong_database")
        quality["sample"] = sample_numeric(q, folder, assets, int(now_at.strftime("%Y%m")))
    details = dict(
        checked=now(),
        quality=quality,
        baseline=prior["date"],
        targets=captured["object_count"],
        size=captured["bytes"],
        growth=captured["bytes"] - prior["bytes"],
        structure=Counter(r["state"] for r in dimensions),
        tasks=len(reviews),
        groups=Counter(r["state"] for r in reviews),
        priority=Counter(r["priority"] for r in reviews),
        receipts=summary["by_evidence"],
        changes=drift,
        unknown_actions=[j["task"] for j in jobs if not j["matched"]],
        evidence=str(folder),
        scope="read_only_registry_review_not_business_acceptance",
    )
    save(folder / "review.json", details)
    save(out / "latest.json", details)
    save(out / now_at.strftime("%Y-%m") / "completed.json", details)
    return details


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--digest", required=True)
    args = p.parse_args()
    config = read(args.config)
    if fingerprint(config) != args.digest or any(
        not Path(config[k]).is_absolute() or Path(config[k]).drive.startswith("\\\\")
        for k in ("out", "base", "logs")
    ):
        return 1
    out = Path(config["out"])
    try:
        with exclusive(out / "locks"):
            if not (out / now().strftime("%Y-%m") / "completed.json").exists():
                run(config)
        return 0
    except Exception as exc:
        save(
            out / "errors" / (now().strftime("%Y%m%dT%H%M%S%f") + ".json"),
            dict(at=now(), error=type(exc).__name__),
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
