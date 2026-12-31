"""Read-only assessment for the unified collector.

No scheduler, credentials or promotion hooks. Count each business obligation
once even when it took several attempts. Recovery receipts are never a proxy
for the original finish time or a production run.
"""

from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

from .local import TZ, fingerprint, save
from .planning import configuration
from .dependencies import DependencyGraph
from ..common.tinysoft_schedule import automatic_window, prior_close, uses_tinysoft
from ..overseas.registry import CADENCE

HANDOFF = ("bound", "single_writer", "legacy_guard", "compared", "recovery")
SUCCESS = {"published", "verified", "unchanged", "reconciled"}
STATES = SUCCESS | {"failed", "committed_pending", "unknown", "blocked"}


def index(data):
    payload = {k: v for k, v in data.items() if k not in {"baseline", "summary"}}
    if data["baseline"] != fingerprint(payload) or data["config_hash"] != fingerprint(
        list(configuration())
    ):
        raise ValueError("inventory_drift")
    mapping = {o["id"]: o for o in data["obligations"]}
    if not mapping or len(mapping) != len(data["obligations"]):
        raise ValueError("duplicate_or_empty_branch")
    for job in mapping.values():
        if (
            uses_tinysoft(job.get("task", ""))
            and job.get("source_window") != "shanghai_morning"
        ):
            raise ValueError("tinysoft_schedule_drift")
    compute = [row for row in mapping.values() if row["role"] == "compute"]
    if compute:
        graph = DependencyGraph()
        if data.get("version") not in (2,3) or data.get("dependency_hash") != graph.digest:
            raise ValueError("dependency_inventory_drift")
        owners = {
            r["task"]: r["id"]
            for r in mapping.values()
            if r["phase"] in {"financial", "pit", "views", "weekly"}
        }
        for row in compute:
            if row["upstream_obligations"] != [
                owners[t] for t in graph.close_inputs(row["task"])
            ]:
                raise ValueError("dependency_edges_changed")
    if data.get("version") == 3:
        from .responsibility import check_owners
        check_owners(data)
    return mapping


def due_groups(ledger, day):
    """Match source group clocks and reject unverified or future watermarks."""
    due = {}
    for group, interval in CADENCE.items():
        stamp = ledger.get(group, {})
        if not stamp.get("run") or not stamp.get("sha"):
            raise ValueError(f"unverified_ledger:{group}")
        last = date.fromisoformat(stamp["date"])
        if last > day:
            raise ValueError(f"future_ledger:{group}")
        deadline = last + timedelta(days=interval)
        due[group] = dict(next_check=str(deadline), due=deadline <= day)
    return due


def preview(data, phase, day, *, ledger=None):
    """Return a bound request. A preview never implies approval to run it."""
    mapping = index(data)
    selected_phase = "financial" if phase == "financial_extension" else phase
    jobs = [o for o in mapping.values() if o["phase"] == selected_phase]
    if selected_phase == "financial":
        jobs = [
            o
            for o in jobs
            if (o["trigger"] == "next_morning_previous_close")
            == (phase == "financial_extension")
        ]
    if not jobs:
        raise ValueError("unknown_phase")
    if type(day) is not date:
        raise ValueError("invalid_date")
    checks = {}
    if phase == "overseas":
        checks = due_groups(ledger or {}, day)
        jobs = [o for o in jobs if checks[o["task"].split(".")[1]]["due"]]
    if phase == "weekend" and day.weekday() < 5:
        jobs = []
    result = dict(
        baseline=data["baseline"],
        phase=phase,
        day=str(day),
        **(
            {"run_date": str(day + timedelta(days=1)), "smart_cutoff": str(day)}
            if phase == "financial_extension"
            else {}
        ),
        obligations=jobs,
        groups=checks,
        gaps=data["gaps"],
        preview_only=True,
    )
    return dict(result, plan_hash=fingerprint(result))


def _instant(stamp):
    result = datetime.fromisoformat(stamp)
    if result.tzinfo is None:
        raise ValueError("ambiguous_timestamp")
    return result.astimezone(TZ)


def _date(value):
    return date.fromisoformat(value)


def assess(data, records, as_of):
    """A frozen schedule supplies expectations independently of success receipts.

    Each expected row has id, business_date, due_at and deadline. Use the
    first real attempt for punctuality and the last for current eligibility.
    A not-due branch needs matching isolated evidence, never fake runs.
    """
    jobs = index(data)
    if records["baseline"] != data["baseline"] or not records.get("deployment"):
        raise ValueError("unbound_evidence")
    release = _date(records["release_day"]) if records.get("release_day") else None
    if release and release > as_of:
        raise ValueError("future_release")
    binding = records["deployment"]
    expected, attempts, replay, live = {}, defaultdict(dict), {}, set()
    for row in records["calendar"]:
        key = (row["id"], _date(row["business_date"]))
        due, deadline = _instant(row["due_at"]), _instant(row["deadline"])
        if (
            key[0] not in jobs
            or key in expected
            or due > deadline
            or key[1] > due.date()
        ):
            raise ValueError("invalid_schedule")
        expected[key] = due, deadline
        job = jobs[key[0]]
        if job.get("source_window") == "shanghai_morning":
            if not automatic_window(due):
                raise ValueError("outside_tinysoft_window")
            if (
                job["trigger"] == "next_morning_previous_close"
                and prior_close(due) != key[1]
            ):
                raise ValueError("wrong_tinysoft_business_day")
    for item in records["runs"]:
        name = item["id"]
        if (
            name not in jobs
            or item["deployment"] != binding
            or not item.get("evidence")
            or item["status"] not in STATES
        ):
            raise ValueError("unbound_receipt")
        finished = _instant(item["finished_at"])
        if finished.date() > as_of:
            raise ValueError("future_receipt")
        if item["mode"] == "replay":
            if (
                name in replay
                and finished == replay[name][0]
                and item["status"] != replay[name][1]
            ):
                raise ValueError("conflicting_replay")
            if name not in replay or finished > replay[name][0]:
                replay[name] = finished, item["status"]
            continue
        key = (name, _date(item["business_date"]))
        if item["mode"] != "production" or key not in expected:
            raise ValueError("unplanned_receipt")
        if finished < expected[key][0]:
            raise ValueError("early_receipt")
        if finished in attempts[key] and attempts[key][finished] != item:
            raise ValueError("conflicting_attempt")
        attempts[key][finished] = item

    # A later retry of a parent invalidates an older child receipt. The child
    # needs its own recheck. Replay evidence is never in attempts.
    def blockers(key, finished, path=()):
        if key in path:
            raise ValueError("dependency_cycle")
        missing = set()
        for parent in jobs[key[0]].get("upstream_obligations", ()):
            upstream = (parent, key[1])
            events = attempts.get(upstream, {})
            if not events:
                missing.add(parent)
                continue
            latest = max(events)
            if latest > finished or events[latest]["status"] not in SUCCESS:
                missing.add(parent)
            else:
                missing.update(blockers(upstream, latest, (*path, key)))
        return sorted(missing)

    branches, issues = [], []
    due_count = passed = punctual = 0
    results = []
    for key, (due, deadline) in sorted(expected.items()):
        if due.date() > as_of:
            continue
        due_count += 1
        events = attempts[key]
        first, last = min(events, default=None), max(events, default=None)
        results.append(
            dict(
                id=key[0],
                business_date=str(key[1]),
                deadline=deadline.isoformat(),
                first_finished=first.isoformat() if first else None,
                first_status=events[first]["status"] if first else "missing",
                last_finished=last.isoformat() if last else None,
                status=events[last]["status"] if last else "missing",
                attempts=len(events),
                receipts=[events[s]["evidence"] for s in sorted(events)],
            )
        )
        blocked = (
            blockers(key, last) if events and events[last]["status"] in SUCCESS else []
        )
        if blocked:
            results[-1].update(
                reported_status=events[last]["status"],
                status="blocked",
                blocked_by=blocked,
            )
        if events and events[last]["status"] in SUCCESS and not blocked:
            passed += 1
            live.add(key[0])
            punctual += int(
                first <= deadline
                and events[first]["status"] in SUCCESS
                and not blockers(key, first)
            )
        else:
            issues.append(
                dict(
                    id=key[0],
                    business_date=str(key[1]),
                    status=results[-1]["status"],
                )
            )
    bound = records["bindings"]
    if set(bound) - jobs.keys():
        raise ValueError("unknown_binding")
    # The absence of any scheduled row is not evidence that nothing was due.
    exemptions = records.get("not_due", {})
    scheduled = {key[0] for key, (due, _) in expected.items() if due.date() <= as_of}
    if set(exemptions) - jobs.keys() or scheduled.intersection(exemptions):
        raise ValueError("invalid_exemption")
    by_role = {"intake": [0, 0], "downstream": [0, 0]}
    for name, job in jobs.items():
        evidence = bound.get(name, {})
        missing = [x for x in HANDOFF if evidence.get(x) is not True]
        if not evidence.get("evidence") or evidence.get("deployment") != binding:
            missing.append("binding_proof")
        role = "downstream" if job["role"] == "compute" else "intake"
        by_role[role][1] += 1
        by_role[role][0] += int(not missing)
        if name not in scheduled:
            reason = exemptions.get(name, {})
            until = reason.get("next_check")
            if (
                not reason.get("evidence")
                or not until
                or _date(until) <= as_of
                or reason.get("reason") not in {"not_due", "condition_absent"}
            ):
                issues.append(dict(id=name, status="unaccounted_schedule"))
        proof = (
            "production"
            if name in live
            else "replay"
            if name in replay and replay[name][1] in SUCCESS
            else "none"
        )
        branches.append(dict(id=name, missing=missing, proof=proof))
    complete = (
        bool(expected)
        and due_count > 0
        and not issues
        and not data["gaps"]
        and all(not b["missing"] and b["proof"] != "none" for b in branches)
    )
    horizon = release + timedelta(days=35) if release else None
    return dict(
        as_of=str(as_of),
        baseline=data["baseline"],
        deployment=binding,
        coverage=by_role,
        gaps=data["gaps"],
        due=due_count,
        passed=passed,
        first_on_time=punctual,
        outcomes=results,
        due_rate=passed / due_count if due_count else None,
        issues=issues,
        branches=branches,
        evidence_complete=complete,
        report_day=str(horizon) if horizon else None,
        report_due=bool(horizon and as_of >= horizon),
        days_after_deadline=max(0, (as_of - horizon).days) if horizon else None,
        pending_natural_run=[b["id"] for b in branches if b["proof"] != "production"],
        next_checks=exemptions,
    )


def report(data, records, day, directory):
    """Keep first D+35 report immutable. Rechecks get separate content IDs."""
    result = assess(data, records, day)
    root = Path(directory) / fingerprint(
        [data["baseline"], records["deployment"], records.get("release_day")]
    )
    save(root / "history" / (fingerprint(result) + ".json"), result)
    if result["report_due"]:
        import os

        try:
            os.link(
                root / "history" / (fingerprint(result) + ".json"), root / "day35.json"
            )
        except FileExistsError:
            pass
    save(root / "latest.json", result)
    return result
