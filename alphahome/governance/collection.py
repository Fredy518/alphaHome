"""Time-aware collection plans and a shared, restartable execution journal.

The scheduler selects *when* to check a source. A receipt never changes which
period a request meant. The close of an exchange and the end of a civil day
are deliberately different clocks.
"""

import asyncio
from contextlib import contextmanager
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from ..common.tinysoft_schedule import automatic_window, prior_close
from .handover import STATES, SUCCESS, index, preview
from .local import TZ, fingerprint, now, read, save

NY = ZoneInfo("America/New_York")
ONE = timedelta(days=1)


def xnys(day):
    from ..fetchers.sources.massive.massive_task import MassiveTask

    days = MassiveTask.sessions(day - 15 * ONE, day)
    if not days:
        raise ValueError("missing_xnys_sessions")
    return days[-1]


def cutoff(clock, stamp, session=xnys):
    day = stamp.astimezone(TZ).date()
    if clock == "xnys":
        return session(day - ONE)
    if clock == "ny_midnight":
        return session(stamp.astimezone(NY).date() - ONE)
    if clock == "utc_day":
        return stamp.astimezone(UTC).date() - ONE
    if clock == "previous_month":
        return day.replace(day=1) - ONE
    if clock == "snapshot":
        return day
    if clock == "previous_day":
        return day - ONE
    raise ValueError("unknown_source_clock")


def schedule(data, stamp, history=None, *, session=xnys):
    """Shanghai poll, independent of the SSE calendar. Catch up missed polls."""
    if stamp.tzinfo is None or data.get("version") != 3 or data["gaps"]:
        raise ValueError("unverified_schedule")
    jobs = index(data)
    stamp = stamp.astimezone(TZ)
    today = stamp.date()
    history = history or {}
    clocks, due, held = {}, [], {}
    for key, job in jobs.items():
        if "schedule" not in job:
            continue
        rule = job["schedule"]
        trigger = datetime.combine(today, time.fromisoformat(rule["start"]), TZ)
        last = history.get(key)
        if last:
            prev = datetime.fromisoformat(last["finished_at"])
            if prev.tzinfo is None or prev > stamp or last["id"] != key:
                raise ValueError("invalid_watermark")
            if last["status"] in SUCCESS:
                trigger = max(
                    trigger,
                    datetime.combine(
                        prev.astimezone(TZ).date() + timedelta(days=rule["days"]),
                        trigger.time(),
                        TZ,
                    ),
                )
            elif last.get("error") == "provider_denied":
                held[key] = "provider_denied"
                continue
            elif last["status"] in ("unknown", "committed_pending", "running"):
                held[key] = "check_commit"
                continue
            elif last["status"] not in STATES:
                raise ValueError("invalid_status")
            elif prev.astimezone(TZ).date() == today:
                if last["attempt"] >= 2:
                    held[key] = "daily_attempt_limit"
                    continue
                trigger = max(trigger, prev.astimezone(TZ) + timedelta(minutes=45))
        if stamp < trigger:
            held[key] = trigger.isoformat()
            continue
        clock = rule["clock"]
        if clock not in clocks:
            try:
                clocks[clock] = cutoff(clock, trigger, session)
            except (ImportError, ValueError, RuntimeError, LookupError):
                clocks[clock] = None
        if not clocks[clock]:
            held[key] = "missing_calendar"
            continue
        due.append(
            {
                "id": key,
                "business_date": str(clocks[clock]),
                "due_at": trigger.isoformat(),
                "check_date": str(today),
                "clock": clock,
            }
        )
    return {
        "day": str(today),
        "baseline": data["baseline"],
        "due": sorted(due, key=lambda r: (r["due_at"], r["id"])),
        "held": held,
    }


@contextmanager
def exclusive(root):
    """An OS lock is released even if the runner crashes."""
    import os

    root.mkdir(parents=True, exist_ok=True)
    with (root / "runner.lock").open("a+b") as f:
        if not f.tell():
            f.write(b"0")
            f.flush()
        f.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            raise RuntimeError("collection_already_running") from e
        yield


def terminal(result):
    """Only write non-sensitive structured evidence, never vendor error messages."""
    if not isinstance(result, dict) or result.get("status") not in STATES:
        return {"status": "unknown", "error": "invalid_receipt"}
    state = result["status"]
    if state in SUCCESS and (
        result.get("checked") is not True or not result.get("proof")
    ):
        return {"status": "committed_pending", "error": "unverified_commit"}
    allowed = (
        "status",
        "proof",
        "rows",
        "latest",
        "missing",
        "stale",
        "error",
        "checked",
        "http_status",
        "delivery_digest",
    )
    return {k: result[k] for k in allowed if k in result}


class Runner:
    """One branch registry for specialist adapters and the incremental factory.

    Pass the approved phase from a specialist controller, or use poll() for the
    new global sources. Never turn a whole phase into a generic SMART batch.
    """

    def __init__(self, data, root, deployment, *, mode="replay", clock=now):
        if (
            mode not in ("replay", "production")
            or not deployment
            or data["gaps"]
            or data.get("version") != 3
        ):
            raise ValueError("unverified_deployment")
        self.jobs = index(data)
        self.data, self.mode, self.clock = data, mode, clock
        self.binding = {
            "baseline": data["baseline"],
            "deployment": deployment,
            "mode": mode,
        }
        self.root = Path(root) / mode

    def history(self):
        path = self.root / "latest.json"
        if not path.exists():
            if (self.root / "attempts").exists():
                raise RuntimeError("journal_missing")
            return {}
        envelope = read(path)
        if (
            envelope["binding"] != self.binding
            or fingerprint(envelope["jobs"]) != envelope["sha"]
        ):
            raise ValueError("journal_drift")
        return envelope["jobs"]

    def persist(self, jobs):
        save(
            self.root / "latest.json",
            {"binding": self.binding, "jobs": jobs, "sha": fingerprint(jobs)},
        )

    def stamp(self):
        stamp = self.clock()
        if stamp.tzinfo is None:
            raise ValueError("timezone_required")
        return stamp.astimezone(TZ)

    def eligible(self, key, business, history, child_time=None):
        """Invalidate stale descendants when their dependencies were retried."""
        row = history.get(key)
        if (
            not row
            or row["business_date"] != business
            or row["status"] not in SUCCESS
            or (child_time and row["finished_at"] > child_time)
        ):
            return False
        return all(
            self.eligible(p, business, history, row["finished_at"])
            for p in self.jobs[key].get("upstream_obligations", ())
        )

    async def _apply(self, requests, history, adapter):
        out = []
        for request in requests:
            key = request["id"]
            job = self.jobs[key]
            business = request["business_date"]
            start = self.stamp()
            if request["check_date"] != str(start.date()):
                raise ValueError("expired_plan")
            if job.get("source_window") and (
                not automatic_window(start)
                or (
                    job["trigger"] == "next_morning_previous_close"
                    and str(prior_close(start)) != business
                )
            ):
                out.append({"id": key, "status": "blocked", "error": "source_window"})
                continue
            prev = history.get(key)
            if prev and prev["status"] in {"unknown", "running", "committed_pending"}:
                out.append({"id": key, "status": "blocked", "error": "check_commit"})
                continue
            parents = job.get("upstream_obligations", [])
            if not all(self.eligible(p, business, history) for p in parents):
                out.append({"id": key, "status": "blocked", "error": "upstream"})
                continue
            same = (
                prev
                and prev["check_date"] == request["check_date"]
                and prev["business_date"] == business
            )
            if (
                same
                and prev["status"] in SUCCESS
                and all(
                    history[p]["finished_at"] <= prev["finished_at"] for p in parents
                )
            ):
                continue
            attempt = prev["attempt"] + 1 if same else 1
            if (
                same
                and prev["status"] not in SUCCESS
                and (
                    attempt > 2
                    or start
                    < datetime.fromisoformat(prev["finished_at"])
                    + timedelta(minutes=45)
                )
            ):
                out.append({"id": key, "status": "blocked", "error": "retry_window"})
                continue
            record = dict(
                **self.binding,
                **request,
                attempt=attempt,
                started_at=start.isoformat(),
                status="running",
                finished_at=start.isoformat(),
            )
            history[key] = record
            self.persist(history)
            stem = fingerprint(record)
            save(self.root / "attempts" / (stem + ".start.json"), record)
            try:
                result = terminal(
                    await asyncio.wait_for(
                        adapter(job, date.fromisoformat(business)), timeout=1800
                    )
                )
            except Exception as exc:  # noqa: BLE001 - isolate provider errors, commit may have occurred
                result = {"status": "unknown", "error": type(exc).__name__}
            row = dict(
                record, **result, finished_at=self.stamp().isoformat(), evidence=stem
            )
            save(self.root / "attempts" / (stem + ".json"), row)
            history[key] = row
            self.persist(history)
            out.append(row)
        return out

    async def poll(self, adapter, *, session=xnys):
        with exclusive(self.root):
            current = self.history()
            plan = schedule(self.data, self.stamp(), current, session=session)
            rows = await self._apply(plan["due"], current, adapter)
            issues = {
                k: v
                for k, v in plan["held"].items()
                if v
                in (
                    "check_commit",
                    "missing_calendar",
                    "daily_attempt_limit",
                    "provider_denied",
                )
            }
            for key, row in current.items():
                if "schedule" in self.jobs[key] and row["status"] not in SUCCESS:
                    issues[key] = row["status"]
            return dict(
                **self.binding,
                plan=plan,
                runs=rows,
                issues=issues,
                ok=not issues and all(r["status"] in SUCCESS for r in rows),
            )

    async def phase(self, phase, day, adapter, *, ledger=None):
        """Specialists own their original eligibility, transactions and post-checks."""
        with exclusive(self.root):
            stamp = self.stamp()
            if day > stamp.date() or phase.startswith("world_"):
                raise ValueError("invalid_phase_or_date")
            plan = preview(self.data, phase, day, ledger=ledger)
            requests = [
                {
                    "id": j["id"],
                    "business_date": str(day),
                    "check_date": str(stamp.date()),
                }
                for j in plan["obligations"]
            ]
            return await self._apply(requests, self.history(), adapter)
