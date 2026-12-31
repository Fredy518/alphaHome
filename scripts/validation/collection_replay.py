"""Deterministic route rehearsal. Never import or call a live task adapter."""

import argparse
import asyncio
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

from alphahome.governance.collection import Runner
from alphahome.governance.local import TZ, fingerprint, read, save
from alphahome.overseas.registry import CADENCE


async def replay(data, folder):
    folder.mkdir(parents=True, exist_ok=False)
    day = date(2026, 12, 31)
    stamp = datetime(2026, 12, 31, 10, 0, tzinfo=TZ)
    ledger = {
        k: {"date": "2026-11-30", "run": "fixture", "sha": "fixture"} for k in CADENCE
    }
    runner = Runner(data, folder, "candidate-route-test", clock=lambda: stamp)
    records = []

    async def offline(job, period):
        records.append(job["id"])
        return {
            "status": "verified",
            "checked": True,
            "proof": fingerprint(["route_fixture", job["id"], period]),
        }

    for phase in (
        "early",
        "repair",
        "fund",
        "margin",
        "options",
        "macro",
        "scope",
        "settle",
    ):
        await runner.phase(phase, day, offline)
    stamp = stamp.replace(hour=17)
    await runner.phase("us", day, offline)
    await runner.phase("overseas", day, offline, ledger=ledger)
    poll = await runner.poll(offline)
    if not poll["ok"] or (await runner.poll(offline))["runs"]:
        raise ValueError("poll_or_idempotency")
    stamp = stamp.replace(hour=20)
    for phase in ("close", "financial"):
        await runner.phase(phase, day, offline)
    stamp = stamp.replace(hour=1) + timedelta(days=1)
    for phase in ("financial_extension", "pit", "views", "weekly"):
        await runner.phase(phase, day, offline)
    stamp = stamp.replace(hour=9) + timedelta(days=1)
    await runner.phase("weekend", stamp.date(), offline)
    history = runner.history()
    if (
        set(records) != set(runner.jobs)
        or len(records) != len(history)
        or not all(
            r["mode"] == "replay" and r["status"] == "verified"
            for r in history.values()
        )
    ):
        raise ValueError(
            "missing_or_duplicate_route:" + str(sorted(set(runner.jobs) - set(records)))
        )
    report = {
        "mode": "replay",
        "adapter": "fixture",
        "production_writes": False,
        "observation_credit": False,
        "baseline": data["baseline"],
        "dispatched": len(records),
        "phase_totals": dict(Counter(k.split("/")[0] for k in records)),
        "repeat_poll_calls": 0,
    }
    save(folder / "route-result.json", report)
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    print(asyncio.run(replay(read(a.baseline), a.out)))
