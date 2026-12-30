"""Audit original morning reports against a frozen cohort. No business writes."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path
import argparse
import re

from alphahome.governance.acceptance import factor_cutoff
from alphahome.governance.local import TZ, now, read, save, snapshot, fingerprint
from alphahome.governance.morning import LABELS, SUCCESS
from alphahome.governance.planning import configuration, previous_session, resolve
from alphahome.governance.vault import load_release


def freeze(state, start, end):
    """Keep even future obligations on the calendar. No success is inferred."""
    if start > end or (end - start).days > 366:
        raise ValueError("range")
    first = start
    days = {}
    with snapshot() as q:
        while first <= end:
            previous, is_open = previous_session(q, first)
            days[str(first)] = dict(
                open=bool(is_open),
                cutoff=str(previous),
                pg=str(factor_cutoff(previous, first)),
                plan=resolve("morning", previous, origin="windows")["plan_hash"],
            )
            first += timedelta(days=1)
    cohort = dict(
        start=str(start),
        end=str(end),
        groups=sorted(LABELS),
        days=days,
        definition=fingerprint(list(configuration())),
        binding=fingerprint(read(state / "binding.json")),
    )
    dest = state / "observations" / (f"baseline-{start}-{end}.json")
    if dest.exists():
        if read(dest)["cohort"] != cohort:
            raise ValueError("frozen_schedule_changed")
    else:
        save(dest, dict(at=now(), hash=fingerprint(cohort), cohort=cohort))
    return dest


def fraction(verified, due):
    if not 0 <= verified <= due:
        raise ValueError("invalid_fraction")
    return dict(n=verified, total=due, rate=round(verified / due, 6) if due else None)


def on_day(stamp, day):
    value = datetime.fromisoformat(stamp)
    if value.tzinfo is None or value.astimezone(TZ).date() != day:
        raise ValueError("receipt_time")
    return value.astimezone(TZ)


def read_action(state, day, action):
    folder = state / "attempts" / str(day)
    entries = []
    for file in sorted(folder.glob(action + "_*/receipt.json")):
        r = read(file)
        if r.get("action") != action or r.get("attempt") != file.parent.name:
            raise ValueError("attempt_identity")
        if on_day(r["started"], day) > on_day(r["finished"], day):
            raise ValueError("attempt_clock")
        entries.append(r)
    return entries


def replay(state, group, period, entry, attempt):
    if entry.get("period") != str(period) or entry.get("group") != group:
        raise ValueError("wrong_period")
    item = load_release(
        state / "vault", group, business_date=period, release=entry["release"]
    )
    if (
        item["version"] != entry["version"]
        or not item["checks"]
        or not all(v is True for v in item["checks"].values())
    ):
        raise ValueError("bad_release")
    if item["formula"] != "projection-v1:" + attempt["definition"]:
        raise ValueError("different_formula")
    raw = read(state / "runs" / attempt["run"] / (group + ".json"))
    if (
        item["products"] != raw["products"]
        or not raw["checks"]
        or not all(x is True for x in raw["checks"].values())
    ):
        raise ValueError("candidate_changed")
    return True


def inspect_batch(state, day, action, rule, cohort):
    path = state / "history" / str(day) / (action + ".json")
    if not path.is_file():
        return dict(
            status="absent", on_time=False, replayed=[], released=[], blocked={}
        )
    attempt = read(path)
    if not re.fullmatch("probe_[a-f0-9]{32}", attempt["run"]):
        raise ValueError("run_name")
    records = read_action(state, day, action)
    linked = [x for x in records if x.get("run") == attempt["run"]]
    if (
        len(linked) != 1
        or linked[0]["plan_hash"] != rule["plan"]
        or linked[0]["state"] != attempt["status"]
    ):
        raise ValueError("missing_receipt")
    original = state / "attempts" / str(day) / linked[0]["attempt"]
    if (
        read(original / "report.json") != attempt
        or read(original / "quality.json")["summary"] != attempt["quality"]
    ):
        raise ValueError("report_mismatch")
    if (
        attempt["origin"] != action
        or attempt["definition"] != cohort["definition"]
        or attempt["cutoff"] != rule["cutoff"]
        or sorted(attempt["results"]) != cohort["groups"]
    ):
        raise ValueError("different_scope")
    finished = on_day(attempt["finished"], day)
    receipt_end = on_day(linked[0]["finished"], day)
    if not on_day(linked[0]["started"], day) <= finished <= receipt_end:
        raise ValueError("invalid_clock")
    on_time = action == "report" and receipt_end.time() <= time(8, 30)
    released = []
    replayed = []
    blocked = {}
    for key, v in attempt["results"].items():
        if v["status"] not in SUCCESS:
            blocked[key] = v.get("failed") or [v.get("error", "unverified")]
            continue
        released.append(key)
        period = rule["pg" if key == "pg" else "cutoff"]
        try:
            if replay(state, key, period, v, attempt):
                replayed.append(key)
        except (ValueError, TypeError, LookupError, OSError, EOFError):
            blocked[key] = ["archive_unverified"]
    return dict(
        status=attempt["status"],
        on_time=on_time,
        released=released,
        replayed=replayed,
        blocked=blocked,
        finished=receipt_end,
        quality=attempt["quality"],
        pool=attempt["pool"],
        run=attempt["run"],
    )


def score(state, baseline):
    baseline = read(baseline)
    cohort = baseline["cohort"]
    if (
        fingerprint(cohort) != baseline["hash"]
        or fingerprint(read(state / "binding.json")) != cohort["binding"]
    ):
        raise ValueError("baseline_identity")
    sessions = {}
    non_trading = {}
    stamp = now()
    due = punctual = published = verified = reports = 0
    streak = {k: 0 for k in cohort["groups"]}
    for label, rule in cohort["days"].items():
        day = date.fromisoformat(label)
        if day > stamp.date() or (day == stamp.date() and stamp.time() < time(8, 30)):
            continue
        if not rule["open"]:
            try:
                closed = {
                    k: any(
                        r["state"] == "closed" and r["cutoff"] == rule["cutoff"]
                        for r in read_action(state, day, k)
                    )
                    for k in ("early", "repair", "report", "heartbeat", "settle")
                }
            except (ValueError, KeyError, TypeError, OSError):
                closed = {"invalid_receipt": False}
            non_trading[label] = closed
            continue
        info = sessions[label] = {"expected": rule["cutoff"]}
        for action in ("report", "settle"):
            try:
                info[action] = inspect_batch(state, day, action, rule, cohort)
            except (ValueError, KeyError, TypeError, OSError, EOFError) as e:
                info[action] = dict(
                    status="unverified",
                    on_time=False,
                    error=type(e).__name__,
                    replayed=[],
                    released=[],
                    blocked={},
                )
        report = info["report"]
        due += len(cohort["groups"])
        published += len(report["released"])
        verified += len(report["replayed"])
        if report["on_time"]:
            reports += 1
            punctual += len(report["replayed"])
        for group in cohort["groups"]:
            streak[group] = (
                streak[group] + 1
                if report["on_time"] and group in report["replayed"]
                else 0
            )
        info["recovered_at_settle"] = sorted(
            set(info["settle"]["replayed"]) - set(report["replayed"])
        )
        try:
            actions = {
                k: read_action(state, day, k) for k in ("heartbeat", "early", "repair")
            }
            info["actions"] = {k: [a["state"] for a in v] for k, v in actions.items()}
            info["heartbeat"] = any(
                x.get("monitor", {}).get("report") == report.get("run")
                and x.get("monitor", {}).get("health") == "on_time"
                for x in actions["heartbeat"]
            )
        except (ValueError, KeyError, TypeError, OSError):
            info["heartbeat"] = False
    complete_weekends = []
    for label, checks in non_trading.items():
        d = date.fromisoformat(label)
        sunday = str(d + timedelta(days=1))
        if (
            d.weekday() == 5
            and all(checks.values())
            and sunday in non_trading
            and all(non_trading[sunday].values())
        ):
            complete_weekends.append(label)
    result = dict(
        as_of=stamp,
        freeze=baseline["hash"],
        morning_reports=fraction(reports, len(sessions)),
        on_time_groups=fraction(punctual, due),
        verified_releases=fraction(verified, published),
        sessions=sessions,
        non_trading=non_trading,
        weekends=complete_weekends,
        group_streak=streak,
        scope="original_0830_only_not_a_production_approval",
    )
    dest = (
        state
        / "observations"
        / ("score-" + stamp.strftime("%Y%m%d-%H%M%S%f") + ".json")
    )
    save(dest, result)
    return dest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state", required=True, type=Path)
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    arg = p.parse_args()
    dest = freeze(arg.state, arg.start, arg.end)
    print(dest, score(arg.state, dest))


if __name__ == "__main__":
    main()
