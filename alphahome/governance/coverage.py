"""Reconcile observed dates with receipts, without treating row timestamps as proof of execution."""

from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from psycopg2 import sql, Error
from .local import snapshot, read, save, records, TZ, now


def receipts(logs, names, start, end, target):
    out = defaultdict(list)
    ignored = Counter()
    seen = set()
    for sub in (
        "collection_runs",
        "tushare_margin_funds/receipts",
        "tushare_option_concepts/receipts",
    ):
        for file in sorted((Path(logs) / sub).glob("*.json")):
            try:
                rec = read(file)
                if rec.get("dry_run") is not False or rec.get("terminal") is not True:
                    ignored["non_terminal_or_dry"] += 1
                    continue
                stamp = datetime.fromisoformat(rec["finished_at"])
                if stamp.tzinfo is None:
                    raise ValueError("ambiguous timestamp")
                day = stamp.astimezone(TZ).date().isoformat()
                if not start <= day <= end:
                    ignored["outside"] += 1
                    continue
                rid = rec["run_id"]
                if rid in seen:
                    ignored["duplicate"] += 1
                    continue
                selected = set(rec["selected_tasks"])
                if not selected or selected - names:
                    ignored["unregistered_or_fixture"] += 1
                    continue
                if not target or rec.get("target_fingerprint") != target:
                    ignored["target_unverified"] += 1
                    continue
                seen.add(rid)
                for task in selected:
                    item = [r for r in rec["results"] if r.get("task_name") == task]
                    out[task].append(
                        dict(
                            date=day,
                            run_id=rid,
                            batch_ok=rec.get("collection_success") is True,
                            status=item[0].get("status")
                            if len(item) == 1
                            else "missing_or_ambiguous",
                            origin_verified=rec.get("trigger_origin_verified") is True,
                        )
                    )
            except (OSError, KeyError, ValueError, TypeError, AttributeError):
                ignored["invalid"] += 1
    return out, ignored


def profile(target, columns, dates, start):
    # Use only physical source objects and curated task date identifiers. No vendor access.
    allowed = {c["name"]: c["type"] for c in columns}
    keys = [
        c
        for c in sorted(set(dates))
        if c
        and c in allowed
        and (allowed[c] == "date" or allowed[c].startswith("timestamp"))
    ]
    changes = next(
        (
            c
            for c in ("update_time", "updated_at", "observed_at", "received_at")
            if allowed.get(c, "").startswith("timestamp")
        ),
        None,
    )
    expr = [sql.SQL("count(*)")]
    for c in keys:
        expr.extend(
            [
                sql.SQL("min({})").format(sql.Identifier(c)),
                sql.SQL("max({})").format(sql.Identifier(c)),
            ]
        )
    if changes:
        expr.append(sql.SQL("max({})").format(sql.Identifier(changes)))
    relation = sql.Identifier(*target.split(".", 1))
    with snapshot(timeout=85) as q:
        q.execute(
            sql.SQL("select {} from {}").format(sql.SQL(",").join(expr), relation)
        )
        info = q.fetchone()
        result = dict(
            count=info[0],
            date_ranges={
                c: [info[1 + i * 2], info[2 + i * 2]] for i, c in enumerate(keys)
            },
            observed_column=changes,
            latest_observation=info[-1] if changes else None,
        )
        if keys:
            k = sql.Identifier(keys[0])
            q.execute(
                sql.SQL(
                    "select {0}::date,count(*) from {1} where {0}>=%s::date and {0}<current_date+1 group by 1 order by 1"
                ).format(k, relation),
                (start,),
            )
            result.update(
                day_column=keys[0], recent_counts={d.isoformat(): n for d, n in q}
            )
        return result


def scan(folder, logs):
    folder = Path(folder)
    summary = read(folder / "coverage.json")
    assets = read(folder / "assets.json")
    assignments = read(folder / "schedule_owners.json")
    tasks = records(folder / "inventory/tasks.csv")
    sessions = summary["sessions"]
    from alphahome.common.config_manager import get_database_url
    from alphahome.common.run_models import target_fingerprint

    evidence, ignored = receipts(
        logs,
        {r["name"] for r in tasks},
        sessions[-1],
        summary["date"],
        target_fingerprint(get_database_url()),
    )
    save(folder / "collection_receipts.json", dict(ignored=ignored, by_task=evidence))
    dates = defaultdict(set)
    for task in tasks:
        if task["kind"] == "fetch":
            dates[task["target"]].add(task["date_column"])
    out = folder / "source_profiles.json"
    profiles = read(out) if out.exists() else {}
    for name, keys in sorted(dates.items()):
        if name in profiles and "count" in profiles[name]:
            continue
        if name not in assets or assets[name]["kind"] not in ("r", "p"):
            profiles[name] = dict(reason="not_local_physical")
        else:
            try:
                profiles[name] = profile(
                    name, assets[name]["columns"], keys, sessions[-1]
                )
            except Error as e:
                profiles[name] = dict(reason=e.pgcode or type(e).__name__)
        profiles[name]["checked_at"] = now().isoformat()
        save(out, profiles)
    results = []
    for r in assignments:
        if r["kind"] != "fetch":
            continue
        obj = profiles[r["target"]]
        events = evidence.get(r["name"], [])
        recent = bool(
            obj.get("latest_observation")
            and str(obj["latest_observation"])[:10] >= sessions[-1]
        )
        dates_seen = set(obj.get("recent_counts", []))
        status = "no_recent_evidence"
        if events:
            status = "terminal_receipt_observed"
        elif r["active_days"]:
            status = "legacy_status_only"
        elif recent:
            status = "recent_storage_timestamp_only"
        elif dates_seen:
            status = "recent_business_dates_only"
        elif obj.get("reason"):
            status = "unverified"
        results.append(
            dict(
                **r,
                source_rows=obj.get("count"),
                timestamp=obj.get("latest_observation"),
                date_ranges=obj.get("date_ranges", {}),
                overlapping_sse_days=len(dates_seen.intersection(sessions)),
                receipt_count=len(events),
                evidence=status,
                quality_certified=False,
            )
        )
    initial = [
        r for r in results if r["cadence"] == "daily" and r["initial_map"] == "unmapped"
    ]
    final = dict(
        at=now(),
        fetch=len(results),
        targets=len(profiles),
        unverified={k: v["reason"] for k, v in profiles.items() if "reason" in v},
        original_unmapped_count=len(initial),
        original_unmapped_evidence=Counter(x["evidence"] for x in initial),
        by_evidence=Counter(x["evidence"] for x in results),
    )
    save(folder / "fetch_evidence.json", results)
    save(folder / "scan_summary.json", final)
    return final
