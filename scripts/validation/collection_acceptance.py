"""Capture real read-only watermarks and compare them with frozen responsibilities."""

import argparse
import csv
from datetime import datetime
from pathlib import Path

from alphahome.governance.collection import schedule
from alphahome.governance.local import now, read, records, save, snapshot
from alphahome.governance.world import gaps, inspect, query, window
from alphahome.governance.world import snapshot as partition_rows


def export(path, rows):
    with path.open("x", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def audit(data, evidence, out, stamp):
    plan = schedule(data, stamp)
    jobs = {j["id"]: j for j in data["obligations"]}
    factory = [r for r in data["datasets"] if "group" not in r]
    catalog = {
        r["name"]: r
        for r in records(evidence / "catalog" / "tasks.csv")
        if r["kind"] == "fetch"
    }
    if set(catalog) != {r["id"] for r in factory} or len(factory) != 237:
        raise ValueError("independent_inventory_mismatch")
    owners = []
    for r in factory:
        unit = r["management"]
        prior = catalog[r["id"]]
        if prior["target"] != r["target"]:
            raise ValueError("target_mismatch")
        owners.append(
            {
                "task": r["id"],
                "target": r["target"],
                "label": prior["description"],
                "owner": unit["owner"],
                "classification": unit["kind"],
                "reason": unit["reason"],
                "partition": unit.get("partition", ""),
                "target_lock": r["target"],
                "source_window": unit.get("source_window", ""),
                "branches": "|".join(r["obligations"]),
                "original_plan": prior["plan"],
                "trigger": "|".join(
                    sorted({jobs[j]["trigger"] for j in r["obligations"]})
                ),
                "shanghai": unit.get("start", ""),
                "clock": unit.get("clock", ""),
                "evidence": prior["proof"],
            }
        )
    out.mkdir(parents=True, exist_ok=False)
    export(out / "owners.csv", owners)
    checks = {}
    with snapshot() as q:
        q.execute(
            "select object_name from overseas_local.legacy_current order by object_name"
        )
        legacy = [x[0] for x in q.fetchall()]
        lookup = {r["target"]: r for r in owners}
        mapping = []
        for name in legacy:
            if name == "tushare.hk_daily":
                mapping.append(
                    {"target": name, "classification": "permission_gap", "task": ""}
                )
            elif name == "kenfrench.p0_panel":
                mapping.append(
                    {
                        "target": name,
                        "classification": "atomic_bundle",
                        "task": "kenfrench_us_bill_monthly_return",
                    }
                )
            else:
                row = lookup[name]
                mapping.append(
                    {
                        "target": name,
                        "classification": row["classification"],
                        "task": row["task"],
                    }
                )
        export(out / "legacy.csv", mapping)
        for request in plan["due"]:
            key = request["id"]
            job = jobs[key]
            q.execute(query(job))
            rows = partition_rows(
                dict(zip(["symbol", "last", "n"], x)) for x in q.fetchall()
            )
            check = inspect(
                job, datetime.fromisoformat(request["business_date"]).date(), rows
            )
            end = datetime.fromisoformat(request["business_date"]).date()
            recent = window(job, end)
            absent = []
            if recent:
                sql, days = recent
                q.execute(sql.replace("$1", "%s").replace("$2", "%s"), (days[0], end))
                absent = gaps(job, days, q.fetchall())
            checks[key] = dict(
                **check,
                business_date=request["business_date"],
                partitions=len(rows),
                recent_gaps=absent,
                ok=not check["stale"] and not check["missing"] and not absent,
            )
    result = {
        "read_only": True,
        "checked_at": stamp,
        "baseline": data["baseline"],
        "independent": len(catalog),
        "legacy": len(mapping),
        "planned_legacy": sum(r["classification"] == "auto" for r in mapping),
        "polled": len(checks),
        "within_bounds": sum(r["ok"] for r in checks.values()),
        "checks": checks,
        "held": plan["held"],
    }
    save(out / "audit.json", result)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for flag in ("baseline", "evidence", "out"):
        p.add_argument("--" + flag, type=Path, required=True)
    args = p.parse_args()
    result = audit(read(args.baseline), args.evidence, args.out, now())
    print({k: v for k, v in result.items() if k not in ("checks", "held")})
    for k, v in result["checks"].items():
        if not v["ok"]:
            print(k, len(v["missing"]), len(v["stale"]), v["stale"][:1])
