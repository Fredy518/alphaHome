"""Laptop-only production entry. No-argument status never downloads or writes."""

import argparse
from contextlib import closing
from datetime import date, datetime
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from . import governance, panels, sources, verify, warehouse
from .sources import save, now
from .panels import check
from .registry import CADENCE

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))


def data_root():
    config = Path.home() / ".alphahome"
    profile = config / "overseas.json"
    configured = os.environ.get("ALPHAHOME_OVERSEAS_ROOT")
    if not configured and profile.exists():
        configured = json.loads(profile.read_text("utf-8-sig"))["root"]
    root = Path(configured).expanduser() if configured else config / "overseas"
    check(root.is_absolute(), "use an absolute overseas data directory")
    return root.resolve()


ROOT = data_root()
STATE = ROOT / "last_success.json"


def worker(run, group, module):
    code = (
        "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('alphahome.overseas."
        + module
        + "',run_name='__main__')"
    )
    keep = {
        "SYSTEMROOT",
        "PATH",
        "TEMP",
        "TMP",
        "WINDIR",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "COMSPEC",
        "SYSTEMDRIVE",
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "NO_PROXY",
    }
    env = {k: v for k, v in os.environ.items() if k.upper() in keep}
    env.update(
        PYTHON_DOTENV_DISABLED="1", POLARS_MAX_THREADS="3", OPENBLAS_NUM_THREADS="1"
    )
    with (run / (group + ".log")).open("a", encoding="utf8") as f:
        subprocess.run(
            [
                str(ROOT / "worker/Scripts/python.exe"),
                "-I",
                "-B",
                "-X",
                "utf8",
                "-c",
                code,
                str(REPO),
                str(ROOT),
                str(run),
                group,
            ],
            cwd=ROOT,
            env=env,
            stdout=f,
            stderr=subprocess.STDOUT,
            timeout=3600,
            check=True,
        )


def stage(run, group):
    if group == "jst":
        from . import jst

        jst.stage(ROOT, run)
        return
    if group in ("french", "fred"):
        getattr(sources, group)(ROOT, run)
    else:
        worker(run, group, "worker")
    if group in ("french", "fred", "q5"):
        panels.build(ROOT, run, group)
    else:
        worker(run, group, "frames")


def preflight(run, group):
    products = list(warehouse.product_plans(run, [group]))
    if group == "french":
        check(len({a["version"] for a in products}) == 1, "mixed French vintages")
        check(
            all(
                x["blocks"][0]["measure"] in ("vw_pct", "factor_pct", "breakpoints")
                for x in products
            ),
            "unknown French layout",
        )
    if group == "fred":
        from collections import Counter

        keys = Counter((b["freq"], b["name"]) for x in products for b in x["blocks"])
        check(all(n == 1 for n in keys.values()), "overlapping FRED vintage files")
        for freq, base in (("M", 1999 * 12 + 8), ("Q", 2018 * 12 + 5)):
            ticks = {int(s[:4]) * 12 + int(s[5:]) for f, s in keys if f == freq}
            check(
                min(ticks) == base and len(ticks) == max(ticks) - base + 1,
                "FRED vintage gap",
            )
    if group == "library":
        keys = {x["source"]["product"]: x["source"] for x in products}
        check(
            keys["returns"]["args"] == keys["costs"]["args"]
            and keys["returns"]["rows"] == keys["costs"]["rows"],
            "cost return contract",
        )
    plan = warehouse.preview(run, [group])
    save(run / ("plan_" + group + ".json"), plan)
    return plan


def due(ledger, day):
    return [
        k
        for k, n in CADENCE.items()
        if k not in ledger or (day - date.fromisoformat(ledger[k]["date"])).days >= n
    ]


def update(run, groups, replay=False, dry=False):
    report = {"started": now(), "replay": replay, "dry": dry, "results": {}}
    for group in groups:
        try:
            if not replay:
                stage(run, group)
            plan = preflight(run, group)
            if dry:
                result = {"state": "preview", "sha": plan["sha"]}
            else:
                if replay:
                    approved = json.loads(
                        (run / ("approved_" + group + ".json")).read_text("utf8")
                    )
                    check(approved == plan, "unapproved replay")
                result = warehouse.publish(ROOT, run, [group], plan["sha"], True)
            report["results"][group] = result
        except Exception as exc:
            report["results"][group] = {
                "state": "failed",
                "class": type(exc).__name__,
                "error": str(exc)[:220]
                if type(exc) is ValueError
                else "review local log",
            }
        save(run / "job.json", report)
    report["ended"] = now()
    report["ok"] = all(v.get("state") != "failed" for v in report["results"].values())
    save(run / "job.json", report)
    return report


def certify(run, report):
    """An interrupted or failed audit leaves the groups due for the next attempt."""
    completed = {
        group: r for group, r in report["results"].items() if r.get("committed")
    }
    if not completed:
        return
    if set(completed) == {"jst"}:
        from . import jst

        with closing(warehouse.connect()) as db, db.cursor() as q:
            q.execute("set transaction isolation level repeatable read")
            report_jst = jst.verify(q)
        evidence = {
            "status": "passed",
            "jst": report_jst,
            "families": {"jst": {"products": 1, "rows": report_jst["stats"]["rows"]}},
        }
        save(run / "acceptance.json", evidence)
    else:
        governance.scan(run, apply=True)
        evidence = verify.verify(run)
    check(evidence.get("status") == "passed", "post-publication verification failed")
    ledger = json.loads(STATE.read_text("utf8")) if STATE.exists() else {}
    for group, r in completed.items():
        stats = r["plan"]["stats"][group]
        actual = evidence["families"][group]
        check(
            all(stats[k] == actual[k] for k in ("rows", "products")), "coverage drift"
        )
        ledger[group] = dict(
            date=date.today().isoformat(), run=run.name, sha=r["plan"]["sha"]
        )
    save(STATE, ledger)


def status():
    with closing(warehouse.connect()) as db, db.cursor() as q:
        report = {}
        for ns in warehouse.SCHEMAS:
            q.execute(
                f"select family,count(distinct product),sum(rows)::bigint,max(observed_at) from {ns}.inventory group by 1"
            )
            for g, n, r, t in q:
                report[g] = dict(products=n, rows=r, observed_at=t)
        return report


def activate(run):
    check(not STATE.exists(), "already activated")
    acceptance = json.loads((run / "acceptance.json").read_text("utf8"))
    check(acceptance.get("status") == "passed", "unverified")
    live = status()
    ledger = {}
    for group in CADENCE:
        result = json.loads((run / ("published_" + group + ".json")).read_text("utf8"))
        stats = result["plan"]["stats"][group]
        check(
            result["committed"]
            and live[group]["rows"] == stats["rows"]
            and acceptance["families"][group]["products"] == stats["products"],
            "baseline mismatch",
        )
        ledger[group] = dict(
            date=datetime.fromisoformat(result["end"]).astimezone().date().isoformat(),
            sha=result["plan"]["sha"],
            run=run.name,
        )
    save(STATE, ledger)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument(
        "--root", action="store_true", help="print the resolved data directory"
    )
    options.add_argument("--scheduled", action="store_true")
    options.add_argument("--verify", action="store_true")
    options.add_argument("--preview", nargs="+", choices=CADENCE)
    options.add_argument("--refresh", nargs="+", choices=CADENCE)
    options.add_argument(
        "--replay", help="approved acquisition folder below the local root"
    )
    options.add_argument(
        "--activate", help="seed schedule state from an accepted initial run"
    )
    args = parser.parse_args()
    if args.root:
        print(ROOT)
        return 0
    if not any(vars(args).values()):
        print(json.dumps(status(), default=str, indent=2))
        return 0
    if args.replay or args.activate:
        run = (ROOT / (args.replay or args.activate)).resolve()
        check(
            run.parent == ROOT.resolve() and (run / "approved_plan.json").exists(),
            "invalid run",
        )
        if args.activate:
            activate(run)
            return 0
    else:
        run = ROOT / (
            "run-" + datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid4().hex[:6]
        )
        run.mkdir(parents=True)
    try:
        if args.verify:
            report = verify.verify(run, check_jst=True)
            print(report["status"])
            return 0
        groups = args.preview or args.refresh or list(CADENCE)
        if args.scheduled:
            check(STATE.exists(), "not activated")
            ledger = json.loads(STATE.read_text("utf8"))
            groups = due(ledger, date.today())
        report = update(run, groups, bool(args.replay), bool(args.preview))
        if args.scheduled or args.refresh:
            certify(run, report)
        if args.scheduled:
            report["coverage"] = status()
            successes = json.loads(STATE.read_text("utf8"))
            if not report["ok"] or any(
                g not in successes
                or g not in report["coverage"]
                or (date.today() - date.fromisoformat(successes[g]["date"])).days
                > 2 * n
                for g, n in CADENCE.items()
            ):
                report["ok"] = False
            save(ROOT / "scheduler.json", dict(report, run=run.name))
        return 0 if report["ok"] else 2
    except Exception as exc:
        failure = dict(ok=False, at=now(), run=run.name, error=type(exc).__name__)
        save(run / "failure.json", failure)
        if args.scheduled:
            save(ROOT / "scheduler.json", failure)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
