"""Explicit operations only. Previews do not connect to any database."""

import argparse
from datetime import date, datetime
import json
from pathlib import Path

from .planning import configuration, resolve, verify_plan
from .local import read, save


def cli_plan(profile, cutoff, scheduled=False):
    return resolve(profile, cutoff, origin="windows" if scheduled else "cli")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(dest="command", required=True)
    p = cmd.add_parser("intake-replay", help="offline financial close eligibility; never dispatch")
    p.add_argument("--receipt", type=Path, required=True)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--out", type=Path)
    p = cmd.add_parser("intake", help="freeze an offline intake baseline from a Windows inventory")
    p.add_argument("--evidence", type=Path, required=True)
    p.add_argument("--observation", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p = cmd.add_parser("intake-plan", help="preview a delivery phase, no execution")
    p.add_argument("phase")
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--ledger", type=Path)
    p = cmd.add_parser("intake-tick", help="read-only preview of the cross-market collection clock")
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--at", type=datetime.fromisoformat, required=True)
    p.add_argument("--journal", type=Path)
    p = cmd.add_parser("intake-status", help="join native receipts without release or score credit")
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--factory", action="append", default=[], metavar="PHASE=FILE")
    for name in ("us","overseas","ledger","journal"):
        p.add_argument("--"+name, type=Path)
    p = cmd.add_parser("intake-report", help="reconcile an independently supplied schedule and receipts")
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--records", type=Path, required=True)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--out", type=Path, required=True)
    p = cmd.add_parser("plan", help="offline, no credentials or connection")
    p.add_argument("profile", choices=sorted(configuration()[0]["profiles"]))
    p.add_argument("--cutoff", type=date.fromisoformat, required=True)
    p.add_argument("--scheduled", action="store_true", help="preview Windows scope")
    p.add_argument("--out", type=Path)
    p = cmd.add_parser(
        "inventory",
        help="collect a fresh read-only local baseline and build the catalog",
    )
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--logs", type=Path)
    p.add_argument("--windows", action="store_true")
    p.add_argument("--observation", type=Path)
    p.add_argument("--released", type=Path)
    p = cmd.add_parser("catalog", help="use existing P0 read-only evidence")
    p.add_argument("--evidence", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p = cmd.add_parser("verify-plan")
    p.add_argument("file", type=Path)
    p = cmd.add_parser(
        "lifecycle", help="classify evidence without triggering any updates"
    )
    p.add_argument("--evidence", type=Path, required=True)
    p.add_argument("--catalog", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--prior", type=Path)
    p = cmd.add_parser(
        "observe",
        help="verify real schedule evidence against the local trading calendar",
    )
    p.add_argument("--state", type=Path, required=True)
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p = cmd.add_parser(
        "audit", help="local read-only governance run; never enrolls a schedule"
    )
    p.add_argument("--cutoff", type=date.fromisoformat, required=True)
    p.add_argument("--out", required=True, type=Path)
    p = cmd.add_parser("replay", help="check a verified historical release")
    p.add_argument("--vault", type=Path, required=True)
    p.add_argument("--group", required=True)
    p.add_argument("--period", type=date.fromisoformat)
    p.add_argument("--release")
    a = parser.parse_args(argv)
    if a.command in ("inventory", "audit") and (a.out / "binding.json").exists():
        parser.error("choose a separate directory from the bound production state")
    if a.command == "inventory":
        from scripts.validation.operating_inventory import main as inventory
        from .inventory import capture
        from .coverage import scan
        from .catalog import build
        from .lifecycle import lifecycle

        if a.out.exists() and (not a.out.is_dir() or any(a.out.iterdir())):
            parser.error("inventory output must be new or empty")
        args = ["--out", str(a.out / "inventory")]
        if a.windows:
            args.append("--windows")
        for option in ("released", "observation"):
            value = getattr(a, option)
            if value is not None:
                args.extend(["--" + option, str(value)])
        inventory(args)
        capture(a.out)
        scan(a.out, a.logs or Path(__file__).resolve().parents[2] / "logs")
        result = build(a.out, a.out / "catalog")
        lifecycle(a.out, a.out / "catalog", a.out / "lifecycle")
        print(json.dumps(result, ensure_ascii=False, default=str, indent=2))
        return 0
    if a.command == "audit":
        from .morning import verify_reporting
        from .local import now

        if a.cutoff > now().date():
            parser.error("future cutoff")
        result = verify_reporting(
            a.out,
            a.cutoff,
            a.out / "audit" / now().strftime("%Y%m%d_%H%M%S%f"),
            "rehearsal",
        )
        print(json.dumps(result, ensure_ascii=False, default=str, indent=2))
        return 0 if result["status"] == "passed" else 2
    if a.command == "lifecycle":
        from .lifecycle import lifecycle

        result = lifecycle(a.evidence, a.catalog, a.out, a.prior)
    elif a.command == "observe":
        from .lifecycle import observe_days

        result = observe_days(a.state, a.start, a.end)
    elif a.command == "replay":
        from .vault import load_release

        result = load_release(
            a.vault, a.group, business_date=a.period, release=a.release
        )
    elif a.command == "catalog":
        from .catalog import build

        result = build(a.evidence, a.out)
    elif a.command == "intake":
        from .intake import freeze

        result = freeze(a.evidence, a.observation, a.out)
    elif a.command == "intake-replay":
        from .dependencies import DependencyGraph

        result = DependencyGraph().close_preview(read(a.receipt), a.day)
        if a.out:
            if a.out.exists():
                raise FileExistsError(a.out)
            save(a.out, result)
    elif a.command == "intake-plan":
        from .handover import preview

        result = preview(read(a.baseline), a.phase, a.day, ledger=read(a.ledger) if a.ledger else None)
    elif a.command == "intake-tick":
        from .collection import schedule
        from .local import fingerprint

        data = read(a.baseline)
        journal = read(a.journal) if a.journal else None
        if journal is not None and (
            journal["binding"]["baseline"] != data["baseline"]
            or journal["sha"] != fingerprint(journal["jobs"])
        ):
            parser.error("wrong journal or modified watermarks")
        result = schedule(data, a.at, journal["jobs"] if journal is not None else None)
        result["preview_only"] = True
    elif a.command == "intake-status":
        from .collection_status import consolidate

        native={}
        for item in a.factory:
            phase, _, path=item.partition("=")
            if phase in native or not path:
                parser.error("invalid or duplicate factory receipt")
            native[phase]=read(path)
        if a.out.exists() or bool(a.overseas)!=bool(a.ledger):
            parser.error("use a new output and pair overseas with its ledger")
        result=consolidate(read(a.baseline),a.day,factory=native,
               **{key:read(getattr(a,key)) for key in ("us","overseas","ledger","journal") if getattr(a,key)})
        save(a.out,result)
        result={k:result[k] for k in ("received","by_state","observation_credit","production_writes")}
    elif a.command == "intake-report":
        from .handover import report

        result = report(read(a.baseline), read(a.records), a.day, a.out)
    elif a.command == "verify-plan":
        result = verify_plan(read(a.file))
    else:
        result = cli_plan(a.profile, a.cutoff, a.scheduled)
        if a.out:
            save(a.out, result)
    print(json.dumps(result, ensure_ascii=False, default=str, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
