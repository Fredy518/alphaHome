"""Explicit operations only. Previews do not connect to any database."""

import argparse
from datetime import date
import json
from pathlib import Path

from .planning import configuration, resolve, verify_plan
from .local import read, save


def cli_plan(profile, cutoff, scheduled=False):
    return resolve(profile, cutoff, origin="windows" if scheduled else "cli")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(dest="command", required=True)
    p = cmd.add_parser("plan", help="offline, no credentials or connection")
    p.add_argument("profile", choices=sorted(configuration()[0]["profiles"]))
    p.add_argument("--cutoff", type=date.fromisoformat, required=True)
    p.add_argument("--scheduled", action="store_true", help="preview Windows scope")
    p.add_argument("--out", type=Path)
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
