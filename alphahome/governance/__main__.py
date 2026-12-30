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
    a = parser.parse_args(argv)
    if a.command == "catalog":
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
