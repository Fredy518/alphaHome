"""Run AlphaHome's own off-exchange fund pipeline."""
import argparse
import json
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from alphahome.common.config_manager import get_database_url
from .maintenance import build_plan, execute_plan, repair_monitor, save


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("operation", choices=("plan", "refresh", "monitor"))
    parser.add_argument("--run-date", default=datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat())
    parser.add_argument("--plan-file", type=Path)
    parser.add_argument("--snapshot-id")
    parser.add_argument("--expected-plan-hash")
    args = parser.parse_args()
    url = get_database_url()
    if args.operation == "monitor":
        if not args.snapshot_id:
            parser.error("monitor requires --snapshot-id")
        print(json.dumps(repair_monitor(url, args.snapshot_id), ensure_ascii=False))
        return
    if args.plan_file is None:
        parser.error("plan/refresh require --plan-file")
    if args.operation == "plan":
        plan = build_plan(url, run_date=date.fromisoformat(args.run_date))
        save(args.plan_file, plan)
        print(json.dumps({"status": plan["status"], "plan_hash": plan["plan_hash"],
                          "cutoff": plan["payload"]["cutoff"]}))
    else:
        if not args.expected_plan_hash:
            parser.error("refresh requires --expected-plan-hash")
        plan = json.loads(args.plan_file.read_text(encoding="utf-8"))
        if plan["payload"]["run_date"] != args.run_date:
            parser.error("run date differs from saved plan")
        result = execute_plan(url, plan, expected_plan_hash=args.expected_plan_hash)
        print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
