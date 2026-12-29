"""Seven registered option and historical concept tasks, production receipt, then a separate DB check."""

import argparse
import asyncio
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
import json
from pathlib import Path
import traceback
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[4]
RUNS = ROOT / "logs" / "tushare_option_concepts"


async def collect(origin):
    from alphahome.common.collection_receipt import terminal_receipt_missing
    from scripts.maintenance.install_tushare_option_concepts import TASKS
    from .data_collection_smart_update_production import DataCollectionProductionUpdater

    updater = DataCollectionProductionUpdater(
        task_names=list(TASKS), trigger_origin=origin, receipt_dir=RUNS / "receipts",
        max_workers=2, max_retries=2, retry_delay=10,
    )
    ok = await updater.run_production_update()
    return updater.run_id, bool(ok and not terminal_receipt_missing(updater))


def run(check_only, origin):
    from scripts.maintenance.check_tushare_option_concepts import check

    result = dict(started_at=datetime.now().astimezone(), check_only=check_only, origin=origin)
    if not check_only:
        result["run_id"], result["collected"] = asyncio.run(collect(origin))
    result["quality"] = check()
    result["passed"] = result.get("collected", True) and result["quality"]["passed"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-only", action="store_true", help="query local data only")
    parser.add_argument("--origin", choices=("manual", "scheduled"), default="manual")
    args = parser.parse_args()
    RUNS.mkdir(parents=True, exist_ok=True)
    name = datetime.now().strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:10]
    destination = RUNS / (name + ".json")
    with (RUNS / (name + ".log")).open("w", encoding="utf-8", buffering=1) as stream:
        with redirect_stdout(stream), redirect_stderr(stream):
            try:
                result = run(args.check_only, args.origin)
            except Exception as exc:
                traceback.print_exc()
                result = dict(passed=False, error_type=type(exc).__name__, origin=args.origin)
            result["finished_at"] = datetime.now().astimezone()
            content = json.dumps(result, default=str, ensure_ascii=False, indent=2)
            temp = destination.with_suffix(".tmp")
            temp.write_text(content, encoding="utf-8")
            temp.replace(destination)
            print(content)
    print(destination)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
