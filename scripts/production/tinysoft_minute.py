"""Explicit installer and bounded, manual TinySoft 1m collection."""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime
import json
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from alphahome.common.config_manager import get_minute_database_url, get_task_config
from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.sources.tinysoft.minute_store import MinuteDB, TABLES
from alphahome.fetchers.tasks.fund.tinysoft_fund_minute import TinySoftFundMinuteTask
from alphahome.fetchers.tasks.index.tinysoft_index_minute import (
    TinySoftIndexMinuteTask,
    normalize_index_ts_code,
)
from alphahome.fetchers.tasks.stock.tinysoft_stock_minute import (
    TinySoftStockMinuteTask,
    normalize_ts_code,
)

TASKS = {
    "stock": TinySoftStockMinuteTask,
    "fund": TinySoftFundMinuteTask,
    "index": TinySoftIndexMinuteTask,
}


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("init", help="Initialize an existing empty minute database")
    commands.add_parser("check", help="Check the installed contract without creating objects")
    run = commands.add_parser("run", help="Fetch explicit symbols into the 1m store")
    run.add_argument("kind", choices=TASKS)
    run.add_argument("--codes", nargs="+", required=True, help="e.g. 600000.SH 000001.SZ")
    run.add_argument("--start", required=True, metavar="YYYYMMDD")
    run.add_argument("--end", required=True, metavar="YYYYMMDD")
    args = parser.parse_args(argv)
    if args.action == "run":
        try:
            dates = [datetime.strptime(v, "%Y%m%d").date() for v in (args.start, args.end)]
            if any(len(v) != 8 for v in (args.start, args.end)) or dates[0] > dates[1]:
                raise ValueError
            normalize = normalize_index_ts_code if args.kind == "index" else normalize_ts_code
            args.codes = list(dict.fromkeys(normalize(v) for v in args.codes))
        except ValueError:
            parser.error("请输入有效的标的代码和起止日期 YYYYMMDD")
    return args


async def run(args):
    url = get_minute_database_url()
    if not url:
        raise ValueError("未配置 minute_database.url 或 ALPHAHOME_MINUTE_DATABASE_URL")
    if args.action in ("init", "check"):
        db = MinuteDB(url)
        try:
            await db.prepare(initialize=args.action == "init")
            return {"status": "success", "tables": list(TABLES)}
        finally:
            await db.close()
    cls = TASKS[args.kind]
    # This command never opens the daily database. Market-wide universes and
    # calendar lookup are reserved for tasks with a reference connection.
    cfg = dict(get_task_config(cls.name) or {})
    cfg.update(
        use_trade_day_batches=False,
        stream_batches=True,
        stream_update_types=[UpdateTypes.MANUAL],
        skip_failed_symbols=False,
    )
    if cfg.get("max_symbols") is not None and int(cfg["max_symbols"]) < len(args.codes):
        raise ValueError("max_symbols 小于请求代码数")
    task = cls(
        db_connection=None,
        minute_database_url=url,
        task_config=cfg,
        update_type=UpdateTypes.MANUAL,
        start_date=args.start,
        end_date=args.end,
    )
    result = await task.execute(ts_codes=args.codes)
    return {k: result[k] for k in ("status", "rows", "failed_batches", "validation") if k in result}


def main(argv=None):
    args = arguments(argv)
    try:
        result = asyncio.run(run(args))
    except Exception as exc:
        result = {"status": "error", "error": type(exc).__name__}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("status") == "success" and result.get("validation", True) else 1


if __name__ == "__main__":
    sys.exit(main())
