"""Read-only full-market reconciliation of one or more statement periods."""
import argparse
import asyncio
from datetime import date, datetime
import json
from pathlib import Path
import sys

import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from alphahome.common.config_manager import get_database_url, get_tushare_token
from alphahome.common.financial_period_audit import audit_period, periods_for_week
from alphahome.common.financial_quality import compare_statements, summarize
from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("periods", nargs="*", type=lambda s: datetime.strptime(s, "%Y%m%d").date())
    parser.add_argument("--output", type=Path, default=Path("artifacts/financial_period_audit"))
    args = parser.parse_args()
    api = TushareAPI(get_tushare_token())
    db = await asyncpg.connect(get_database_url(), server_settings={
        "default_transaction_read_only": "on", "application_name": "financial_period_audit",
    })
    try:
        args.output.mkdir(exist_ok=True, parents=True)
        for period in args.periods or periods_for_week(date.today()):
            async with db.transaction(isolation="repeatable_read", readonly=True):
                results = await audit_period(db, api, period)
                comparison = await compare_statements(db, period, period)
            result = dict(retrieved_at=datetime.now().astimezone().isoformat(), vip=results,
                          benchmark=summarize(comparison),
                          exceptions=[r for r in comparison if r["status"] != "match"])
            path = args.output / f"{period:%Y%m%d}.json"
            path.write_text(json.dumps(result, default=str, ensure_ascii=False, allow_nan=False, indent=2),
                            encoding="utf-8")
            print(period, [(r["table"], r["pages_equal"], r["counts"]) for r in results], flush=True)
            if not all(r["pages_equal"] for r in results):
                raise RuntimeError(f"financial_page_mismatch {period}")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
