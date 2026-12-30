"""Create the four P0 tables, rawdata projections and screened research views."""

import argparse
import asyncio

from alphahome.common.task_system import UnifiedTaskFactory
from alphahome.fetchers.tasks import discover_tasks

TASKS = (
    "tushare_stock_margin_mkt_d",
    "tushare_stock_margin_mkt_m",
    "tushare_stock_margin_coll",
    "tushare_fund_csrc_new",
)

# Keep the anomalous response intact in rawdata. Match the suspect values as
# well as the dates so a corrected vendor observation can be admitted later.
RESEARCH_VIEWS = {
    "stock_margin_mkt_d_checked": """
        SELECT * FROM rawdata.stock_margin_mkt_d
        WHERE (trade_date, total_balance) NOT IN (
            (DATE '2014-01-20', 10965.46), (DATE '2014-01-21', 11023.13)
        )
    """,
    "stock_margin_coll_checked": """
        SELECT trade_date, ts_code, name, pre_qty, qty, guar_mcap, total_mcap, guar_ratio,
               CASE WHEN abs(qty-pre_qty-change_qty) <= 1 THEN change_qty END AS change_qty,
               CASE WHEN qty IS NULL OR pre_qty IS NULL OR change_qty IS NULL THEN 'missing'
                    WHEN abs(qty-pre_qty-change_qty)>1 THEN 'review'
                    ELSE 'within_tolerance' END AS change_check, update_time
        FROM rawdata.stock_margin_coll
    """,
    # has_license is the current state even on older rows. Do not expose it
    # on a history-facing event view. A status date is not an ingestion time.
    "fund_csrc_new_checked": """
        SELECT report_date, title, company, fund_name, type AS vendor_type,
               report_category, status, status_date, update_time
        FROM rawdata.fund_csrc_new
        WHERE status_date >= report_date
    """,
}


async def prepare(apply=False):
    discover_tasks()
    await UnifiedTaskFactory.initialize()
    try:
        db = UnifiedTaskFactory.get_db_manager()
        for name in TASKS:
            task = await UnifiedTaskFactory.create_task_instance(name)
            table = task.table_name
            exists = await db.table_exists(task)
            mapped = await db.fetch_val("SELECT to_regclass($1) IS NOT NULL", f"rawdata.{table}")
            print(name, "source", exists, "view", mapped)
            if not apply:
                continue
            if not exists:
                if mapped:
                    raise RuntimeError(f"occupied rawdata.{table}")
                await db.create_table_from_schema(task)
            if not mapped:
                await db.create_rawdata_view(table, "tushare", table)
            await task._ensure_table_exists()
        for name, query in RESEARCH_VIEWS.items():
            exists = await db.fetch_val("SELECT to_regclass($1) IS NOT NULL", f"features.{name}")
            print(name, "research view", exists)
            if apply and not exists:
                await db.execute(f"CREATE VIEW features.{name} AS {query}")
    finally:
        await UnifiedTaskFactory.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    asyncio.run(prepare(parser.parse_args().apply))
