"""Install dated membership and option sources without modifying legacy snapshots."""

import argparse
import asyncio

from alphahome.common.task_system import UnifiedTaskFactory
from alphahome.fetchers.tasks import discover_tasks

OPTIONS = ("option_factor", "option_oi_org", "option_rank_org")
MEMBERS = tuple("stock_" + source + "_member_daily" for source in ("ts", "ths", "tdx", "kpl"))
TASKS = tuple("tushare_" + table for table in OPTIONS + MEMBERS)


def research_views():
    # Do not sum total (rank zero) and the ranked rows a second time.
    yield "option_rank_org_members", """
        SELECT * FROM rawdata.option_rank_org WHERE rank_no > 0
    """
    yield "option_oi_org_checked", """
        SELECT o.*, count(*) OVER w AS disclosed_ranks,
               (count(*) OVER w=5 AND min(rank_no) OVER w=1 AND max(rank_no) OVER w=5) AS complete_top5
        FROM rawdata.option_oi_org o
        WINDOW w AS (PARTITION BY trade_date, ts_code, call_put)
    """
    yield "option_factor_coverage", """
        SELECT d.trade_date, d.exchange, count(*) AS quoted_contracts,
               count(f.ts_code) AS with_greeks,
               count(*) FILTER (WHERE f.ts_code IS NULL AND b.maturity_date=d.trade_date)
                   AS expiry_without_greeks,
               count(*) FILTER (WHERE f.ts_code IS NULL AND b.maturity_date IS DISTINCT FROM d.trade_date)
                   AS other_missing
        FROM rawdata.option_daily d
        LEFT JOIN rawdata.option_basic b ON b.ts_code=d.ts_code
        LEFT JOIN rawdata.option_factor f ON f.ts_code=d.ts_code AND f.trade_date=d.trade_date
        WHERE d.exchange IN ('SSE','SZSE') AND d.trade_date >= DATE '2015-02-09'
        GROUP BY d.trade_date,d.exchange
    """
    # Retain calendar dates with zero observations. THS and KPL have no
    # comparable historical directory in this feed, so leave their total NULL.
    yield "stock_concept_membership_coverage", " UNION ALL ".join(
        f"""
        SELECT '{table.split('_')[1]}'::text AS source, d.cal_date AS trade_date,
               nullif(count(b.reported_count),0) AS directory_boards,
               count(b.member_count) AS observed_boards,
               count(*) FILTER(WHERE b.source_status IN ('observed','matched')) AS usable_boards,
               coalesce(sum(b.member_count) FILTER(WHERE b.source_status IN ('observed','matched')),0)
                   AS usable_memberships,
               count(*) FILTER(WHERE b.source_status='missing') AS missing_boards,
               count(*) FILTER(WHERE b.source_status='count_mismatch') AS mismatched_boards
        FROM rawdata.others_calendar d
        LEFT JOIN rawdata.{table} b ON b.trade_date=d.cal_date
        WHERE d.exchange='SSE' AND d.is_open=1
          AND d.cal_date BETWEEN (SELECT min(trade_date) FROM rawdata.{table})
                             AND (SELECT max(trade_date) FROM rawdata.{table})
        GROUP BY d.cal_date
        """ for table in MEMBERS
    )
    for table in MEMBERS:
        yield table, f"""
            SELECT s.trade_date, s.ts_code, s.board_name, m.key AS con_code,
                   m.value AS con_name, s.member_count, s.reported_count, s.source_status, s.update_time
            FROM rawdata.{table} s
            CROSS JOIN LATERAL jsonb_each_text(s.member_map) m
            WHERE s.source_status IN ('matched','observed')
        """


async def install(apply=False):
    discover_tasks()
    await UnifiedTaskFactory.initialize()
    try:
        db = UnifiedTaskFactory.get_db_manager()
        for name in TASKS:
            task = await UnifiedTaskFactory.create_task_instance(name)
            table = task.table_name
            assert table == name.removeprefix("tushare_") and task.api_name
            exists = await db.table_exists(task)
            mapped = await db.fetch_val("SELECT to_regclass($1) IS NOT NULL", f"rawdata.{table}")
            print(name, "source", exists, "projection", mapped)
            if not apply:
                continue
            if not exists:
                if mapped:
                    raise RuntimeError(f"rawdata.{table} already in use")
                await db.create_table_from_schema(task)
            if not mapped:
                await db.create_rawdata_view(table, "tushare", table)
            await task._ensure_table_exists()
            if table in MEMBERS:
                await db.execute(f"CREATE INDEX IF NOT EXISTS idx_{table}_board "
                                 f"ON tushare.{table} (ts_code, trade_date)")
        for name, sql in research_views():
            exists = await db.fetch_val("SELECT to_regclass($1) IS NOT NULL", f"features.{name}")
            print(name, "research view", exists)
            if apply and not exists:
                await db.execute(f"CREATE VIEW features.{name} AS {sql}")
    finally:
        await UnifiedTaskFactory.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    asyncio.run(install(parser.parse_args().apply))
