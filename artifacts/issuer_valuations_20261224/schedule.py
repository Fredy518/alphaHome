"""Verify normal plan discovery, already-complete SMART and shadow claim/insert paths."""

import logging
import asyncio
from datetime import date
from unittest.mock import patch
from contextlib import asynccontextmanager
from deploy import D, check, seed, saved, get_database_url, COLUMNS
from alphahome.common.db_manager import DBManager
from alphahome.gui.services.daily_update_service import build_daily_update_plan
from alphahome.fetchers.tasks.macro import issuer_valuation_monthly as mod


async def main():
    db = DBManager(get_database_url(), mode="async")
    await db.connect()
    try:
        plans = []
        for day in [date(2026, 12, 24), date(2026, 12, 20)]:
            p = await build_daily_update_plan(db, day)
            (g,) = [g for g in p["groups"] if g["key"] == "collection"]
            check(
                g["task_names"].count(mod.IssuerValuationMonthly.name) == 1
                and g["status"] == "ready",
                day,
            )
            plans.append(
                dict(
                    day=day,
                    is_workday=p["is_workday"],
                    mode=g["execution_mode"],
                    name=mod.IssuerValuationMonthly.name,
                )
            )
        check([p["is_workday"] for p in plans] == [True, False], "cadence")
        task = mod.IssuerValuationMonthly(db_connection=db)
        check(task.get_full_table_name() == mod.TABLE, task.get_full_table_name())
        with patch.object(
            mod, "download", side_effect=AssertionError("unexpected network")
        ) as dl:
            r = await task.execute()
            dl.assert_not_called()
            check(r["status"] == "expected_no_data", str(r)[:220])
        print("live table", r["status"], plans)
        async with db.pool.acquire() as conn:
            tr = conn.transaction()
            await tr.start()
            try:
                await conn.execute(
                    "CREATE TEMP TABLE test_claim (LIKE issuer.valuation_attempt INCLUDING ALL) ON COMMIT DROP"
                )
                await conn.execute(
                    "CREATE TEMP TABLE test_fact (LIKE issuer.global_index_valuation_monthly INCLUDING ALL) ON COMMIT DROP"
                )

                class Shadow:
                    def __getattr__(self, k):
                        return getattr(db, k)

                    async def fetch(self, sql, *args):
                        return await conn.fetch(sql, *args)

                    async def fetch_one(self, sql, *args):
                        return await conn.fetchrow(sql, *args)

                    async def table_exists(self, *a):
                        return True

                    @asynccontextmanager
                    async def transaction(self):
                        yield conn

                def temp(sql):
                    return sql.replace(
                        "issuer.valuation_attempt", "test_claim"
                    ).replace(mod.TABLE, "test_fact")

                latest = {
                    r[1]: dict(zip(COLUMNS, r, strict=True))
                    for r in seed()
                    if str(r[3]) == "2026-11-30"
                }
                shadow = mod.IssuerValuationMonthly(db_connection=Shadow())
                with (
                    patch.multiple(
                        mod,
                        CLAIM=temp(mod.CLAIM),
                        EXISTING=temp(mod.EXISTING),
                        INSERT=temp(mod.INSERT),
                    ),
                    patch.object(
                        mod, "download", side_effect=latest.__getitem__
                    ) as mock,
                ):
                    jobs = await shadow.get_batch_list()
                    check(len(jobs) == 4, jobs)
                    for job in jobs:
                        frame = await shadow.fetch_batch(job)
                        check(
                            len(frame) == 1
                            and await shadow._save_to_database(frame) == 1,
                            "save",
                        )
                        check((await shadow.fetch_batch(job)).empty, "duplicate claim")
                        check(
                            await shadow._save_to_database(frame) == 0,
                            "duplicate write",
                        )
                    check(
                        mock.call_count == 4 and await shadow.get_batch_list() == [],
                        "replay",
                    )
                    check(
                        await conn.fetchval("select count(*) from test_fact") == 4,
                        "temp count",
                    )
            finally:
                await tr.rollback()
        check(
            await db.fetch_one("select count(*) n from issuer.valuation_attempt")
            is not None,
            "attempts",
        )
        n = (await db.fetch_one("select count(*) n from issuer.valuation_attempt"))["n"]
        check(n == 0, n)
        result = dict(
            plans=plans,
            current_smart=r["status"],
            shadow_saved=4,
            shadow_duplicate_writes=0,
            live_attempts=n,
        )
        if not (D / "schedule.json").exists():
            saved(D / "schedule.json", result)
        print("shadow and duplicate tests passed")
    finally:
        await db.close()


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    asyncio.run(main())
