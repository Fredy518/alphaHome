"""Only temporary PostgreSQL. Real calendar calculation, no paid source calls."""

import asyncio
import os
from datetime import date, timedelta
from pathlib import Path

import pytest

from alphahome.common.task_system import UnifiedTaskFactory as Factory
from alphahome.fetchers.tasks import discover_tasks
from alphahome.governance.handover import index
from alphahome.governance.local import read
from alphahome.governance.world import FactoryAdapter

pytestmark = pytest.mark.skipif(
    not os.environ.get("AH_INTAKE_TEST_MANIFEST"),
    reason="opt-in temporary PostgreSQL and frozen v3 inventory",
)


async def exercise(url, manifest):
    from alphahome.common.constants import UpdateTypes

    discover_tasks()
    await Factory.initialize(db_url=url)
    try:
        db = Factory.get_db_manager()
        assert (
            await db.fetch_val("select current_database()") == "alphahome_test_replica"
        )
        adapter = FactoryAdapter(Factory, db)
        automatic = [j for j in index(manifest).values() if "schedule" in j]
        assert len(automatic) == 40
        end = date(2026, 12, 30)
        for job in automatic:
            task = await Factory.create_task_instance(
                job["task"], update_type=UpdateTypes.SMART, smart_cutoff=end
            )
            assert task.get_full_table_name().replace('"', "") == job["target"], job[
                "task"
            ]
            assert task.smart_cutoff == end and task.db is db, job["task"]
            assert list(task.primary_keys) == next(
                d["keys"] for d in manifest["datasets"] if d["id"] == job["task"]
            )
        calendars = next(j for j in automatic if j["phase"] == "world_calendar")
        table = calendars["target"]
        await db.execute("CREATE SCHEMA calendars")
        await db.execute("""create table calendars.global_exchange_sessions(
            series_id text, date date, open_utc timestamptz not null, close_utc timestamptz not null,
            early_close boolean, timezone text, update_time timestamp default now(), primary key(series_id,date))""")
        await db.execute("CREATE SCHEMA IF NOT EXISTS rawdata")
        await db.execute(
            "CREATE VIEW rawdata.global_exchange_sessions AS SELECT * FROM calendars.global_exchange_sessions"
        )
        assert (await adapter(calendars, end))["status"] == "blocked"
        # Seed just one valid session per market from the same native calendar.
        task = await Factory.create_task_instance(
            calendars["task"], update_type=UpdateTypes.SMART
        )
        for s in calendars["series"]:
            frame = await task.fetch_batch(
                {"symbol": s, "start_date": "20261201", "end_date": "20261215"}
            )
            r = frame.iloc[-1]
            await db.execute(
                f"insert into {table} (series_id,date,open_utc,close_utc,early_close,timezone) values($1,$2,$3,$4,$5,$6)",
                s,
                r.date,
                r.open_utc,
                r.close_utc,
                bool(r.early_close),
                r.timezone,
            )

        async def counts():
            return tuple(
                (
                    await db.fetch(f"""select count(*),count(distinct series_id),max(date),
                count(*) filter(where close_utc<=open_utc), min(max_day) from
                (select *,max(date) over(partition by series_id) max_day from {table}) t""")
                )[0]
            )

        original = None
        for n in range(2):
            result = await adapter(calendars, end)
            assert result["status"] == "verified", result
            observed = await counts()
            assert observed[0] > 100 and observed[1:4] == (15, end, 0)
            assert observed[4] >= end - timedelta(days=7)
            if n:
                assert observed == original
            else:
                original = observed
        print("contract_count=40 isolated_calendar=", observed, "rerun=same")
    finally:
        await Factory.shutdown()


def test_collection_pg(tmp_path, monkeypatch):
    from test_nas_security_isolated import temporary_pg

    data = read(Path(os.environ["AH_INTAKE_TEST_MANIFEST"]))
    with temporary_pg(tmp_path / "pg", monkeypatch) as (_, url):
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
        asyncio.run(exercise(url, data))
