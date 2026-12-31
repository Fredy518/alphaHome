"""Offline recovery of an interior US gap, a late index and a Hong Kong snapshot.

The input is CSV exported by the read-only harness to a temporary local folder.
Only the provider response boundary and Massive's wall clock are substituted.
"""

import asyncio
import os
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from test_nas_security_isolated import temporary_pg

from alphahome.common.task_system import UnifiedTaskFactory as Factory
from alphahome.fetchers.tasks import discover_tasks
from alphahome.governance.handover import index
from alphahome.governance.local import now, read, save
from alphahome.governance.world import FactoryAdapter

CASES = {
    "massive_stock_us_daily": ("trade_date", "2026-12-24"),
    "massive_stock_us_basic": ("snapshot_date", "2026-12-24"),
    "msci_global_equity_net_return": ("date", "2026-12-18"),
    "tushare_hk_basic": (None, None),
}


async def recover(db, adapter, job, folder, monkeypatch):
    name = job["task"]
    col, stamp = CASES[name]
    end = date.fromisoformat(stamp) if stamp else now().date()
    schema, table = job["target"].split(".")
    cls = Factory._task_registry[name]
    cols = ",".join('"' + k + '" ' + v["type"] for k, v in cls.schema_def.items())
    pk = ",".join(cls.primary_keys)
    target = job["target"]
    await db.execute(f"create schema if not exists {schema}")
    await db.execute(
        f"create table {target} ({cols},update_time timestamp default now(),primary key ({pk}))"
    )
    await db.execute(f"create view rawdata.{table} as select * from {target}")
    await db.execute(f"create table fixture.{table} (like {target})")
    async with db.pool.acquire() as conn:
        await conn.copy_to_table(
            table,
            schema_name="fixture",
            source=folder / (name + ".csv"),
            format="csv",
            header=True,
        )
    columns = ",".join('"' + k + '"' for k in cls.schema_def)
    if schema == "massive":
        monkeypatch.setattr(cls, "latest_complete_session", lambda self: end)
        exclude = f"{col} <> date '2026-12-22'"

        async def response(self, params, stop_event=None):
            key = date.fromisoformat(params["date"])
            return await frame(f"where {col}=$1", key)
    elif schema == "msci":
        exclude = "date <= date '2026-12-15'"

        async def response(self, params, stop_event=None):
            return await frame(
                "where series_id=$1 and date between $2 and $3",
                params["symbol"],
                date.fromisoformat(params["start_date"]),
                date.fromisoformat(params["end_date"]),
            )
    else:
        exclude = "ts_code<>(select min(ts_code) from fixture.hk_basic)"

        async def response(self, params, stop_event=None):
            return await frame("")

    async def frame(where, *args):
        rows = await db.fetch(f"select {columns} from fixture.{table} {where}", *args)
        return pd.DataFrame([dict(r) for r in rows], columns=list(cls.schema_def))

    monkeypatch.setattr(cls, "fetch_batch", response)
    await db.execute(
        f"insert into {target} select * from fixture.{table} where {exclude}"
    )
    expected = await db.fetch_val(f"select count(*) from fixture.{table}")
    before = await db.fetch_val(f"select count(*) from {target}")
    assert expected > before > 0
    result = await adapter(job, end)
    diff = await db.fetch_val(f"""select count(*) from (
        (select {columns} from fixture.{table} except select {columns} from {target})
        union all (select {columns} from {target} except select {columns} from fixture.{table})
    ) x""")
    return {
        "status": result["status"],
        "error": result.get("error"),
        "expected": expected,
        "before": before,
        "missing": expected - before,
        "differences": diff,
        "source": "historical_replay",
    }


async def sample(url, jobs, folder, monkeypatch):
    discover_tasks()
    await Factory.initialize(db_url=url)
    try:
        db = Factory.get_db_manager()
        assert (
            await db.fetch_val("select current_database()") == "alphahome_test_replica"
        )
        await db.execute("create schema if not exists rawdata")
        await db.execute("create schema fixture")
        adapter = FactoryAdapter(Factory, db)
        report = {}
        for job in jobs:
            report[job["task"]] = await recover(db, adapter, job, folder, monkeypatch)
            save(os.environ["AH_RECOVERY_SUMMARY"], report)
        assert set(report) == CASES.keys()
        assert all(
            r["differences"] == 0 and r["status"] == "verified" for r in report.values()
        ), report
    finally:
        await Factory.shutdown()


@pytest.mark.skipif(
    not os.getenv("AH_RECOVERY_FIXTURES"),
    reason="isolated replay requires opt-in local data",
)
def test_recovery(monkeypatch, tmp_path):
    folder = Path(os.environ["AH_RECOVERY_FIXTURES"])
    assert not Path(os.environ["AH_RECOVERY_SUMMARY"]).exists()
    jobs = [
        j
        for j in index(read(os.environ["AH_INTAKE_TEST_MANIFEST"])).values()
        if j["task"] in CASES
    ]
    with temporary_pg(tmp_path / "pg", monkeypatch) as (_, url):
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
        asyncio.run(sample(url, jobs, folder, monkeypatch))
