"""End-to-end same-day rerun and cold-start tests via formal production entrypoint."""

from datetime import date, datetime
import json
import os
from pathlib import Path
import tempfile
from unittest.mock import AsyncMock, Mock

import asyncpg
import psycopg2
import pytest
import requests

from alphahome.common.task_system import UnifiedTaskFactory
from alphahome.fetchers.sources import issuer_valuation as issuer_src
from alphahome.fetchers.tasks.macro import issuer_valuation_monthly as issuer_mod
from alphahome.fetchers.tasks.macro import wind_p0_observation as wind_mod
from alphahome.fetchers.sources.wind.wind_excel import _snapshots as wind_snapshots
from scripts.production.data_updaters.tushare import (
    data_collection_smart_update_production as production,
)
from test_nas_security_isolated import temporary_pg

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in PostgreSQL"
)


class _AsyncPGAdapter:
    def __init__(self, url: str):
        self.connection_string = url
        self._pool = None

    async def connect(self):
        self._pool = await asyncpg.create_pool(self.connection_string, min_size=1, max_size=2)

    async def close(self):
        if self._pool is not None:
            await self._pool.close()

    async def fetch(self, sql, *args):
        async with self._pool.acquire() as conn:
            return await conn.fetch(sql, *args)

    async def fetch_one(self, sql, *args):
        async with self._pool.acquire() as conn:
            return await conn.fetchrow(sql, *args)

    async def execute(self, sql, *args):
        async with self._pool.acquire() as conn:
            return await conn.execute(sql, *args)

    def transaction(self):
        return _AsyncPGTransaction(self._pool)

    async def table_exists(self, _target):
        return True

    async def check_table_exists(self, _schema, _table):
        return True

    async def ensure_table_schema_compatible(self, _target):
        return None


class _AsyncPGTransaction:
    def __init__(self, pool):
        self._pool = pool
        self._conn = None
        self._tx = None

    async def __aenter__(self):
        self._conn = await self._pool.acquire()
        self._tx = self._conn.transaction()
        await self._tx.start()
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                await self._tx.commit()
            else:
                await self._tx.rollback()
        finally:
            await self._pool.release(self._conn)


def _issuer_row(series: str, as_of: date, observed: datetime):
    base = dict(
        name=issuer_src.SOURCES[series][0],
        url=issuer_src.SOURCES[series][1],
        as_of=as_of.isoformat(),
        pe=18.5,
        pe_fwd=14.2,
        pb=2.6,
        dividend_pct=2.1,
        sha256="a" * 64,
        observed_at=observed.isoformat(),
    )
    if series == "SXXP":
        base["pe_ex_negative"] = 17.4
        base["pe_fwd_ex_negative"] = 14.0
    return issuer_src.normalize(series, base)


@pytest.mark.asyncio
async def test_issuer_same_day_two_independent_instances_via_formal_entrypoint(
    monkeypatch, tmp_path
):
    end = issuer_mod.cutoff()
    prior_month_end = end.replace(day=1) - (end - end.replace(day=1)).__class__(days=1)
    observed = datetime.now(issuer_src.SH)

    with tempfile.TemporaryDirectory(prefix="alphahome-issuer-") as folder:
        with temporary_pg(Path(folder) / "pg", monkeypatch) as (_, url):
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
            with psycopg2.connect(url) as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("CREATE SCHEMA IF NOT EXISTS rawdata")
                    cur.execute(
                        (
                            ROOT
                            / "scripts/production/migrations/20261224_issuer_valuation_monthly.sql"
                        ).read_text(encoding="utf-8")
                    )
                    cur.execute(
                        (
                            ROOT
                            / "scripts/production/migrations/20261225_issuer_attempt_outcome.sql"
                        ).read_text(encoding="utf-8")
                    )

            db = _AsyncPGAdapter(url)
            await db.connect()
            try:
                calls = []

                def fake_download(series):
                    calls.append(series)
                    if series == "SXXP":
                        return _issuer_row("SXXP", end, observed)
                    if series == "892400":
                        return _issuer_row("892400", prior_month_end, observed)
                    raise requests.exceptions.Timeout(f"{series} timeout")

                monkeypatch.setattr(issuer_mod, "download", fake_download)
                created = []

                async def make_task(task_name, update_type):
                    assert task_name == issuer_mod.IssuerValuationMonthly.name
                    inst = issuer_mod.IssuerValuationMonthly(db_connection=db, update_type=update_type)
                    inst._ensure_table_exists = AsyncMock()
                    created.append(inst)
                    return inst

                monkeypatch.setattr(
                    UnifiedTaskFactory,
                    "_task_registry",
                    {issuer_mod.IssuerValuationMonthly.name: issuer_mod.IssuerValuationMonthly},
                )
                monkeypatch.setattr(UnifiedTaskFactory, "create_task_instance", make_task)

                # Run 1: STOXX commits, 892400 vendor_no_new_data, 991000 & 891800 timeout after claim
                runner1 = production.DataCollectionProductionUpdater(
                    max_workers=1,
                    max_retries=1,
                    retry_delay=0,
                    task_names=[issuer_mod.IssuerValuationMonthly.name],
                    db_manager=db,
                    manage_factory_lifecycle=False,
                    receipt_dir=tmp_path / "receipts1",
                )
                runner1.initialize = AsyncMock(return_value=True)
                runner1.get_fetch_tasks = AsyncMock(
                    return_value=[issuer_mod.IssuerValuationMonthly.name]
                )
                ok1 = await runner1.run_production_update()
                assert ok1 is False
                assert runner1.last_results[0]["status"] == "partial_success"
                assert runner1.last_results[0]["result"]["rows"] == 1
                assert len(calls) == 4

                # Run 2: brand new independent instance on same day
                runner2 = production.DataCollectionProductionUpdater(
                    max_workers=1,
                    max_retries=1,
                    retry_delay=0,
                    task_names=[issuer_mod.IssuerValuationMonthly.name],
                    db_manager=db,
                    manage_factory_lifecycle=False,
                    receipt_dir=tmp_path / "receipts2",
                )
                runner2.initialize = AsyncMock(return_value=True)
                runner2.get_fetch_tasks = AsyncMock(
                    return_value=[issuer_mod.IssuerValuationMonthly.name]
                )
                ok2 = await runner2.run_production_update()
                assert len(created) == 2 and created[0] is not created[1]
                assert ok2 is False
                assert runner2.last_results[0]["status"] == "needs_review"
                assert runner2.last_results[0]["result"]["failed_batches"] == 2
                assert runner2.batch_outcome["blocking_tasks"] == [
                    issuer_mod.IssuerValuationMonthly.name
                ]
                assert len(calls) == 4  # zero duplicate requests

                receipt2 = json.loads(runner2.receipt_path.read_text(encoding="utf-8"))
                assert receipt2["collection_success"] is False
                assert receipt2["results"][0]["status"] == "needs_review"
                assert receipt2["results"][0]["pending_review_count"] == 2

                # Verify DB state: only SXXP inserted; 892400 has vendor_no_new_data; 991000/891800 NULL
                with psycopg2.connect(url) as conn, conn.cursor() as cur:
                    cur.execute(
                        "SELECT series_id FROM issuer.global_index_valuation_monthly ORDER BY series_id"
                    )
                    assert cur.fetchall() == [("SXXP",)]
                    cur.execute(
                        "SELECT series_id, outcome FROM issuer.valuation_attempt ORDER BY series_id"
                    )
                    assert cur.fetchall() == [
                        ("891800", None),
                        ("892400", "vendor_no_new_data"),
                        ("991000", None),
                        ("SXXP", "committed"),
                    ]

                # When remaining two claims are confirmed vendor_no_new_data, Run 3 passes cleanly
                with psycopg2.connect(url) as conn:
                    conn.autocommit = True
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE issuer.valuation_attempt SET outcome='vendor_no_new_data', completed_at=now() WHERE outcome IS NULL"
                        )
                runner3 = production.DataCollectionProductionUpdater(
                    max_workers=1,
                    max_retries=1,
                    retry_delay=0,
                    task_names=[issuer_mod.IssuerValuationMonthly.name],
                    db_manager=db,
                    manage_factory_lifecycle=False,
                    receipt_dir=tmp_path / "receipts3",
                )
                runner3.initialize = AsyncMock(return_value=True)
                runner3.get_fetch_tasks = AsyncMock(
                    return_value=[issuer_mod.IssuerValuationMonthly.name]
                )
                ok3 = await runner3.run_production_update()
                assert ok3 is True
                assert runner3.last_results[0]["status"] == "expected_no_data"
                assert len(calls) == 4
            finally:
                await db.close()


@pytest.mark.asyncio
async def test_wind_p0_cold_start_claimed_without_cache_blocks_batch(monkeypatch, tmp_path):
    end = date(2026, 12, 31)
    now = datetime(2027, 1, 25, 18, tzinfo=wind_mod.SH)
    monkeypatch.setattr(wind_mod, "CACHE", tmp_path / "wind_cache")
    (tmp_path / "wind_cache").mkdir()
    monkeypatch.setattr(wind_mod, "now_sh", lambda: now)
    monkeypatch.setattr(
        wind_snapshots, "_request", Mock(side_effect=AssertionError("live request"))
    )

    with tempfile.TemporaryDirectory(prefix="alphahome-windp0-") as folder:
        with temporary_pg(Path(folder) / "pg", monkeypatch) as (_, url):
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
            with psycopg2.connect(url) as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("CREATE SCHEMA rawdata; CREATE SCHEMA wind;")
                    cur.execute(
                        """
                        CREATE TABLE rawdata.others_calendar(exchange text, cal_date date, is_open integer);
                        CREATE TABLE rawdata.global_exchange_sessions(series_id varchar(48), date date);
                        CREATE TABLE rawdata.index_global(ts_code text, trade_date date, close double precision);
                        CREATE TABLE rawdata.global_reference_indices(series_id text, date date, value double precision);
                        CREATE TABLE rawdata.global_asset_history(series_id text, date date, value double precision);
                        CREATE TABLE rawdata.macro_bond_rate(country text, term text, date date, yield double precision);
                        """
                    )
                    cur.execute(
                        (
                            ROOT / "scripts/production/migrations/20261224_wind_p0.sql"
                        ).read_text(encoding="utf-8")
                    )
                    # Allow all 4 groups in p0_definition and p0_request
                    cur.execute(
                        "ALTER TABLE wind.p0_definition DROP CONSTRAINT p0_definition_profile_check"
                    )
                    cur.execute(
                        "ALTER TABLE wind.p0_request DROP CONSTRAINT p0_request_check1"
                    )
                    # Seed SSE full December calendar with 2026-12-31 open
                    cur.execute(
                        "INSERT INTO rawdata.others_calendar SELECT 'SSE', d::date, 1 FROM generate_series('2026-12-01'::date, '2026-12-31'::date, '1 day') d"
                    )
                    # Seed definitions for all 4 profiles matching snapshot_plan
                    for group in wind_mod.BUDGET:
                        plan = wind_mod.wind_excel.snapshot_plan(group, end)
                        for cell in plan["cells"]:
                            cur.execute(
                                "INSERT INTO wind.p0_definition(profile,code,field,title,unit,api) VALUES(%s,%s,%s,%s,%s,%s)",
                                (group, cell["code"], cell["field"], cell["field"], cell["unit"], plan["api"]),
                            )
                    # Pre-populate cold-start unfinished claim for bond_risk (0 rows in p0_observation, no .json cache)
                    cur.execute(
                        "INSERT INTO wind.p0_request(profile,month_end,obs_date,expected_values,requested_at) VALUES('bond_risk',%s,%s,4,%s)",
                        (end, end, now),
                    )

            db = _AsyncPGAdapter(url)
            await db.connect()
            try:
                snap_calls = []

                def fake_snapshot(*args, **kwargs):
                    snap_calls.append((args, kwargs))
                    raise AssertionError("must never re-call Wind after unfinished claim")

                monkeypatch.setattr(wind_mod.wind_excel, "snapshot", fake_snapshot)

                async def make_task(task_name, update_type):
                    inst = wind_mod.WindP0Observation(db_connection=db, update_type=update_type)
                    inst._ensure_table_exists = AsyncMock()
                    return inst

                monkeypatch.setattr(
                    UnifiedTaskFactory,
                    "_task_registry",
                    {wind_mod.WindP0Observation.name: wind_mod.WindP0Observation},
                )
                monkeypatch.setattr(UnifiedTaskFactory, "create_task_instance", make_task)

                runner = production.DataCollectionProductionUpdater(
                    max_workers=1,
                    max_retries=1,
                    retry_delay=0,
                    task_names=[wind_mod.WindP0Observation.name],
                    db_manager=db,
                    manage_factory_lifecycle=False,
                    receipt_dir=tmp_path / "wind_receipt",
                )
                runner.initialize = AsyncMock(return_value=True)
                runner.get_fetch_tasks = AsyncMock(
                    return_value=[wind_mod.WindP0Observation.name]
                )
                ok = await runner.run_production_update()
                assert ok is False
                assert runner.last_results[0]["status"] == "needs_review"
                assert runner.last_results[0]["result"]["failed_batches"] == 1
                assert runner.batch_outcome["blocking_tasks"] == [
                    wind_mod.WindP0Observation.name
                ]
                assert snap_calls == []
                receipt = json.loads(runner.receipt_path.read_text(encoding="utf-8"))
                assert receipt["collection_success"] is False
                assert receipt["results"][0]["status"] == "needs_review"
                with psycopg2.connect(url) as conn, conn.cursor() as cur:
                    cur.execute("SELECT count(*) FROM wind.p0_observation")
                    assert cur.fetchone() == (0,)
            finally:
                await db.close()
