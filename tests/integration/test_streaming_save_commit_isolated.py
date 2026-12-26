"""Real two-session PostgreSQL 17 tests for streaming save-timeout commit verification."""

from collections import Counter
import os
from pathlib import Path
import tempfile
from unittest.mock import AsyncMock

import asyncpg
import pandas as pd
import psycopg2
import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.base.fetcher_task import FetcherTask
from scripts.production.data_updaters.tushare import (
    data_collection_smart_update_production as production,
)
from test_nas_security_isolated import temporary_pg

pytestmark = pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in PostgreSQL"
)


class _TwoSessionTask(FetcherTask):
    name = "two_session_stream_task"
    table_name = "stream_commit_test"
    primary_keys = ["batch"]
    date_column = "trade_date"
    default_start_date = "20260101"
    schema_def = {
        "batch": {"type": "INTEGER", "constraints": "NOT NULL"},
        "value": {"type": "INTEGER"},
    }

    def supports_incremental_update(self):
        return True

    async def get_batch_list(self, **kwargs):
        return [1, 2, 3]

    async def prepare_params(self, batch):
        return {"batch": batch}

    async def fetch_batch(self, params, stop_event=None):
        self.fetch_counts[params["batch"]] += 1
        b = params["batch"]
        return pd.DataFrame({"batch": [b], "value": [b * 10]})

    async def _save_data(self, data, stop_event=None, ensure_table=True):
        b = int(data["batch"].item())
        v = int(data["value"].item())
        self.save_counts[b] += 1
        return {"rows": await self.db.write_row(b, v)}


class _TwoSessionDB:
    def __init__(self, write_conn, verify_conn, mode):
        self.write_conn = write_conn
        self.verify_conn = verify_conn
        self.mode = mode
        self.pending_tx = None
        self.batch2_attempts = 0

    async def fetch(self, sql, *args):
        return await self.verify_conn.fetch(sql, *args)

    async def get_latest_date(self, task, date_column):
        return None

    async def write_row(self, batch: int, value: int) -> int:
        if batch == 2 and self.batch2_attempts == 0:
            self.batch2_attempts += 1
            error = TimeoutError(self.mode)
            if self.mode == "inflight_then_commit":
                tx = self.write_conn.transaction()
                await tx.start()
                error.write_xid = await self.write_conn.fetchval("SELECT pg_current_xact_id()::text")
                await self.write_conn.execute(
                    "INSERT INTO stream_commit_test(batch, value) VALUES($1, $2)",
                    batch,
                    value,
                )
                self.pending_tx = tx
                raise error
            if self.mode == "rolled_back":
                tx = self.write_conn.transaction()
                await tx.start()
                error.write_xid = await self.write_conn.fetchval("SELECT pg_current_xact_id()::text")
                await self.write_conn.execute(
                    "INSERT INTO stream_commit_test(batch, value) VALUES($1, $2)",
                    batch,
                    value,
                )
                await tx.rollback()
                raise error
            if self.mode == "committed_before_timeout":
                async with self.write_conn.transaction():
                    error.write_xid = await self.write_conn.fetchval("SELECT pg_current_xact_id()::text")
                    await self.write_conn.execute(
                        "INSERT INTO stream_commit_test(batch, value) VALUES($1, $2)",
                        batch,
                        value,
                    )
                raise error
        async with self.write_conn.transaction():
            await self.write_conn.execute(
                "INSERT INTO stream_commit_test(batch, value) VALUES($1, $2)",
                batch,
                value,
            )
        return 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    ["inflight_then_commit", "rolled_back", "committed_before_timeout"],
)
async def test_two_session_save_timeout_commit_verification_pg(monkeypatch, mode):
    with tempfile.TemporaryDirectory(prefix="alphahome-twosess-") as folder:
        with temporary_pg(Path(folder) / "pg", monkeypatch) as (_, url):
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
            with psycopg2.connect(url) as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute(
                        "CREATE TABLE public.stream_commit_test(batch int primary key, value int)"
                    )

            write_conn = await asyncpg.connect(url)
            verify_conn = await asyncpg.connect(url)
            try:
                db = _TwoSessionDB(write_conn, verify_conn, mode)
                task = _TwoSessionTask(
                    db_connection=db,
                    update_type=UpdateTypes.SMART,
                    task_config={
                        "stream_batches": True,
                        "stream_update_types": ["smart"],
                        "concurrent_limit": 1,
                        "stream_save_batch_size": 1,
                        "max_retries": 1,
                        "continue_on_stream_batch_failure": False,
                    },
                )
                task.fetch_counts = Counter()
                task.save_counts = Counter()
                task.get_full_table_name = lambda: "public.stream_commit_test"

                factory = AsyncMock(return_value=task)
                monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
                runner = production.DataCollectionProductionUpdater(
                    max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
                )
                try:
                    outcome = await runner.execute_task_with_retry(task.name)
                finally:
                    runner.executor.shutdown(wait=True)

                if mode == "inflight_then_commit":
                    # Verify session read 0 rows for batch 2 while write tx was uncommitted
                    seen = await verify_conn.fetch(
                        "SELECT batch, value FROM public.stream_commit_test ORDER BY batch"
                    )
                    assert [(r["batch"], r["value"]) for r in seen] == [(1, 10)]
                    assert outcome["attempts"] == 1
                    assert outcome["result"]["commit_state"] == "ambiguous"
                    assert outcome["result"]["retryable"] is False
                    assert outcome["result"]["rows"] == 1
                    assert outcome["result"]["saved_batches"] == 1
                    assert task.save_counts == {1: 1, 2: 1}  # NO second write!
                    # Now commit the original in-flight transaction
                    await db.pending_tx.commit()
                    rows = await verify_conn.fetch(
                        "SELECT batch, value FROM public.stream_commit_test ORDER BY batch"
                    )
                    assert [(r["batch"], r["value"]) for r in rows] == [(1, 10), (2, 20)]
                elif mode == "rolled_back":
                    assert outcome["status"] == "success"
                    assert outcome["attempts"] == 2
                    assert outcome["result"]["rows"] == 3
                    assert outcome["result"]["saved_batches"] == 3
                    assert task.save_counts == {1: 1, 2: 2, 3: 1}
                    rows = await verify_conn.fetch(
                        "SELECT batch, value FROM public.stream_commit_test ORDER BY batch"
                    )
                    assert [(r["batch"], r["value"]) for r in rows] == [(1, 10), (2, 20), (3, 30)]
                else:
                    assert outcome["status"] == "success"
                    assert outcome["attempts"] == 2
                    assert outcome["result"]["rows"] == 3
                    assert outcome["result"]["saved_batches"] == 3
                    assert task.save_counts == {1: 1, 2: 1, 3: 1}
                    assert task.fetch_counts == {1: 1, 2: 1, 3: 1}
                    rows = await verify_conn.fetch(
                        "SELECT batch, value FROM public.stream_commit_test ORDER BY batch"
                    )
                    assert [(r["batch"], r["value"]) for r in rows] == [(1, 10), (2, 20), (3, 30)]
            finally:
                if db.pending_tx is not None:
                    try:
                        await db.pending_tx.rollback()
                    except Exception:
                        pass
                await write_conn.close()
                await verify_conn.close()


@pytest.mark.asyncio
async def test_dbmanager_rollback_retries_even_with_existing_integer_rows(monkeypatch):
    """The real production transaction manager must report rollback, even on an upsert."""
    from alphahome.common.db_manager import create_async_manager

    with tempfile.TemporaryDirectory(prefix="alphahome-managed-") as folder:
        with temporary_pg(Path(folder) / "pg", monkeypatch) as (_, url):
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
            db = create_async_manager(url)
            await db.connect()
            try:
                await db.execute("CREATE TABLE stream_commit_test(batch int PRIMARY KEY, value bigint)")
                for old in (None, 2_000_000_000, 2_000_000_001):
                    await db.execute("TRUNCATE stream_commit_test")
                    if old is not None:
                        await db.execute("INSERT INTO stream_commit_test VALUES(2, $1)", old)

                    class RealTask(_TwoSessionTask):
                        async def _determine_date_range(self):
                            return {"start_date": "20261201", "end_date": "20261202"}

                        async def fetch_batch(self, params, stop_event=None):
                            b = params["batch"]
                            self.fetch_counts[b] += 1
                            value = 2_000_000_001 if b == 2 else b * 10
                            return pd.DataFrame({"batch": [b], "value": [value]})

                        async def _save_data(self, data, stop_event=None, ensure_table=True):
                            b = int(data["batch"].item())
                            self.save_counts[b] += 1
                            async with self.db.transaction() as conn:
                                await conn.execute(
                                    "INSERT INTO stream_commit_test VALUES($1,$2) "
                                    "ON CONFLICT(batch) DO UPDATE SET value=excluded.value",
                                    b, int(data["value"].item()),
                                )
                                if b == 2 and self.save_counts[b] == 1:
                                    raise TimeoutError("rollback inside transaction")
                            return {"rows": 1}

                    task = RealTask(db_connection=db, update_type=UpdateTypes.SMART, task_config={
                        "stream_batches": True, "stream_update_types": ["smart"],
                        "concurrent_limit": 1, "stream_save_batch_size": 1, "max_retries": 1,
                    })
                    task.get_full_table_name = lambda: "public.stream_commit_test"
                    task.fetch_counts, task.save_counts = Counter(), Counter()
                    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance",
                                        AsyncMock(return_value=task))
                    runner = production.DataCollectionProductionUpdater(
                        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
                    )
                    try:
                        outcome = await runner.execute_task_with_retry(task.name)
                        assert runner.evaluate_batch([task.name], [outcome])
                    finally:
                        runner.executor.shutdown(wait=True)
                    assert outcome["attempts"] == 2
                    assert task.save_counts == {1: 1, 2: 2, 3: 1}
                    rows = await db.fetch("SELECT batch, value FROM stream_commit_test ORDER BY batch")
                    assert [tuple(row) for row in rows] == [(1, 10), (2, 2_000_000_001), (3, 30)]

                # Exercise the real bulk path too. Lose the ACK only after
                # PostgreSQL has committed the COPY + UPSERT transaction.
                from asyncpg.transaction import Transaction
                from alphahome.common.stream_commit import track_stream_write

                original_exit = Transaction.__aexit__
                async def lost_ack(tx, exc_type, exc, tb):
                    await original_exit(tx, exc_type, exc, tb)
                    if exc_type is None:
                        raise TimeoutError("lost COMMIT response")

                frame = pd.DataFrame({"batch": [4], "value": [40]})
                with monkeypatch.context() as mp:
                    mp.setattr(Transaction, "__aexit__", lost_ack)
                    with pytest.raises(TimeoutError, match="lost COMMIT") as caught:
                        with track_stream_write(db) as evidence:
                            await db.upsert(frame, "public.stream_commit_test", ["batch"], ["value"])
                assert await task._verify_stream_save_commit(
                    frame, [4], save_exc=caught.value, evidence=evidence
                ) == "committed"
                assert await db.fetch_val("SELECT value FROM stream_commit_test WHERE batch=4") == 40
            finally:
                await db.close()
