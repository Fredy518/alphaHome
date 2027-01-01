"""PostgreSQL 17 on a private loopback port. No live feed or configured DBs."""

import asyncio
import os

import pandas as pd
import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.common.db_manager import DBManager
from alphahome.fetchers.sources.tinysoft.minute_store import MinuteDB
from alphahome.fetchers.tasks.stock.tinysoft_stock_minute import TinySoftStockMinuteTask
from alphahome.fetchers.tasks.fund.tinysoft_fund_minute import TinySoftFundMinuteTask
from alphahome.fetchers.tasks.index.tinysoft_index_minute import TinySoftIndexMinuteTask
from test_nas_security_isolated import temporary_pg
from scripts.production import tinysoft_minute as cli

pytestmark = pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in isolated PostgreSQL"
)


class Feed:
    def __init__(self):
        self.calls = 0
        self.closed = False
        self.price = 10.5

    async def query_panel(self, *, stocks, begin_time, **kwargs):
        self.calls += 1
        return pd.DataFrame(
            [
                dict(
                    StockID=code,
                    date=begin_time[:10] + " 09:31:00",
                    open=10,
                    high=12,
                    low=9,
                    close=self.price,
                    vol=1200,
                    amount=18000.07,
                )
                for code in stocks
            ]
        )

    async def close(self):
        self.closed = True

    async def query(self, *, stock, **kwargs):
        return await self.query_panel(stocks=[stock], **kwargs)


class IntermittentFeed(Feed):
    def __init__(self):
        super().__init__()
        self.days = []
        self.first_saved = asyncio.Event()

    async def query(self, *, stock, begin_time, **kwargs):
        day = begin_time[:10]
        self.days.append(day)
        if day == "2027-01-01" and self.days.count(day) == 1:
            # This case specifically tests a timeout *after* the first commit.
            # Two ready futures can otherwise be consumed in either order.
            await asyncio.wait_for(self.first_saved.wait(), timeout=15)
            raise TimeoutError("isolated one-shot timeout")
        return await super().query(stock=stock, begin_time=begin_time, **kwargs)


def build(cls, ref, feed, **config):
    return cls(
        db_connection=ref,
        api=feed,
        tinysoft_config={"mode": "opi"},
        task_config={"max_retries": 0, **config},
        update_type=UpdateTypes.MANUAL,
        start_date="20261231",
        end_date="20270101",
    )


@pytest.mark.asyncio
async def test_minute_install_routing_and_partition_replay(tmp_path, monkeypatch):
    with temporary_pg(tmp_path / "cluster", monkeypatch) as (source, target):
        ref = DBManager(source, mode="async")
        await ref.connect()
        try:
            async with ref.pool.acquire() as c:
                await c.execute(
                    """CREATE SCHEMA tushare;
                    CREATE TABLE tushare.index_basic(ts_code text);
                    INSERT INTO tushare.index_basic VALUES ('000300.SH'),('399001.SZ');
                    CREATE TABLE tushare.fund_basic(ts_code text);
                    INSERT INTO tushare.fund_basic VALUES ('510300.SH');
                    CREATE SCHEMA tinysoft;
                    CREATE TABLE tinysoft.stock_minute(id int);
                    INSERT INTO tinysoft.stock_minute VALUES (11)"""
                )
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", target)
            monkeypatch.setenv("ALPHAHOME_MINUTE_DATABASE_URL", target)
            monkeypatch.setattr(
                "alphahome.fetchers.sources.tinysoft.minute_store.get_database_url", lambda: source
            )
            store = MinuteDB(target, source)
            try:
                with pytest.raises(RuntimeError, match="未初始化|不是已初始化"):
                    await store.prepare()
                async with store.pool.acquire() as c:
                    assert await c.fetchval("select to_regnamespace('rawdata')") is None
                for cmd in ("init", "init", "check"):
                    assert (await cli.run(cli.arguments([cmd])))["status"] == "success"
                for cls, expected in (
                    (TinySoftStockMinuteTask, 2),
                    (TinySoftFundMinuteTask, 2),
                    (TinySoftIndexMinuteTask, 4),
                ):
                    feed = Feed()
                    task = build(cls, ref, feed)
                    args = {"ts_codes": ["000001.SZ"]} if cls is TinySoftStockMinuteTask else {}
                    for price in (10.5, 11):
                        feed.price = price
                        result = await task.execute(**args)
                        assert result["status"] == "success", result
                        assert feed.closed and task.db.pool is None
                        assert ref.pool is not None
                    async with store.pool.acquire() as c:
                        table = task.table_name
                        rows = await c.fetch(
                            f"""SELECT tableoid::regclass::text as part,close,volume,amount
                                    FROM tinysoft.{table} ORDER BY trade_time"""
                        )
                        assert len(rows) == expected
                        assert {r["part"] for r in rows} == {
                            f"tinysoft.{table}_202612",
                            f"tinysoft.{table}_202701",
                        }
                        assert all(
                            r["close"] == 11 and float(r["amount"]) == 18.00007 for r in rows
                        )
                        assert sorted(r["volume"] for r in rows) == (
                            [12, 12, 1200, 1200] if expected == 4 else [12, 12]
                        )
                        assert await c.fetchval(f"select count(*) from rawdata.{table}") == expected
                async with ref.pool.acquire() as c:
                    assert await c.fetchval("select id from tinysoft.stock_minute") == 11
                    assert not await c.fetchval("select to_regclass('tinysoft.index_minute')")
                async with store.pool.acquire() as c:
                    assert not await c.fetchval("select to_regnamespace('tushare')")
                    # Clock at exactly midnight belongs to the next month.
                    edges = await c.fetch(
                        """SELECT pg_get_expr(relpartbound,oid) FROM pg_class
                       WHERE oid='tinysoft.stock_minute_202612'::regclass"""
                    )
                    assert (
                        edges[0][0]
                        == "FOR VALUES FROM ('2026-12-01 00:00:00') TO ('2027-01-01 00:00:00')"
                    )
                # Latest-date checks must never consult the daily heap (no trade_time).
                assert str(await store.get_latest_date(task, "trade_time")).startswith("2027-01-01")
                feed = IntermittentFeed()
                streaming = build(
                    TinySoftStockMinuteTask,
                    ref,
                    feed,
                    stream_batches=True,
                    stream_update_types=[UpdateTypes.MANUAL],
                    stream_save_batch_size=1,
                )
                persist = streaming._save_data

                async def signal_commit(*args, **kwargs):
                    result = await persist(*args, **kwargs)
                    feed.first_saved.set()
                    return result

                monkeypatch.setattr(streaming, "_save_data", signal_commit)
                first = await streaming.execute(ts_codes=["600000.SH"])
                assert feed.first_saved.is_set()
                assert (
                    first["status"] == "partial_success" and first["retryable_failed_batches"] == 1
                ), first
                assert streaming.db.pool is None
                resumed = await streaming.resume_failed_stream_batches()
                assert resumed["status"] == "success", resumed
                assert sorted(feed.days) == ["2026-12-31", "2027-01-01", "2027-01-01"]
                assert streaming.db.pool is None
                async with store.pool.acquire() as c:
                    assert (
                        await c.fetchval(
                            "select count(*) from tinysoft.stock_minute where ts_code='600000.SH'"
                        )
                        == 2
                    )
                # Force the real CLI route through a fake provider, with no daily connection.
                monkeypatch.setattr(
                    TinySoftStockMinuteTask, "_build_api_from_config", lambda self: Feed()
                )
                monkeypatch.setattr(cli, "get_task_config", lambda name: {})
                result = await cli.run(
                    cli.arguments(
                        [
                            "run",
                            "stock",
                            "--codes",
                            "000001.SZ",
                            "--start",
                            "20261231",
                            "--end",
                            "20270101",
                        ]
                    )
                )
                assert result["status"] == "success" and result["rows"] == 2, result
                # Two writers discover the same new month at once.
                frame = pd.DataFrame(
                    {
                        "trade_time": ["2024-02-29 09:31", "2024-03-01 09:31"],
                        "trade_date": ["2024-02-29", "2024-03-01"],
                    }
                )
                await asyncio.gather(
                    *(store.ensure_months("stock_minute", frame) for _ in range(2))
                )
                async with store.pool.acquire() as c:
                    assert (
                        await c.fetchval(
                            """SELECT count(*) FROM pg_inherits
                        WHERE inhparent='tinysoft.stock_minute'::regclass"""
                        )
                        == 4
                    )
                    await c.execute("CREATE TABLE tinysoft.stock_minute_202404(x int)")
                with pytest.raises(RuntimeError, match="分区归属"):
                    await store.ensure_months(
                        "stock_minute",
                        pd.DataFrame(
                            {"trade_time": ["2024-04-01 09:31"], "trade_date": ["2024-04-01"]}
                        ),
                    )
                async with store.pool.acquire() as c:
                    await c.execute(
                        """CREATE OR REPLACE VIEW rawdata.stock_minute AS
                        SELECT * FROM tinysoft.stock_minute WHERE false"""
                    )
                with pytest.raises(RuntimeError, match="migration_required"):
                    await store.prepare(initialize=True)
                async with store.pool.acquire() as c:
                    assert await c.fetchval("select count(*) from tinysoft.stock_minute") == 4
                    assert await c.fetchval("select count(*) from rawdata.stock_minute") == 0
                    await c.execute("CREATE SCHEMA ah_mirror")
                with pytest.raises(RuntimeError, match="镜像"):
                    await store.prepare(initialize=True)
            finally:
                await store.close()
            # Simulate a mistaken destination that has an ordinary legacy heap.
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", source)
            monkeypatch.setattr(
                "alphahome.fetchers.sources.tinysoft.minute_store.get_database_url", lambda: None
            )
            old = MinuteDB(source)
            try:
                with pytest.raises(RuntimeError, match="拒绝自动迁移"):
                    await old.prepare(initialize=True)
                async with ref.pool.acquire() as c:
                    assert await c.fetchval("select id from tinysoft.stock_minute") == 11
                    assert not await c.fetchval("select to_regclass('tinysoft.fund_minute')")
            finally:
                await old.close()
        finally:
            await ref.close()
