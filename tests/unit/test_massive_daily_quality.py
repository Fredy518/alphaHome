import asyncio
from datetime import date
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.fetchers.sources.massive import MassiveAPI, MassiveAPIError
from alphahome.fetchers.sources.massive.equity_test_issues import (
    REVIEWED,
    parse_directory,
)
from alphahome.fetchers.tasks.stock import massive_stock_us_daily as mod


def task(minimum=1):
    api = Mock(spec=MassiveAPI)
    return mod.MassiveStockUsDailyTask(
        db_connection=Mock(), api=api, task_config={"min_daily_records": minimum}
    )


def bar(symbol, day="2026-12-30"):
    time = pd.Timestamp(day, tz="America/New_York").value // 1_000_000
    return dict(T=symbol, o=10, c=11, h=12, l=9, v=345, t=time)


def response(t, *tickers):
    t.api.request = AsyncMock(
        return_value={"adjusted": False, "results": [bar(k) for k in tickers]}
    )


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    monkeypatch.setattr(
        mod.MassiveStockUsDailyTask,
        "now",
        staticmethod(lambda: pd.Timestamp("2027-01-01T07:00:00Z")),
    )
    monkeypatch.setattr(
        mod, "download_directory", lambda _: (date(2026, 12, 31), {"FRESH"}, set())
    )


@pytest.mark.asyncio
async def test_concurrent_batches_use_one_completed_directory(monkeypatch):
    t = task()
    response(t, "TEST", "FRESH")
    load = Mock(return_value=(date(2026, 12, 31), {"FRESH"}, set()))
    monkeypatch.setattr(mod, "download_directory", load)
    results = await asyncio.gather(
        *(t.fetch_batch({"date": "2026-12-30"}) for _ in range(3))
    )
    load.assert_called_once()
    assert all(list(data.ticker) == ["TEST"] for data in results)


@pytest.mark.asyncio
async def test_retain_real_test_etf_and_nonstandard_classes():
    t = task()
    response(t, *REVIEWED, "TEST", "BRK.B", "FRESH", "MTESTX", "ABCpA")
    data = t.process_data(await t.fetch_batch({"date": "2026-12-30"}))
    assert list(data.ticker) == ["TEST", "BRK.B", "MTESTX", "ABCpA"]
    assert len(REVIEWED) == 48


@pytest.mark.asyncio
async def test_replay_and_write_guard_before_snapshot_delete():
    t = task()
    response(t, "TEST", "XL")
    data = await t.fetch_batch({"date": "2026-12-30"})
    data.loc[1, "ticker"] = "NTEST.H"
    assert list(t.process_data(data.copy()).ticker) == ["TEST"]
    with pytest.raises(MassiveAPIError):
        await t._save_to_database(data)
    t.db.pool.acquire.assert_not_called()


@pytest.mark.asyncio
async def test_threshold_applies_per_day_after_filter():
    t = task(2)
    response(t, "TEST", "ZZZTE")
    with pytest.raises(MassiveAPIError):
        await t.fetch_batch({"date": "2026-12-30"})
    frame = pd.DataFrame(
        {
            "trade_date": ["2026-12-29", "2026-12-30", "2026-12-30"],
            "ticker": ["ZZZTE", "NEW", "TEST"],
        }
    )
    with pytest.raises(MassiveAPIError):
        t.process_data(frame)
    response(t, "NTEST", "ZTEST")
    with pytest.raises(MassiveAPIError):
        await t.fetch_batch({"date": "2026-12-30"})


@pytest.mark.asyncio
async def test_fallback_and_directory_reuse_conflict(monkeypatch):
    t = task()
    monkeypatch.setattr(
        mod, "download_directory", Mock(side_effect=ValueError("invalid"))
    )
    response(t, "TEST", "ZFZZT")
    assert list((await t.fetch_batch({"date": "2026-12-30"})).ticker) == ["TEST"]
    t._directory = (date(2026, 12, 31), frozenset(), {"ZFZZT"})
    with pytest.raises(MassiveAPIError):
        await t.fetch_batch({"date": "2026-12-30"})


def test_directory_must_be_recent_and_complete():
    data = "Symbol|Test Issue\n" + "".join(f"R{i}|N\n" for i in range(5100))
    data += "ZZZTA|Y\nTEST|N\nCBO|N\nFile Creation Time: 1231202618:02||"
    day = date(2027, 1, 1)
    assert parse_directory(data, day) == (date(2026, 12, 31), {"ZZZTA"}, {"CBO"})
    for invalid in (
        data.replace("TEST|N", "TEST|Y"),
        data.replace("12312026", "12012026"),
        data.replace("CBO|N", "CBO|X"),
        data[:500],
        data.replace("CBO|N", "TEST|N"),
    ):
        with pytest.raises(ValueError):
            parse_directory(invalid, day)
