from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.macro.allocation_markets import KeyedSeriesTask, YahooAllocationETF, yahoo_frame


@pytest.mark.asyncio
async def test_dollar_index_waits_for_its_own_session_close(monkeypatch):
    from alphahome.fetchers.tasks.macro import allocation_sources as sources

    ny = ZoneInfo("America/New_York")
    def stamp(day, hour, minute=0):
        return int(datetime(2026, 12, day, hour, minute, tzinfo=ny).timestamp())

    payload = {
        "meta": {"symbol": "DX-Y.NYB", "exchangeTimezoneName": ny.key,
                 "currentTradingPeriod": {"regular": {"start": stamp(8, 0), "end": stamp(8, 23, 59)}}},
        "timestamp": [stamp(7, 0), stamp(8, 0), stamp(8, 20, 58)],
        "indicators": {"quote": [{"close": [104.64, 104.74, 104.71]}]},
    }
    monkeypatch.setattr(sources, "datetime", Mock(wraps=datetime))
    sources.datetime.now.return_value = datetime(2026, 12, 8, 21, tzinfo=ny)
    monkeypatch.setattr(sources, "yahoo_history", lambda *args: payload)
    params = dict(symbol="DX-Y.NYB", start_date="20261207", end_date="20261209")
    frame = await sources.YahooGlobalReference.fetch_batch(None, params)
    assert list(zip(frame.date, frame.value)) == [(date(2026, 12, 7),104.64)]
    # Conflicting bars for a completed session still require investigation.
    sources.datetime.now.return_value = datetime(2026, 12, 9, 8, tzinfo=ny)
    with pytest.raises(ValueError, match="Duplicate observation dates"):
        await sources.YahooGlobalReference.fetch_batch(None, params)

    payload["meta"]["currentTradingPeriod"]["regular"] = {"start": stamp(8, 9, 30), "end": stamp(8, 16)}
    payload["meta"]["regularMarketTime"] = stamp(8, 20, 58)
    payload["timestamp"][1] = stamp(8, 9, 30)
    frame = await sources.YahooGlobalReference.fetch_batch(None, params)
    assert list(zip(frame.date, frame.value)) == [(date(2026, 12, 7),104.64),(date(2026, 12, 8),104.74)]


def test_yahoo_distributions_are_distinct_from_split_adjusted_close():
    a, b = [int(datetime(2020, 2, day, 15, tzinfo=timezone.utc).timestamp()) for day in (3,4)]
    response = {"meta":{"exchangeTimezoneName":"America/New_York","currency":"USD","instrumentType":"ETF","symbol":"TEST"},
                "timestamp":[a,b], "indicators":{"quote":[{"close":[50,49]}],"adjclose":[{"adjclose":[49,49]}]},
                "events":{"dividends":{"d":{"date":b,"amount":1}}, "splits":{"s":{"date":a,"numerator":2,"denominator":1}}}}
    values = yahoo_frame(response,"20200201","20200228",etf=True)
    assert list(values.value) == [50,49]
    assert list(values.adjusted_close) == [49,49]
    assert pd.isna(values.iloc[0].distribution) and values.iloc[1].distribution == 1
    assert values.iloc[0].split_ratio == 2 and pd.isna(values.iloc[1].split_ratio)
    response["events"]["dividends"]["d"]["date"] = a - 86400
    with pytest.raises(ValueError,match="without a bar"):
        yahoo_frame(response,"20200201","20200228",etf=True)


@pytest.mark.asyncio
async def test_new_symbol_backfills_without_rewinding_other_symbols():
    task = Mock(update_type=UpdateTypes.SMART,symbols=["OLD","NEW"],smart_lookback_days=10)
    task.db.fetch = AsyncMock(return_value=[{"series_id":"OLD","last":date(2024,3,20)}])
    splits = await KeyedSeriesTask.get_batch_list(task,start_date="19930101",end_date="20240320")
    assert [(w["symbol"],w["start_date"]) for w in splits] == [("OLD","20240310"),("NEW","19930101")]


@pytest.mark.asyncio
async def test_yahoo_rebased_distribution_reloads_full_series(monkeypatch):
    import alphahome.fetchers.tasks.macro.allocation_markets as module

    calls = []
    def history(symbol,start,end,events):
        calls.append(start)
        return {"from":start}
    def frame(result,start,end,etf):
        return pd.DataFrame({"date":[date(2020,3,2)],"value":[100.0],"adjusted_close":[97.0]})
    monkeypatch.setattr(module,"yahoo_history",history)
    monkeypatch.setattr(module,"yahoo_frame",frame)
    task = Mock(default_start_date="19930101")
    task.db.fetch_one = AsyncMock(return_value={"date":date(2020,3,2),"value":100,"adjusted_close":98})
    await YahooAllocationETF.fetch_batch(task,dict(symbol="SPY",start_date="20200301",end_date="20200310"))
    assert calls == ["20200301","19930101"]


def test_wind_tokyo_history_respects_supported_calendar_boundary(monkeypatch):
    from openpyxl import Workbook
    from alphahome.fetchers.sources.wind.wind_excel import _bridge
    from alphahome.fetchers.tasks.macro import allocation_wind

    def save_fixture(directory, timeout):
        book = Workbook()
        book.active.append([datetime(1970, 1, 5), 144.0, None])
        book.active.append([datetime(1997, 1, 6), 1450.0, None])
        book.save(directory / "response.xlsx")
        book.close()

    monkeypatch.setattr(_bridge, "_run", save_fixture)
    frame = allocation_wind.wsd_batch([dict(code="TPX.GI",field="close",start="1970-01-01",
                                           end="1997-01-10",options="Days=Weekdays",mic="XTKS")])
    assert list(frame.date) == [date(1997,1,6)]


@pytest.mark.asyncio
async def test_calendar_backfill_cannot_create_historical_forecast_snapshots(monkeypatch):
    from alphahome.fetchers.tasks.macro import macro_publication_snapshots as snapshots

    monkeypatch.setattr(snapshots, "get_tushare_token", lambda: pytest.fail("historical request called provider"))
    task = Mock(schema_def=snapshots.EconomicCalendarSnapshots.schema_def)
    frame = await snapshots.EconomicCalendarSnapshots.fetch_batch(task, {"start_date": "20200101", "end_date": "20200102"})
    assert frame.empty
    assert list(frame) == list(task.schema_def)
