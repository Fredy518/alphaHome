from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.macro import bitcoin_spot_daily as btc


def epoch(day):
    return int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp())


def test_beijing_monday_before_0800_has_no_completed_sunday_candle():
    bj = timezone(timedelta(hours=8))
    start, end = "20261127", "20261130"
    assert btc.completed_window(start, end, datetime(2026,11,30,7,59,tzinfo=bj))[1] == date(2026,11,28)
    assert btc.completed_window(start, end, datetime(2026,11,30,8,tzinfo=bj))[1] == date(2026,11,29)


@pytest.mark.asyncio
async def test_coinbase_windows_cover_weekends_and_do_not_overlap():
    task = object.__new__(btc.CoinbaseBitcoinDaily)
    windows = await task.get_batch_list(start_date="20150101", end_date="20160731")
    assert windows[0]["start"] == date(2015,7,20)
    assert windows[-1]["end"] == date(2016,7,31)
    assert all((w["end"]-w["start"]).days < 280 for w in windows)
    assert all(a["end"] + btc.DAY == b["start"] for a,b in zip(windows,windows[1:]))


@pytest.mark.asyncio
async def test_coinbase_decodes_ohlcv_and_clips_server_extras(monkeypatch):
    day = date(2026,11,29)
    candles = [[epoch(day+offset*btc.DAY), 95,110,99,107,2.5] for offset in (1,0,-1)]
    mock = Mock(return_value=Mock(json=Mock(return_value=candles)))
    monkeypatch.setattr(btc.requests,"get",mock)
    task = object.__new__(btc.CoinbaseBitcoinDaily)
    result = await task.fetch_batch({"start":day, "end":day})
    assert result.to_dict("records") == [dict(date=day,open=99,high=110,low=95,close=107,volume=2.5)]


@pytest.mark.parametrize("problem",["duplicate","gap","inverted","nan","not_midnight"])
def test_bad_candles_block_a_batch(problem):
    day = date(2026,11,28)
    rows = [[epoch(day+n*btc.DAY),100,105,95,102,5] for n in (0,1)]
    if problem == "duplicate":
        rows[1][0] = rows[0][0]
    elif problem == "gap":
        rows.pop()
    elif problem == "inverted":
        rows[0][1] = 106
    elif problem == "nan":
        rows[0][-1] = float("nan")
    else:
        rows[0][0] += 1
    with pytest.raises(ValueError):
        btc.candle_frame(rows,day,day+btc.DAY)


@pytest.mark.asyncio
async def test_kraken_ends_at_committed_bar_and_protects_manual_history(monkeypatch):
    day = date(2026,11,29)
    candles = [[epoch(day+n*btc.DAY),"100","110","95","103","99","20",17] for n in (0,1)]
    response = {"error":[], "result":{"XXBTZUSD":candles,"last":epoch(day)}}
    monkeypatch.setattr(btc.requests,"get",Mock(return_value=Mock(json=Mock(return_value=response))))
    task = object.__new__(btc.KrakenBitcoinDaily)
    task.update_type = UpdateTypes.SMART
    data = await task.fetch_batch({"start":day-btc.DAY, "end":day})
    assert list(data.date) == [day] and list(data.volume) == [20]
    with pytest.raises(ValueError,match="Incomplete"):
        await task.fetch_batch({"start":day,"end":day+btc.DAY})
    task.update_type = UpdateTypes.MANUAL
    with pytest.raises(ValueError,match="starts on"):
        await task.fetch_batch({"start":day-btc.DAY,"end":day})
