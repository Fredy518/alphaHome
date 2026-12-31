"""Regressions for the 06:15 collection followed by delayed market evidence."""

from datetime import date, timedelta
from decimal import Decimal
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.fund import sse_share_reference as sse
from alphahome.governance import settlement as settle


def _response(code, amount):
    row = dict(SEC_CODE=code, STAT_DATE=str(date.today()), TOT_VOL=amount)
    return SimpleNamespace(
        raise_for_status=lambda: None,
        content=json.dumps(dict(pageHelp=dict(total=1), result=[row])).encode(),
    )


@pytest.mark.parametrize("value", ["-1.00", "Infinity", "NaN", "1.001"])
def test_bad_totals_still_rejected(value, monkeypatch, tmp_path):
    monkeypatch.setattr(
        sse.requests, "get", Mock(return_value=_response("530080", value))
    )
    with pytest.raises(ValueError, match="duplicate_or_amount"):
        sse.load_sse_reference(date.today(), tmp_path)


async def test_explicit_zero_requires_termination_day_evidence(monkeypatch, tmp_path):
    today = pd.Timestamp(date.today())
    monkeypatch.setattr(
        sse.requests,
        "get",
        Mock(side_effect=[_response("530080", "0"), _response("511880", "112.80")]),
    )
    values, folder = sse.load_sse_reference(today.date(), tmp_path)
    monkeypatch.setattr(sse, "load_sse_reference", lambda day: (values, folder))
    sz = pd.DataFrame(
        [dict(ts_code="159915.SZ", trade_date=today, fd_share=Decimal("10.31"))]
    )
    task = SimpleNamespace(db=Mock(), logger=Mock())
    task.db.fetch = AsyncMock(return_value=[])
    with pytest.raises(ValueError, match="unverified_zero"):
        await sse.complete_sse_market(task, sz, today)
    closed = [("530080.SH",)]
    task.db.fetch = AsyncMock(side_effect=[closed, [], closed])
    with pytest.raises(ValueError, match="previous_active"):
        await sse.complete_sse_market(task, sz, today)
    task.db.fetch = AsyncMock(side_effect=[closed, [], [("511880.SH",)]])
    output = await sse.complete_sse_market(task, sz, today)
    assert output.attrs["sse_terminated_zeroes"] == ["530080.SH"]
    assert output.set_index("ts_code").at["530080.SH", "fd_share"] == 0
    assert len(output) == 3


def test_morning_cutoffs_and_response_gaps_are_distinct():
    morning = settle.global_coverage(
        date(2026, 12, 30),
        expected=["SPX", "FTSE", "N225"],
        requested=["FTSE", "N225"],
        observed=["N225"],
    )
    assert morning["state"] == "pending"
    assert morning["market_not_ready"] == ["SPX"]
    assert morning["source_not_returned"] == ["FTSE"]
    assert morning["retry"] == ["FTSE", "SPX"]
    with pytest.raises(ValueError, match="unrequested"):
        settle.global_coverage(
            date.today(), expected=["SPX"], requested=[], observed=["SPX"]
        )


async def test_retry_requests_only_missing_and_rejects_wrong_day():
    day = settle.datetime.now(settle.TZ).date() - timedelta(days=1)
    stamp = day.strftime("%Y%m%d")
    names = ["SPX", "FTSE", "N225"]
    params = [dict(ts_code=n, start_date=stamp, end_date=stamp) for n in names]
    df = pd.DataFrame([dict(ts_code="FTSE", trade_date=pd.Timestamp(day))])
    t = SimpleNamespace(
        name="tushare_index_global",
        global_index_codes=names,
        get_batch_list=AsyncMock(return_value=params),
        fetch_batch=AsyncMock(return_value=df),
        _process_validate_stream_frame=AsyncMock(
            return_value={"data": df, "validation": True}
        ),
    )
    _, status = await settle.global_session(t, day, names, previous=["SPX", "N225"])
    t.fetch_batch.assert_awaited_once_with(params[1])
    assert status["state"] == "covered"
    df.trade_date += pd.Timedelta(days=1)
    with pytest.raises(ValueError, match="key_drift"):
        await settle.global_session(t, day, names, previous=["SPX", "N225"])


async def test_single_latest_session_only_with_calendar_and_smart():
    day = settle.datetime.now(settle.TZ).date() - timedelta(days=3)
    stamp = day.strftime("%Y%m%d")
    p = dict(start_date=stamp, end_date=stamp)
    df = pd.DataFrame([dict(trade_date=pd.Timestamp(day), ts_code="A")])
    t = SimpleNamespace(
        db=Mock(fetch_one=AsyncMock(return_value=(day, 3))),
        api_name="opt_oi_org",
        update_type=UpdateTypes.SMART,
        get_batch_list=AsyncMock(return_value=[p]),
        sessions=[stamp],
        primary_keys=["trade_date", "ts_code"],
        fetch_batch=AsyncMock(return_value=df),
    )
    assert await settle.option_session(t, day) is df
    t.db.fetch_one.return_value = (day, 2)
    with pytest.raises(ValueError, match="previous_session"):
        await settle.option_session(t, day)
    t.db.fetch_one.return_value = (day + timedelta(days=1), 3)
    with pytest.raises(ValueError, match="previous_session"):
        await settle.option_session(t, day)
    t.update_type = UpdateTypes.MANUAL
    with pytest.raises(ValueError, match="latest_smart_option"):
        await settle.option_session(t, day)
    t.fetch_batch.assert_awaited_once_with(p)
