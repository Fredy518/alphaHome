from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.fetchers.tasks.fund import share_listings as listing
from alphahome.fetchers.tasks.fund import sse_share_reference as sse


@pytest.mark.asyncio
async def test_508_reits_do_not_certify_sse_etf_coverage(monkeypatch, tmp_path):
    today = pd.Timestamp(listing.shanghai_today())
    frame = pd.DataFrame(
        [("159915.SZ", today, Decimal(100)), ("508000.SH", today, Decimal(37))],
        columns=["ts_code", "trade_date", "fd_share"],
    )
    db = SimpleNamespace(fetch=AsyncMock(side_effect=[[], [("510050.SH",)]]))
    loader = Mock(return_value=({"510050.SH": Decimal(50)}, tmp_path))
    monkeypatch.setattr(sse, "load_sse_reference", loader)
    task = SimpleNamespace(db=db, logger=Mock())
    result = await sse.complete_sse_market(task, frame, today)
    assert set(result.ts_code) == {"159915.SZ", "508000.SH", "510050.SH"}
    assert result.loc[result.ts_code.eq("508000.SH"), "fd_share"].iloc[0] == 37
    assert all("508" in call.args[0] for call in db.fetch.call_args_list)
    assert await sse.complete_sse_market(task, result, today) is result
    loader.assert_called_once()


@pytest.mark.asyncio
async def test_only_recent_traded_new_etf_missing_from_supplier():
    d = date(2026, 12, 31)
    db = SimpleNamespace(
        fetch=AsyncMock(
            return_value=[("158092.SZ", d, None), ("158102.SZ", d, Decimal(102))]
        )
    )
    assert await listing.listing_keys(db, d, d, set(), d + timedelta(days=8)) == {}
    db.fetch.assert_not_awaited()
    x = await listing.listing_keys(db, d, d, {"158102.SZ"}, d + timedelta(days=1))
    assert x == {("158092.SZ", pd.Timestamp(d)): None}
    assert "d.trade_date=b.list_date" in db.fetch.call_args.args[0]


def test_listing_requires_exact_day_and_rejects_overwrite():
    d = pd.Timestamp("20261231")
    fields = ["ts_code", "trade_date", "fd_share"]
    frame = pd.DataFrame([("508001.SH", d, Decimal(5))], columns=fields)
    frame.attrs["audit"] = "dated"
    ref = pd.DataFrame([("158092.SZ", d, Decimal("11661.10"))], columns=fields)
    keys = {("158092.SZ", d): None}
    combined = listing.include_listings(frame, ref, keys, [d])
    assert combined.attrs["audit"] == "dated" and len(combined) == 2
    assert combined.attrs["szse_listing_keys"] == [("158092.SZ", "2026-12-31")]
    with pytest.raises(ValueError, match="missing"):
        listing.include_listings(
            frame, ref.assign(trade_date=d - pd.Timedelta(days=1)), keys, [d]
        )
    with pytest.raises(ValueError, match="conflict"):
        listing.include_listings(frame, ref, {("158092.SZ", d): Decimal(1)}, [d])
    with pytest.raises(ValueError, match="invalid"):
        listing.include_listings(frame, ref, keys, [])
