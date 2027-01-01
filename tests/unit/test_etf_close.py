from datetime import UTC, date, datetime

import pandas as pd
import pytest

from alphahome.fetchers.sources.yahoo import etf_quality as quality
from alphahome.fetchers.tasks.macro import allocation_markets as market
from scripts.production.etf_close import CODES, changes


def test_cross_source_guard():
    from datetime import timedelta

    from scripts.production.etf_close import massive

    rows = [(s, date(2024, 1, 1) + timedelta(days=i), 10.0) for s in CODES for i in range(500)]

    class Cursor:
        def execute(self, *_):
            pass

        def fetchall(self):
            return rows

    assert massive(Cursor(), rows)["URTH"]["n"] == 500
    bad = [("URTH", rows[0][1], 10.02), *rows[1:]]
    with pytest.raises(ValueError, match="Massive"):
        massive(Cursor(), bad)
    with pytest.raises(ValueError, match="Massive"):
        massive(Cursor(), rows[1:])


def history():
    return {
        "meta": {
            "symbol": "URTH",
            "instrumentType": "ETF",
            "currency": "USD",
            "exchangeTimezoneName": "America/New_York",
            "firstTradeDate": 1326378600,
        },
        "timestamp": [1326378600, 1326465000],
        "indicators": {
            "quote": [{"close": [100, 101]}],
            "adjclose": [{"adjclose": [98, 101]}],
        },
        "events": {"dividends": {"1": {"date": 1326465000, "amount": 2}}},
    }


def test_us_calendar_and_clock():
    assert len(set(market.YahooAllocationETF.symbols)) == len(market.ETF_SYMBOLS) == 45
    assert set(CODES) == {"PBUS", "URTH", "IDEV"}
    stamp = datetime(2027, 1, 4, 21, 1, tzinfo=UTC)
    assert quality.latest_close(stamp) == date(2026, 12, 31)
    assert quality.latest_close(stamp.replace(hour=22)) == date(2027, 1, 4)
    assert quality.latest_close(datetime(2026, 7, 6, 21, 15, tzinfo=UTC)) == date(
        2026, 7, 6
    )


def test_missing_close_recovers_entire_series(monkeypatch):
    calls = []

    def load(*args, secondary):
        calls.append(secondary)
        data = history()
        if not secondary:
            data["indicators"]["quote"][0]["close"][0] = None
        return data

    monkeypatch.setattr(market, "yahoo_history", load)
    df, stats = quality.verified_series("URTH", date(2012, 1, 13))
    assert (
        calls == [False, True]
        and stats["endpoint"] == "query2"
        and stats["distributions"] == 1
    )
    assert list(df.adjusted_close) == [98, 101]
    calls.clear()
    with pytest.raises(quality.IncompleteSeries):
        quality.verified_series("URTH", date(2012, 1, 17))
    assert calls == [False, True]


def test_distribution_outside_window_and_orphan():
    data = history()
    data["events"]["dividends"]["old"] = {"date": 1326292200, "amount": 8}
    assert (
        market.yahoo_frame(data, "20120112", "20120113", etf=True).distribution.sum()
        == 2
    )
    data["indicators"]["quote"][0]["close"][1] = None
    with pytest.raises(ValueError, match="without a bar"):
        market.yahoo_frame(data, "20120112", "20120113", etf=True)


def test_bad_adjustment_not_masked_by_fallback(monkeypatch):
    def load(*args, secondary):
        assert not secondary
        r = history()
        r["indicators"]["adjclose"][0]["adjclose"][0] = 100
        return r

    monkeypatch.setattr(market, "yahoo_history", load)
    with pytest.raises(ValueError, match="inconsistent distribution"):
        quality.verified_series("URTH", date(2012, 1, 13))


def test_scope_protection_and_dividend_rebase():
    original = [(s, date(2026, 3, 2), 100.0, 100.0, None, None, None) for s in CODES]
    adjusted = [(s, date(2026, 3, 2), 100.0, 98.0, None, None, None) for s in CODES]
    fresh = [(s, date(2026, 3, 3), 101.0, 101.0, 2.0, None, None) for s in CODES]
    assert changes([], original) == (original, [])
    assert changes(original, original) == ([], [])
    assert changes(original, adjusted + fresh) == (adjusted + fresh, sorted(CODES))
    with pytest.raises(ValueError, match="unexplained"):
        changes(original, adjusted)
    with pytest.raises(ValueError, match="historical close"):
        changes(
            original, [(s, d, v + 1, a, b, c, e) for s, d, v, a, b, c, e in original]
        )
    for bad in [
        fresh,
        original + fresh + fresh,
        original + [("SPY", *original[0][1:])],
    ]:
        with pytest.raises(ValueError, match="missing or out-of-scope"):
            changes(original, bad)


@pytest.mark.asyncio
async def test_smart_refresh_returns_full_rebased_history(monkeypatch):
    from types import SimpleNamespace

    df = pd.DataFrame({"date": [date(2012, 1, 12), date(2012, 1, 13)]})
    monkeypatch.setattr(market, "verified_series", lambda *args: (df, {}))
    request = {"symbol": "URTH", "start_date": "20120113", "end_date": "20120113"}
    for mode, n in ((market.UpdateTypes.SMART, 2), (market.UpdateTypes.MANUAL, 1)):
        actual = await market.YahooAllocationETF.fetch_batch(
            SimpleNamespace(update_type=mode), request
        )
        assert len(actual) == n
