from datetime import date, datetime
from decimal import Decimal
import pandas as pd
import pytest
from alphahome.governance import macro_intake as m
from alphahome.governance.local import TZ

DAY = date(2026, 1, 6)


def curve(day):
    return {
        (day, "US", t): (day, "US", t, Decimal("4.2100"))
        for t in ("2y", "5y", "10y", "30y")
    }


def test_no_partial_curve_or_single_observation():
    old = curve(date(2026, 1, 5))
    new = {**old, **curve(DAY)}
    assert len(m.additions(m.BOND, old, new, new)) == 4
    assert m.additions(m.BOND, new, new, new) == []
    a = dict(new)
    a.pop((DAY, "US", "2y"))
    with pytest.raises(ValueError, match="partial_or_unstable"):
        m.additions(m.BOND, old, a, new)
    with pytest.raises(ValueError, match="incomplete_yield_curve"):
        m.additions(m.BOND, old, a, a)
    revised = dict(new)
    revised[min(old)] = ("other",)
    with pytest.raises(ValueError, match="revision"):
        m.additions(m.BOND, old, revised, revised)


def test_skip_unfinished_observations_and_reject_nonfinite():
    df = pd.DataFrame(
        [[DAY, "US", "5y", 4.12], [date(2026, 1, 7), "CN", "5y", 2.31]],
        columns=["date", "country", "term", "yield"],
    )
    assert list(m.normalize(m.BOND, df, DAY)) == [(DAY, "US", "5y")]
    for value in (4.12345, float("nan"), float("inf"), -1):
        df.loc[0, "yield"] = value
        with pytest.raises(ValueError):
            m.normalize(m.BOND, df, DAY)


def test_no_close_as_dr007_weight():
    r = dict(
        trade_date=DAY,
        ts_code="DR007.IB",
        repo_maturity="DR007",
        dr007_pct=1.23,
        close_pct=1.56,
        availability_date_proxy=DAY,
        availability_method="market_close_date_proxy",
        source_vendor="tushare",
        source_api="repo_daily",
        source_field="weight",
        evidence_status="vendor_daily_snapshot_not_historical_vintage",
    )
    assert m.normalize(m.DR, pd.DataFrame([r]), DAY)[(DAY,)][3] == Decimal("1.230000")
    for wrong in [
        dict(source_field="close"),
        dict(ts_code="FR007.IB"),
        dict(dr007_pct=None),
    ]:
        with pytest.raises(ValueError):
            m.normalize(m.DR, pd.DataFrame([{**r, **wrong}]), DAY)


def test_guard_clock(monkeypatch):
    def at(h, mn):
        return datetime(2026, 1, 7, h, mn, tzinfo=TZ)

    for h, mn in [(3, 29), (4, 10), (6, 0), (22, 30)]:
        monkeypatch.setattr(m, "now", lambda: at(h, mn))
        with pytest.raises(ValueError, match="outside_macro"):
            m.guard()
    monkeypatch.setattr(m, "now", lambda: at(3, 35))
    m.guard()
