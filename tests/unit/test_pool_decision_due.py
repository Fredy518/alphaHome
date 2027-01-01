from datetime import date, datetime

import pytest

from alphahome.curation import etf_usable_pool_monthly as monthly
from alphahome.curation import fund_pools as pools


@pytest.mark.parametrize(
    "run_day, observed, expected",
    [
        ("2027-01-01", "2027-01-01T09:05:00+08:00", "2026-11-01"),
        ("2027-01-03", "2027-01-03T16:00:00+08:00", "2026-11-01"),
        ("2027-01-04", "2027-01-04T09:00:00+08:00", "2026-11-01"),
        ("2027-01-04", "2027-01-04T09:00:01+08:00", "2026-12-01"),
        ("2027-01-04", "2027-01-04T01:05:00+00:00", "2026-12-01"),
        ("2027-01-02", "2027-01-06T10:00:00+08:00", "2026-11-01"),
    ],
)
def test_due_month_uses_the_same_decision_clock_as_the_producer(
    monkeypatch, run_day, observed, expected
):
    sessions = [date(2026, 12, n) for n in range(1, 32)] + [
        date(2027, 1, 4),
        date(2027, 2, 1),
    ]
    monkeypatch.setattr(monthly, "_sessions", lambda *_: sessions)
    assert pools.required_month(
        None, date.fromisoformat(run_day), observed_at=datetime.fromisoformat(observed)
    ) == date.fromisoformat(expected)


def test_unknown_calendar_is_not_a_grace_period(monkeypatch):
    monkeypatch.setattr(monthly, "_sessions", lambda *_: [])
    with pytest.raises(monthly.MonthlyPoolError):
        pools.required_month(None, date(2027, 1, 1))
