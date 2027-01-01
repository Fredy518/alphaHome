from copy import deepcopy
from datetime import date, datetime
from hashlib import sha256
from unittest.mock import Mock

import pytest

from scripts.validation import replica_quality as rq

DAY = date(2026, 12, 31)


def example():
    return {
        "day": DAY.isoformat(),
        "objects": {"kenfrench.p0_archive": ["r", True]},
        "parts": {k: [1, sha256(k.encode()).hexdigest()] for k in rq.queries(DAY)},
    }


def test_scope_never_looks_up_local_data_and_uses_actual_dates():
    queries = rq.queries(DAY)
    assert len(rq.GLOBAL) == 32
    assert len(queries) == 52
    assert queries["massive.stock_us_daily"][1] == (date(2026, 12, 10), DAY)
    assert queries["tushare.fund_share"][1] == (date(2026, 12, 25), DAY)
    assert queries["etf.IDEV"][1] == ("IDEV", DAY)
    assert all(
        "jkp" not in sql and "overseas_local" not in sql for sql, _ in queries.values()
    )
    with pytest.raises(ValueError):
        rq.queries(datetime.now())


@pytest.mark.parametrize(
    "guard",
    [
        ("off", "repeatable read", 0, 0, 0),
        ("on", "read committed", 0, 0, 0),
        ("on", "repeatable read", 1, 0, 0),
        ("on", "repeatable read", 0, 1, 0),
        ("on", "repeatable read", 0, 0, 1),
    ],
)
def test_rejects_unsafe_session_before_reading_business_tables(guard):
    q = Mock()
    q.fetchone.return_value = guard
    with pytest.raises(ValueError):
        rq.measure(q, DAY, receiving=True)
    assert q.execute.call_count == 1


def test_same_count_different_members_and_extra_local_objects():
    a = example()
    b = deepcopy(a)
    b["objects"]["retained.before"] = ["r", True]
    assert rq.compare(a, b)["status"] == "matched"
    b["parts"]["etf.current"] = [1, sha256(b"another").hexdigest()]
    report = rq.compare(a, b)
    assert report["status"] == "review"
    assert report["extra"] == ["retained.before"]
    assert report["differences"]["etf.current"]["count_difference"] == 0
    assert report["equal"] == 51


def test_missing_table_or_empty_archive_is_never_green():
    a = example()
    b = deepcopy(a)
    b["objects"].clear()
    assert rq.compare(a, b)["drift"] == ["kenfrench.p0_archive"]
    a["parts"]["kenfrench.p0_field"] = [0, sha256(b"").hexdigest()]
    assert rq.compare(a, a)["status"] == "review"


def test_never_accepts_two_partial_or_misdated_snapshots():
    a = example()
    with pytest.raises(ValueError):
        rq.compare(a, {**a, "day": "2026-12-30"})
    with pytest.raises(ValueError):
        rq.compare(a, {**a, "parts": {}})
    a["parts"].pop("etf.URTH")
    with pytest.raises(ValueError):
        rq.compare(a, a)
