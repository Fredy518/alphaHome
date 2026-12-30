import asyncio
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.common.holdertrade import FIELDS, KEYS, canonical
from alphahome.fetchers.tasks.stock.tushare_stock_holdertrade import TushareStockHolderTradeTask as Task


def row(**changes):
    data = dict(zip(FIELDS, ["000001.SZ", "20261226", "A", "P", "IN", 100, 0.0123,
                             None, None, None, None, None, "20261225"], strict=True))
    return {**data, **changes}


def test_order_independent_event_identity():
    d = pd.DataFrame([row(), row(holder_type="G"), row(in_de="DE"),
                      row(begin_date="20261224"), row(close_date="20270101")])
    a = canonical(d)
    b = canonical(d.iloc[::-1])
    assert len(a.drop_duplicates(KEYS[:3])) == 1
    assert len(set(a.event_key)) == 5
    assert a.event_key[0] == "P|IN|-|20261225"
    assert a.event_key.tolist() == b.event_key.tolist()[::-1]
    assert a.change_ratio[0] == Decimal("0.0123")
    assert canonical(a).equals(a)
    revision = canonical(pd.DataFrame([row(change_vol=200, avg_price=1.5)]))
    assert revision.event_key[0] == a.event_key[0]


@pytest.mark.parametrize("change", [{}, {"change_vol": 99}, {"holder_name": "A\r"}])
def test_never_choose_last_collision(change):
    with pytest.raises(ValueError, match="ambiguous"):
        canonical(pd.DataFrame([row(), row(**change)]))


@pytest.mark.parametrize("changes", [
    {"begin_date": "20260230"}, {"close_date": None}, {"holder_name": " "},
    {"in_de": "XX"}, {"holder_type": "other"}, {"change_vol": 0.001},
    {"avg_price": float("inf")}, {"event_key": "fake"},
])
def test_bad_payload(changes):
    with pytest.raises(ValueError):
        canonical(pd.DataFrame([row(**changes)]))


def task_with_api(*outputs):
    t = object.__new__(Task)
    t.api = SimpleNamespace(query=AsyncMock(side_effect=outputs))
    return t


def test_calendar_batches_are_contiguous():
    from datetime import timedelta
    t = task_with_api()
    batches = asyncio.run(t.get_batch_list(start_date="19900101", end_date="20261229"))
    start = date(1990, 1, 1)
    for params in batches:
        assert start == date.fromisoformat(params["start_date"])
        start = date.fromisoformat(params["end_date"]) + timedelta(days=1)
    assert start == date(2026, 12, 30)


def test_full_page_bisects_weekend():
    t = task_with_api(RuntimeError("pagination guard reached"),
                      pd.DataFrame([row()]), pd.DataFrame([row(ann_date="20261227")]))
    data = asyncio.run(t._range(date(2026, 12, 26), date(2026, 12, 27), None))
    assert len(data) == 2
    assert [x.kwargs["end_date"] for x in t.api.query.await_args_list] == [
        "20261227", "20261226", "20261227"]
    assert all(x.kwargs["max_pages"] == 1 for x in t.api.query.await_args_list)


@pytest.mark.parametrize("reply", [RuntimeError("pagination guard reached"), pd.DataFrame([row()] * 3000),
                                   pd.DataFrame([row(ann_date="20261228")]), None])
def test_unsafe_reply_never_returned(reply):
    t = task_with_api(reply)
    with pytest.raises(ValueError):
        asyncio.run(t._range(date(2026, 12, 26), date(2026, 12, 26), None))


def test_rebuild_cannot_mutate_unverified_targets():
    from unittest.mock import MagicMock

    from scripts.maintenance import holdertrade_rebuild as rebuild

    for method in (rebuild.archive, rebuild.migrate):
        q = MagicMock()
        q.connection.autocommit = False
        q.fetchone.return_value = ("wrong", "role", "127.0.0.1", 5432, "other", False, 0, 0)
        with pytest.raises(ValueError, match="unexpected target"):
            method(q, {})
        assert q.execute.call_count == 1
        assert q.execute.call_args.args[0].strip().startswith("SELECT current_database()")
