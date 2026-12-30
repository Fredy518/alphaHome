"""Regression tests for announcement and report-period reconciliation."""

import asyncio
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.common.financial_late import admissible, recover_recent
from alphahome.common.financial_quality import revision_requests

PERIOD = date(2026, 9, 30)
OLD = date(2026, 10, 29)
PUB = date(2026, 12, 28)
CODE = "600001.SH"


def row(**overrides):
    return dict(
        dict(
            ts_code=CODE,
            end_date=PERIOD.isoformat(),
            ann_date=OLD.isoformat(),
            f_ann_date=PUB.isoformat(),
            update_flag="1",
            report_type=1,
            n_income_attr_p=Decimal("23.01"),
        ),
        **overrides,
    )


def accepts(r, prev=OLD, cutoff=PUB, benchmark=Decimal("23.01")):
    return admissible(r, CODE, PERIOD, PUB, prev, cutoff, "n_income_attr_p", benchmark)


def test_date_is_not_backdated_and_cents_are_exact():
    assert accepts(row())
    assert accepts(row(ann_date="2026-10-28"))
    assert accepts(row(), benchmark=Decimal("23.02"))
    assert not accepts(row(), benchmark=Decimal("23.020001"))
    assert not accepts(row(), prev=PUB)
    assert not accepts(row(), cutoff=date(2026, 12, 27))


@pytest.mark.parametrize(
    "params",
    [
        {"update_flag": "0"},
        {"ts_code": "600002.SH"},
        {"report_type": 2},
        {"ann_date": None},
        {"ann_date": "2026-09-29"},
        {"ann_date": "2026-12-29"},
        {"end_date": "2026-06-30"},
        {"f_ann_date": "2026-12-27"},
        {"n_income_attr_p": None},
        {"n_income_attr_p": float("nan")},
    ],
)
def test_ineligible_revisions_are_rejected(params):
    assert not accepts(row(**params))


def request():
    return revision_requests(
        [
            dict(
                id=46,
                code=CODE,
                published=OLD,
                period=PERIOD,
                benchmark_date=PUB,
                status="match",
            )
        ],
        PUB,
    )


def test_same_core_amount_still_requires_check():
    assert request()[0]["period"] == "20260930"
    assert request()[0]["expected_publication"] == "2026-12-28"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entries,expected",
    [
        ([], "no_exact_version"),
        ([row(f_ann_date=OLD.isoformat())], "no_exact_version"),
        ([row(), row()], "ambiguous"),
        ([row(ts_code="000002.SZ")], "unexpected_response"),
    ],
)
async def test_unsafe_or_absent_replies_never_write(entries, expected):
    db = object()
    task = SimpleNamespace(
        db=db, page_size=3000, fetch_batch=AsyncMock(return_value=pd.DataFrame(entries))
    )
    factory = SimpleNamespace(create_task_instance=AsyncMock(return_value=task))
    report = await recover_recent(db, request(), factory, PUB)
    assert report["counts"] == {expected: 1}
    arguments = task.fetch_batch.await_args.args[0]
    assert arguments == dict(period="20260930", ts_code=CODE, report_type="1")


@pytest.mark.asyncio
async def test_cancel_and_age_limited_replay():
    stop = asyncio.Event()
    stop.set()
    with pytest.raises(asyncio.CancelledError):
        await recover_recent(None, request(), None, PUB, stop)
    assert (await recover_recent(None, request(), None, date(2027, 3, 31)))[
        "deferred"
    ] == 1


@pytest.mark.asyncio
async def test_repeated_date_gaps_do_not_starve_equal_amounts():
    db = object()
    task = SimpleNamespace(
        db=db, page_size=3000, fetch_batch=AsyncMock(return_value=None)
    )
    factory = SimpleNamespace(create_task_instance=AsyncMock(return_value=task))
    candidates = [
        dict(
            request()[0],
            ts_code=f"{i:06d}.SZ",
            reason="match" if i >= 65 else "different_date_review",
        )
        for i in range(85)
    ]
    days = [
        await recover_recent(db, candidates, factory, d)
        for d in [PUB, date(2026, 12, 29)]
    ]
    assert all(r["deferred"] == 25 and len(r["reviewed"]) == 60 for r in days)
    assert len({j["ts_code"] for r in days for j in r["reviewed"]}) == 85
