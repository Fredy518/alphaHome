"""Offline issuer tests. No calls to the public sites or AlphaDB."""

from datetime import date
from unittest.mock import AsyncMock, Mock
import pytest
import requests
from alphahome.common.collection_retry import (
    NonRetryableCollectionError,
    is_transient_collection_error,
)
from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.sources import issuer_valuation as src
from alphahome.fetchers.tasks.macro import issuer_valuation_monthly as task

END = date(2026, 11, 30)


def raw():
    return dict(
        name="MSCI ACWI",
        url=src.SOURCES["892400"][1],
        as_of="2026-11-30",
        pe=19.52,
        pe_fwd=14.8,
        pb=3.56,
        dividend_pct=1.66,
        sha256="a" * 64,
        observed_at="2026-12-05T08:00:00+00:00",
    )


@pytest.mark.parametrize(
    "changes",
    [
        dict(pe=float("nan")),
        dict(pe_fwd=0),
        dict(pb=-1),
        dict(name="MSCI World"),
        dict(url="https://unrelated.org"),
        dict(sha256="invalid"),
        dict(pe_ex_negative=1),
        dict(as_of="2026-12-31"),
        dict(as_of="2026-11-07"),
        dict(observed_at="2026-12-01T06:00:00"),
    ],
)
def test_reject_invalid(changes):
    with pytest.raises(ValueError):
        src.normalize("892400", dict(raw(), **changes))


def test_stoxx_uses_document_date_and_two_pe_conventions():
    page = """<p>(EUR, Price), all data as of August 31, 2026</p><table>
 <tr><th>Price/earnings incl. negative</th><th>Price/earnings excl. negative</th><th>Price/book</th>
 <th>Dividend yield (%)</th></tr><tr><th>Trailing Projected Trailing Projected</th></tr>
 <tr><td>STOXX Europe 600</td><td>19.1 15.3 17.9 15.3 2.4 2.9 N/A 18.9</td></tr></table>"""
    v = src.parse_stoxx(page.encode())
    q = src.normalize(
        "SXXP",
        dict(
            v,
            url="https://stoxx.com/index/sxxp/factsheet/2026-09/",
            sha256="a" * 64,
            observed_at="2026-09-10T09:00:00Z",
        ),
    )
    assert q["month_end"] == date(2026, 8, 31)
    assert q["pe"] == 19.1 and q["pe_ex_negative"] == 17.9 and q["pe_fwd"] == 15.3
    with pytest.raises(ValueError):
        src.parse_stoxx(page.replace("Projected", "Other").encode())


def test_msci_exact_name_and_header(monkeypatch):
    page = b"""MSCI ACWI Index (USD)
 FUNDAMENTALS (NOV 30, 2026)
 Div Yld (%) P/E P/E Fwd P/BV
 MSCI ACWI ex USA 0 0 0 0 0 0 0 0 1 2 3 4
 MSCI ACWI -3.08 -5.73 8.88 7.76 17.52 9.95 11.95 7.16 1.66 19.52 14.80 3.56
 INDEX RISK"""
    runner = Mock(return_value=Mock(stdout=page))
    monkeypatch.setattr(src.subprocess, "run", runner)
    result = src.parse_msci("892400", b"%PDF")
    assert (
        result["pe"] == 19.52
        and result["pe_fwd"] == 14.8
        and result["as_of"] == "2026-11-30"
    )
    with pytest.raises(ValueError):
        src.parse_msci("891800", b"%PDF")
    runner.return_value.stdout = page.replace(b"P/E Fwd", b"Other")
    with pytest.raises(ValueError):
        src.parse_msci("892400", b"%PDF")


@pytest.fixture
def updater(monkeypatch):
    monkeypatch.setattr(task, "cutoff", lambda: END)
    monkeypatch.setattr(
        task, "download", Mock(side_effect=AssertionError("no live requests"))
    )
    t = task.IssuerValuationMonthly(db_connection=AsyncMock())
    monkeypatch.setattr(t, "_ensure_table_exists", AsyncMock())
    return t


@pytest.mark.asyncio
async def test_closed_and_idempotent(updater):
    assert not await updater.get_batch_list(update_type=UpdateTypes.FULL)
    assert not await updater.get_batch_list(update_type=UpdateTypes.MANUAL)
    # All 4 series committed
    updater.db.fetch.return_value = [
        dict(series_id=s, committed=True, claimed=True, attempt_outcome="committed", observed_as_of=END)
        for s in src.SOURCES
    ]
    assert not await updater.get_batch_list()
    assert not updater._plan_review_issues
    assert "已入库" in updater._smart_skip_reason

    # 3 committed, SXXP pending
    updater.db.fetch.return_value = [
        dict(series_id=s, committed=True, claimed=True, attempt_outcome="committed", observed_as_of=END)
        for s in list(src.SOURCES)[1:]
    ]
    (job,) = await updater.get_batch_list()
    assert job == dict(series_id="SXXP", month_end=END)
    assert updater._plan_states["SXXP"] == "pending"

    # 3 vendor_no_new_data + 1 committed -> clean expected_no_data (no review issues)
    updater.db.fetch.return_value = [
        dict(
            series_id=s,
            committed=(s == "SXXP"),
            claimed=True,
            attempt_outcome="committed" if s == "SXXP" else "vendor_no_new_data",
            observed_as_of=END if s == "SXXP" else date(2026, 10, 30),
        )
        for s in src.SOURCES
    ]
    assert not await updater.get_batch_list()
    assert not updater._plan_review_issues
    assert updater._smart_skip_reason

    # Claimed but uncommitted without vendor_no_new_data -> needs review, never expected_no_data
    updater.db.fetch.return_value = [
        dict(
            series_id=s,
            committed=(s == "SXXP"),
            claimed=True,
            attempt_outcome="committed" if s == "SXXP" else None,
            observed_as_of=None,
        )
        for s in src.SOURCES
    ]
    assert not await updater.get_batch_list()
    assert len(updater._plan_review_issues) == 3
    assert updater._smart_skip_reason is None
    assert updater._plan_states["892400"] == "claimed_unfinished"

    # 1) 已提交: CLAIM -> None, COMMITTED -> row -> empty DF, no download
    updater.db.fetch_one.side_effect = [None, dict(series_id="SXXP")]
    assert (await updater.fetch_batch(job)).empty
    assert updater._batch_outcomes["SXXP"] == "already_committed"
    task.download.assert_not_called()
    # 2) 占位未完成: CLAIM -> None, COMMITTED -> None -> non-retryable error, no download
    updater.db.fetch_one.side_effect = [None, None]
    with pytest.raises(NonRetryableCollectionError, match="未完成占位") as exc_info:
        await updater.fetch_batch(job)
    assert not is_transient_collection_error(exc_info.value)
    assert updater._batch_outcomes["SXXP"] == "claimed_unfinished"
    task.download.assert_not_called()
    with pytest.raises(ValueError):
        await updater.fetch_batch(dict(job, month_end=date(2026, 10, 31)))


@pytest.mark.asyncio
async def test_unpublished_month_is_not_carried_forward(updater, monkeypatch):
    stale = src.normalize("892400", dict(raw(), as_of="2026-10-30"))
    current = src.normalize("892400", raw())
    monkeypatch.setattr(task, "download", Mock(side_effect=[stale, current]))
    updater.db.fetch_one.return_value = True
    job = dict(series_id="892400", month_end=END)
    assert (await updater.fetch_batch(job)).empty
    assert updater._batch_outcomes["892400"] == "vendor_no_new_data"
    updater.db.execute.assert_awaited_once_with(
        task.MARK_ATTEMPT_OUTCOME, "892400", END, "vendor_no_new_data", date(2026, 10, 30)
    )
    frame = await updater.fetch_batch(job)
    assert len(frame) == 1 and frame.iloc[0]["pe_fwd"] == 14.8
    assert updater._batch_outcomes["892400"] == "fetched"


@pytest.mark.asyncio
async def test_stoxx_saved_msci_timeout_does_not_promote_to_success(updater, monkeypatch):
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    stoxx_row = src.normalize(
        "SXXP",
        dict(
            name="STOXX Europe 600",
            url=src.SOURCES["SXXP"][1],
            as_of="2026-11-30",
            pe=19.1,
            pe_fwd=15.3,
            pe_ex_negative=17.9,
            pe_fwd_ex_negative=15.3,
            pb=2.4,
            dividend_pct=2.9,
            sha256="b" * 64,
            observed_at="2026-12-05T08:00:00+00:00",
        ),
    )
    dl = Mock(side_effect=[stoxx_row, requests.exceptions.Timeout("msci timeout")])
    monkeypatch.setattr(task, "download", dl)
    saved_series = []
    claimed = set()
    committed = set()

    async def fake_fetch(sql, *args):
        return []

    async def fake_fetch_one(sql, *args):
        if sql == task.CLAIM:
            series = args[0]
            if series in claimed or series in committed:
                return None
            claimed.add(series)
            return {"series_id": series}
        if sql == task.COMMITTED:
            series = args[0]
            return {"series_id": series} if series in committed else None
        return None

    async def fake_save(data, stop_event=None, **kwargs):
        saved_series.extend(data["series_id"].tolist())
        committed.update(data["series_id"].tolist())
        return len(data)

    updater.db.fetch.side_effect = fake_fetch
    updater.db.fetch_one.side_effect = fake_fetch_one
    monkeypatch.setattr(updater, "_save_to_database", fake_save)
    monkeypatch.setattr(
        updater,
        "get_batch_list",
        AsyncMock(return_value=[dict(series_id="SXXP", month_end=END), dict(series_id="892400", month_end=END)]),
    )

    monkeypatch.setattr(
        production.UnifiedTaskFactory,
        "create_task_instance",
        AsyncMock(return_value=updater),
    )
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(updater.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert outcome["status"] == "partial_success"
    assert outcome["attempts"] == 1
    assert outcome["result"]["rows"] == 1
    assert outcome["result"]["saved_batches"] == 1
    assert outcome["result"]["failed_batches"] == 1
    assert saved_series == ["SXXP"]
    assert dl.call_count == 2  # STOXX once, MSCI once (no duplicate request)

    # Second run hitting existing unfinished MSCI claim must fail, never promote to success
    with pytest.raises(NonRetryableCollectionError, match="未完成占位"):
        await updater.fetch_batch(dict(series_id="892400", month_end=END))
    assert dl.call_count == 2
