"""Offline issuer tests. No calls to the public sites or AlphaDB."""

from datetime import date
from unittest.mock import AsyncMock, Mock
import pytest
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
    updater.db.fetch.return_value = [dict(series_id=s) for s in src.SOURCES]
    assert not await updater.get_batch_list()
    updater.db.fetch.return_value = updater.db.fetch.return_value[1:]
    (job,) = await updater.get_batch_list()
    assert job == dict(series_id="SXXP", month_end=END)
    updater.db.fetch_one.return_value = None
    assert (await updater.fetch_batch(job)).empty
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
    frame = await updater.fetch_batch(job)
    assert len(frame) == 1 and frame.iloc[0]["pe_fwd"] == 14.8
