from datetime import date, datetime
from unittest.mock import AsyncMock, Mock, MagicMock
from alphahome.fetchers.sources.wind import index_ftm as source
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula
import pandas as pd
import pytest
from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.index import wind_index_ftm_monthly as m

D = date(2026, 12, 31)
JOB = dict(trade_date=D, month_end=D)


def test_last_session_gate_and_leap_month():
    assert m.latest_window(datetime(2026, 12, 31, 17, tzinfo=m.SH))[-1] == date(
        2026, 12, 30
    )
    assert m.latest_window(datetime(2026, 12, 31, 18, tzinfo=m.SH))[-1] == D
    assert m.latest_window(datetime(2028, 2, 5, 12, tzinfo=m.SH))[1] == date(
        2028, 2, 29
    )


def definitions():
    return [
        dict(ts_code=c, category="broad" if c in m.BROAD else "sw_l1") for c in m.CODES
    ]


def replies(jobs, batch_size, timeout):
    assert batch_size == len(jobs) <= 141

    def cell(j):
        c, f = j["code"], j["field"]
        d = j["trade_date"]
        values = {"801010.SI": (-12, -100, 120), "801180.SI": (-9, -100, -120)}
        v = values.get(c, (12, 100, 120))[m.FIELDS.index(f)]
        return dict(
            code=c,
            field=f,
            formula=formula("WSS", c, f, options="tradeDate=" + d),
            status="value",
            error="",
            value=v,
        )

    return pd.DataFrame([cell(j) for j in jobs], dtype=object)


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    db = AsyncMock()
    db.fetch.return_value = definitions()
    task = m.WindIndexFtmMonthly(db_connection=db)
    monkeypatch.setattr(m, "CACHE", tmp_path)
    mock = Mock(side_effect=replies)
    monkeypatch.setattr(source.wind_excel, "wss_jobs", mock)
    monkeypatch.setattr(
        source,
        "datetime",
        type(
            "Clock",
            (datetime,),
            {
                "now": classmethod(
                    lambda cls, tz=None: datetime(2026, 12, 31, 19, tzinfo=tz)
                )
            },
        ),
    )
    return db, task, mock


def state(codes=(), claimed=None):
    return dict(present=codes, claimed=claimed, moved=False)


@pytest.mark.asyncio
async def test_wind_plan_no_history_or_partial_retry(fixture):
    db, task, stub = fixture
    assert task.get_full_table_name() == "wind.index_ftm_monthly"
    assert not await task.get_batch_list(update_type=UpdateTypes.FULL)
    db.fetch_one.assert_not_called()
    db.fetch_one.side_effect = [
        None,
        JOB,
        state(m.CODES),
        JOB,
        state((), m.CODES),
        JOB,
        state(m.CODES[:2]),
    ]
    assert not await task.get_batch_list()
    assert not await task.get_batch_list()
    with pytest.raises(RuntimeError):
        await task.get_batch_list()
    (job,) = await task.get_batch_list()
    assert job["codes"] == list(m.CODES[2:]) and len(job["codes"]) == 45
    stub.assert_not_called()


@pytest.mark.asyncio
async def test_claim_and_recover_without_second_call(fixture):
    db, task, stub = fixture
    db.fetch_one.side_effect = [
        JOB,
        state(),
        JOB,
        JOB,
        JOB,
        None,
        JOB,
        state(m.CODES[:2], list(m.CODES)),
        JOB,
    ]
    (job,) = await task.get_batch_list()
    rows, issues = await task.fetch_batch(job)
    assert len(rows) == 47 and not issues and len(stub.call_args.args[0]) == 141
    assert {r[1] for r in rows if r[5] is None} == {"801010.SI", "801180.SI"}
    assert all(r[5] == 10 for r in rows if r[5] is not None)
    with pytest.raises(RuntimeError):
        await task.fetch_batch(job)
    (recovery,) = await task.get_batch_list()
    rows, issues = await task.fetch_batch(recovery)
    assert len(rows) == 45 and not issues
    stub.assert_called_once()


@pytest.mark.asyncio
async def test_missing_mapping_blocks_before_quota_claim(fixture):
    db, task, stub = fixture
    db.create_rawdata_view.side_effect = RuntimeError("migration_required")
    with pytest.raises(RuntimeError, match="rawdata_mapping_not_ready"):
        await task.fetch_batch(
            dict(**JOB, codes=m.CODES, cached=False, missing=m.CODES)
        )
    db.fetch_one.assert_not_called()
    stub.assert_not_called()


@pytest.mark.asyncio
async def test_registry_mismatch_blocks_call(fixture):
    db, task, stub = fixture
    db.fetch.return_value = definitions()[:-1]
    db.fetch_one.return_value = JOB
    with pytest.raises(ValueError):
        await task.get_batch_list()
    stub.assert_not_called()


def test_retry_after_timeout_cannot_resend(fixture, tmp_path):
    _, _, stub = fixture
    stub.side_effect = TimeoutError
    keys = m.keys_for(D, m.CODES)
    path = tmp_path / "retry.json"
    with pytest.raises(TimeoutError):
        m.get_cells(path, keys, send=True)
    with pytest.raises(FileExistsError):
        m.get_cells(path, keys, send=True)
    stub.assert_called_once()


def test_invalid_field_isolation_and_receipt_identity(fixture, tmp_path):
    path = tmp_path / "test.json"
    cells = m.get_cells(path, m.keys_for(D, m.CODES), send=True)
    for value in (None, 0, -999999, float("nan"), float("inf"), -1):
        damaged = [dict(cells[0], value=value), *cells[1:]]
        rows, issues = m.assemble(D, m.CODES, damaged)
        assert len(rows) == 46 and set(issues) == {m.CODES[0]}
    with pytest.raises(ValueError):
        m.assemble(D, m.CODES, cells + [cells[0]])
    with pytest.raises(ValueError):
        m.get_cells(path, m.keys_for(D, m.CODES[:-1]), send=True)
    path.write_text(path.read_text().replace('"value": 12', '"value": 10', 1))
    with pytest.raises(ValueError):
        m.get_cells(path, m.keys_for(D, m.CODES), send=True)
    fixture[-1].assert_called_once()


@pytest.mark.asyncio
async def test_valid_indices_commit_on_single_error(fixture):
    db, task, stub = fixture

    def missing(*args, **kwargs):
        frame = replies(*args, **kwargs)
        frame.loc[0, "status"] = "error"
        return frame

    stub.side_effect = missing
    db.fetch_one.side_effect = [JOB, state(), JOB, JOB]
    conn = AsyncMock()
    db.transaction = MagicMock()
    db.transaction.return_value.__aenter__.return_value = conn

    async def readback(*_):
        return [
            dict(zip(("ts_code", *m.FIELDS, "ftm_pe", "observed_at"), r[1:]))
            for r in conn.executemany.call_args.args[1]
        ]

    conn.fetch.side_effect = readback
    result = await task.execute()
    assert result["status"] == "partial_success" and result["rows"] == 46
    assert m.CODES[0] in result["error"]
    stub.assert_called_once()
