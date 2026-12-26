"""Monthly collection policy. Never use a live Excel bridge."""

from datetime import date, datetime
import json
from unittest.mock import AsyncMock, Mock

import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.macro import wind_p0_observation as m
from alphahome.fetchers.sources.wind.wind_excel import _snapshots as snapshots

END = date(2026, 12, 31)
DATES = dict(
    bond_risk=END,
    global_value=date(2026, 12, 30),
    global_value_ext=date(2026, 12, 30),
    global_value_jp=date(2026, 12, 29),
)
NOW = datetime(2027, 1, 25, 18, tzinfo=m.SH)


def definition():
    return [
        dict(profile=g, api=plan["api"], **cell)
        for g in m.BUDGET
        for plan in [m.wind_excel.snapshot_plan(g, END)]
        for cell in plan["cells"]
    ]


@pytest.fixture
def task(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "CACHE", tmp_path)
    monkeypatch.setattr(m, "now_sh", lambda: NOW)
    monkeypatch.setattr(
        snapshots, "_request", Mock(side_effect=AssertionError("live request"))
    )
    db = AsyncMock()
    db.fetch.return_value = definition()
    updater = m.WindP0Observation(db_connection=db)
    monkeypatch.setattr(updater, "_ensure_table_exists", AsyncMock())
    return updater


@pytest.mark.asyncio
async def test_no_retroactive_sweep_or_manual_replay(task, monkeypatch):
    assert not await task.get_batch_list(update_type=UpdateTypes.FULL)
    assert not await task.get_batch_list(update_type=UpdateTypes.MANUAL)
    monkeypatch.setattr(
        m, "now_sh", lambda: datetime(2026, 12, 31, 23, 59, tzinfo=m.SH)
    )
    assert (await task.execute())["status"] == "expected_no_data"
    task.db.fetch_one.assert_not_called()
    assert m.last_month(datetime(2028, 3, 1, tzinfo=m.SH)) == date(2028, 2, 29)


@pytest.mark.asyncio
async def test_window_and_hard_budget(task, monkeypatch):
    assert task.get_full_table_name() == "wind.p0_observation"
    assert m.BUDGET == {
        "bond_risk": 4,
        "global_value": 6,
        "global_value_ext": 9,
        "global_value_jp": 3,
    }
    for hour, n in [(17, 4), (18, 4)]:
        monkeypatch.setattr(m, "now_sh", lambda: NOW.replace(hour=hour))
        task.db.fetch_one.side_effect = [DATES] + [dict(n=0, claimed=None)] * n
        items = await task.get_batch_list()
        assert len(items) == n
        assert items[1]["obs_date"] == date(2026, 12, 30)
        assert {x["profile"]: x["obs_date"] for x in items} == DATES
        assert {x["profile"] for x in items} == set(m.BUDGET)
        assert {x["month_end"] for x in items} == {END}
        assert not any(x["cached"] for x in items)


@pytest.mark.asyncio
async def test_full_partial_and_claimed_are_not_replayed(task):
    task.db.fetch_one.side_effect = [
        DATES,
        dict(n=4, claimed=END),
        dict(n=3, claimed=None),
        dict(n=9, claimed=None),
        dict(n=0, claimed=DATES["global_value_jp"]),
    ]
    assert not await task.get_batch_list()
    assert "不完整" in task._smart_skip_reason
    assert len(task._plan_review_issues) == 2
    assert task._plan_states["bond_risk"] == "committed"
    assert task._plan_states["global_value"] == "claimed_unfinished"
    assert task._plan_states["global_value_jp"] == "claimed_unfinished"
    snapshots._request.assert_not_called()


@pytest.mark.asyncio
async def test_missing_benchmark_and_late_calendar(task, monkeypatch):
    monkeypatch.setattr(m, "now_sh", lambda: NOW.replace(day=3))
    dates = dict(DATES, global_value=None, global_value_jp=None, global_value_ext=None)
    task.db.fetch_one.side_effect = [dates, dict(n=0, claimed=None)]
    assert [j["profile"] for j in await task.get_batch_list()] == ["bond_risk"]


@pytest.mark.asyncio
async def test_field_drift_stops_before_request(task):
    task.db.fetch.return_value = definition()[1:]
    task.db.fetch_one.side_effect = [DATES]
    with pytest.raises(RuntimeError, match="定义"):
        await task.get_batch_list()
    snapshots._request.assert_not_called()


@pytest.mark.asyncio
async def test_no_retry_after_provider_failure_or_lost_claim(task, monkeypatch):
    plugin = Mock(side_effect=RuntimeError("provider failed"))
    monkeypatch.setattr(m.wind_excel, "snapshot", plugin)
    job = dict(profile="bond_risk", obs_date=END, month_end=END, cached=False)
    task.db.fetch_one.side_effect = [dict(obs_date=END), None]
    for expected in ("provider failed", "重复"):
        with pytest.raises(RuntimeError, match=expected):
            await task.fetch_batch(job)
    plugin.assert_called_once_with("bond_risk", END, cache_dir=m.CACHE, max_values=4)


@pytest.mark.asyncio
async def test_cache_recovers_claim_without_new_budget(task):
    task.db.fetch_one.side_effect = [
        DATES,
        dict(n=0, claimed=END),
        dict(n=6, claimed=None),
        dict(n=9, claimed=None),
        dict(n=3, claimed=None),
    ]
    plan = m.wind_excel.snapshot_plan("bond_risk", END)
    rows = [
        dict(
            **v,
            value=1,
            observed_at=NOW.isoformat(),
        )
        for v in plan["cells"]
    ]
    (m.CACHE / f"bond_risk_{END}.json").write_text(
        json.dumps(dict(plan=plan, rows=rows)), encoding="utf8"
    )
    (job,) = await task.get_batch_list()
    assert job["cached"]
    frame = await task.fetch_batch(job)
    assert len(frame) == 4 and min(frame.value) == 1
    with pytest.raises(ValueError, match="缺项"):
        await task._save_to_database(frame.iloc[:3])
    assert task.db.fetch_one.await_count == 5
    snapshots._request.assert_not_called()


@pytest.mark.asyncio
async def test_block_prior_month_and_shared_profiles(task, monkeypatch):
    for group, clock in (
        ("macro_month", NOW),
        ("credit_curve", NOW),
        ("bond_risk", NOW.replace(month=2)),
    ):
        job = dict(profile=group, obs_date=END, month_end=END, cached=False)
        monkeypatch.setattr(m, "now_sh", lambda: clock)
        with pytest.raises(ValueError, match="窗口"):
            await task.fetch_batch(job)
    task.db.fetch_one.assert_not_called()


@pytest.mark.asyncio
async def test_tokyo_only_and_claim_amount(task, monkeypatch):
    dates = dict(DATES, global_value_ext=None, global_value=None, bond_risk=None)
    stamp = dates["global_value_jp"]
    task.db.fetch_one.side_effect = [
        dates,
        dict(n=0, claimed=None),
        dict(obs_date=stamp),
    ]
    (job,) = await task.get_batch_list()
    assert job == dict(
        profile="global_value_jp", month_end=END, obs_date=stamp, cached=False
    )
    plugin = Mock(side_effect=RuntimeError("no network"))
    monkeypatch.setattr(m.wind_excel, "snapshot", plugin)
    with pytest.raises(RuntimeError, match="no network"):
        await task.fetch_batch(job)
    task.db.fetch_one.assert_awaited_with(m.CLAIM, "global_value_jp", END, stamp, 3)
    plugin.assert_called_once_with(
        "global_value_jp", stamp, cache_dir=m.CACHE, max_values=3
    )


def test_no_duplicate_overseas_cells():
    keys = [
        (r["code"], r["field"])
        for g in m.BUDGET
        if g.startswith("global_value")
        for r in m.wind_excel.snapshot_plan(g, END)["cells"]
    ]
    assert len(keys) == len(set(keys)) == 18
    assert set(keys) == {
        (c, f)
        for c in ("SPX.GI", "HSI.HI", "NDX.GI", "HSTECH.HI", "HSCEI.HI", "N225.GI")
        for f in ("pe_ttm", "pb_lf", "dividendyield2")
    }


@pytest.mark.asyncio
async def test_partial_save_then_timeout_after_claim_is_not_retried(task, monkeypatch):
    import pandas as pd
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    plan = m.wind_excel.snapshot_plan("bond_risk", END)
    bond_df = pd.DataFrame(
        [
            dict(
                group="bond_risk",
                date=END.isoformat(),
                code=c["code"],
                field=c["field"],
                value=1.5,
                unit=c["unit"],
                api=plan["api"],
                observed_at=NOW.isoformat(),
                provider_updated=None,
            )
            for c in plan["cells"]
        ]
    )
    plugin = Mock(side_effect=[bond_df, TimeoutError("wind timeout")])
    monkeypatch.setattr(m.wind_excel, "snapshot", plugin)

    async def fake_fetch_one(sql, *args):
        return {"obs_date": args[2]} if sql == m.CLAIM else None

    saved = []

    async def fake_save(data, stop_event=None, **kwargs):
        saved.append(len(data))
        return len(data)

    task.db.fetch_one.side_effect = fake_fetch_one
    monkeypatch.setattr(task, "_save_to_database", fake_save)
    monkeypatch.setattr(
        task,
        "get_batch_list",
        AsyncMock(
            return_value=[
                dict(profile="bond_risk", month_end=END, obs_date=END, cached=False),
                dict(
                    profile="global_value",
                    month_end=END,
                    obs_date=DATES["global_value"],
                    cached=False,
                ),
            ]
        ),
    )
    monkeypatch.setattr(
        production.UnifiedTaskFactory,
        "create_task_instance",
        AsyncMock(return_value=task),
    )
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert outcome["status"] == "partial_success"
    assert outcome["attempts"] == 1
    assert outcome["result"]["rows"] == 4
    assert outcome["result"]["saved_batches"] == 1
    assert outcome["result"]["failed_batches"] == 1
    assert saved == [4]
    assert plugin.call_count == 2  # bond_risk once, global_value once (quota preserved)
