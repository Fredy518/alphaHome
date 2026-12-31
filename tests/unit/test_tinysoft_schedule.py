from datetime import date, datetime, timezone
from unittest.mock import AsyncMock, Mock

import pytest

from alphahome.common.tinysoft_schedule import SHANGHAI, automatic_window, prior_close
from alphahome.governance.planning import resolve
from scripts.maintenance import daily_scope_job
from scripts.production.data_updaters.tushare import (
    data_collection_smart_update_production as production,
)


@pytest.mark.parametrize(
    "clock,allowed",
    [
        ("00:00", True),
        ("00:15", True),
        ("02:30", True),
        ("06:15", True),
        ("09:05", True),
        ("10:25", True),
        ("12:00", False),
        ("20:04", False),
        ("22:00", False),
        ("22:28", False),
        ("23:30", False),
        ("23:59", False),
    ],
)
def test_unattended_window(clock, allowed):
    now = datetime.fromisoformat("2027-01-01T" + clock + "+08:00")
    assert automatic_window(now) is allowed
    assert automatic_window(now.astimezone(timezone.utc)) is allowed
    if allowed:
        assert prior_close(now) == date(2026, 12, 31)
    else:
        with pytest.raises(ValueError):
            prior_close(now)


def test_requires_local_time_context():
    with pytest.raises(ValueError):
        automatic_window(datetime(2027, 1, 1, 0, 1))


@pytest.mark.parametrize("profile", ["financial", "evening"])
def test_evening_plan_does_not_dispatch_the_extension(profile):
    plan = resolve(profile, date(2026, 12, 31))
    unit = next(u for u in plan["units"] if u["name"] == "financial")
    assert len(unit["tasks"]) == 8
    assert not any(t.startswith("tinysoft_") for t in unit["tasks"])
    assert unit["deferred"] == [
        dict(
            task="tinysoft_stock_fina_pit_ext",
            phase="financial_extension",
            run_date="2027-01-01",
            smart_cutoff="2026-12-31",
        )
    ]


def test_missed_scope_does_not_open_database_or_provider(monkeypatch):
    monkeypatch.setattr(
        daily_scope_job.sys, "argv", ["scope", "--apply", "--scheduled"]
    )
    monkeypatch.setattr(daily_scope_job, "automatic_window", lambda _: False)
    db = Mock()
    provider = Mock()
    monkeypatch.setattr(daily_scope_job, "get_database_url", db)
    monkeypatch.setattr(daily_scope_job, "invoke", provider)
    assert daily_scope_job.main() == 0
    db.assert_not_called()
    provider.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "when,origin,task_name,run",
    [
        (22, "scheduled", "tinysoft_stock_fina_pit_ext", False),
        (23, "scheduled", "tinysoft_fund_bond_holding_detail", False),
        (0, "scheduled", "tinysoft_stock_fina_pit_ext", True),
        (22, "scheduled", "tushare_fina_income", True),
        (22, "manual", "tinysoft_stock_fina_pit_ext", True),
    ],
)
async def test_isolated_at_dispatch(monkeypatch, when, origin, task_name, run):
    clock = Mock()
    clock.now.return_value = datetime(2027, 1, 1, when, 10, tzinfo=SHANGHAI)
    monkeypatch.setattr(production, "datetime", clock)
    task = Mock(execute=AsyncMock(return_value={"status": "success"}))
    create = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", create)
    monkeypatch.setattr(production, "missing_excel_input_reason", lambda _: None)
    job = production.DataCollectionProductionUpdater(
        trigger_origin=origin, task_names=[task_name], max_workers=1
    )
    try:
        result = await job.execute_task_with_retry(task_name)
    finally:
        job.executor.shutdown(wait=True)
    if not run:
        create.assert_not_awaited()
        assert result["status"] == "error" and not result["result"]["retryable"]
    else:
        task.execute.assert_awaited_once()
        if when == 0:
            assert create.await_args.kwargs["smart_cutoff"] == date(2026, 12, 31)
        else:
            assert "smart_cutoff" not in create.await_args.kwargs
