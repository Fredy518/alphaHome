from __future__ import annotations

import asyncio
import inspect
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from alphahome.gui.services import daily_update_service as service


class CalendarDB:
    def __init__(self, is_open=1, *, fail=False):
        self.is_open = is_open
        self.fail = fail
        self.calls = 0
        self.connection_string = "postgresql://unit-test/alphadb"

    async def fetch_one(self, *_args):
        self.calls += 1
        if self.fail:
            raise RuntimeError("calendar unavailable")
        return {"is_open": self.is_open}


class DailyFetch:
    smart_refresh_interval_days = 1


class SlowFetch:
    smart_refresh_interval_days = 7


class HiddenFetch:
    hide_from_gui_collection = True


class DailyPit:
    contract = SimpleNamespace(pit_time_key="ann_date", dependencies=())


class MonthlyPit:
    contract = SimpleNamespace(pit_time_key="obs_date", dependencies=())


class DailyPitWithMonthlyDependency:
    contract = SimpleNamespace(
        pit_time_key="ann_date",
        dependencies=("pit_monthly",),
    )


class DailyFeature:
    name = "daily_prices"
    is_python_feature = False
    supported_strategies = ("incremental",)
    source_tables = ()


class MonthlyFeature:
    name = "market_snapshot_monthly"
    is_python_feature = False
    supported_strategies = ("incremental",)
    source_tables = ()


class FullOnlyFeature:
    name = "full_only_python"
    is_python_feature = True
    supported_strategies = ("full",)
    source_tables = ()


class DailyFeatureWithMonthlyDependency:
    name = "daily_with_monthly_dependency"
    is_python_feature = False
    supported_strategies = ("incremental",)
    source_tables = ("features.market_snapshot_monthly",)


def test_collection_updater_loads_without_scripts_package(monkeypatch, tmp_path):
    """The installed GUI must not depend on importing the top-level scripts name."""

    service._load_collection_updater_class.cache_clear()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(sys.modules, "scripts", SimpleNamespace(__path__=[]))

    updater_class = service._load_collection_updater_class()

    source_path = Path(inspect.getsourcefile(updater_class) or "").resolve()
    assert updater_class.__name__ == "DataCollectionProductionUpdater"
    assert source_path.name == "data_collection_smart_update_production.py"
    assert source_path.is_file()
    service._load_collection_updater_class.cache_clear()


@pytest.fixture
def discovered_tasks(monkeypatch):
    monkeypatch.setattr(service.offfund_maintenance, "preview", lambda *_args, **_kwargs:
                        {"status": "no_op", "payload": {"cutoff": "2026-09-14"}})
    monkeypatch.setattr(
        service.industry_automation, "preview_library",
        lambda *_args, **_kwargs: {"status": "no_op", "indices": 115},
    )
    monkeypatch.setattr(
        service.industry_automation, "preview_clusters",
        lambda *_args, **_kwargs: {"status": "no_op", "through_month": "2026-08-01"},
    )
    monkeypatch.setattr(
        service.usable_pool_monthly,
        "preview_monthly",
        lambda *_args, **_kwargs: {
            "status": "no_op",
            "through_month": "2026-08-01",
            "missing_months": [],
        },
    )
    monkeypatch.setattr(
        service.usable_pool,
        "preview_usable_pool",
        lambda *_args, **_kwargs: {
            "status": "planned",
            "plan_hash": "usable-plan",
            "summary": {"screened_count": 1418, "selected_count": 200},
        },
    )
    monkeypatch.setattr(service.fetcher_tasks, "discover_tasks", lambda: None)
    monkeypatch.setattr(service.pit_tasks, "discover_tasks", lambda: None)
    monkeypatch.setattr(service.factor_tasks, "discover_tasks", lambda: None)
    monkeypatch.setattr(
        service.FeatureRegistry,
        "discover",
        lambda: [
            DailyFeature,
            MonthlyFeature,
            FullOnlyFeature,
            DailyFeatureWithMonthlyDependency,
        ],
    )

    def get_tasks(task_type):
        return {
            "fetch": {
                "fetch_daily": DailyFetch,
                "fetch_manual": HiddenFetch,
                "fetch_weekly": SlowFetch,
            },
            "pit": {
                "pit_daily": DailyPit,
                "pit_daily_dependent": DailyPitWithMonthlyDependency,
                "pit_monthly": MonthlyPit,
            },
            "factor": {"factor_p": object, "factor_g": object},
            "processor": {"legacy_processor": object},
        }[task_type]

    monkeypatch.setattr(service.UnifiedTaskFactory, "get_tasks_by_type", get_tasks)
    monkeypatch.setattr(
        service.fundpos_service,
        "get_fundpos_snapshot",
        lambda: {
            "status": "ready",
            "families": [{"name": "fundpos.enhanced_index"}],
        },
    )
    monkeypatch.setattr(
        service.candidate_maintenance,
        "build_candidate_monthly_maintenance_plan",
        lambda *_args, **_kwargs: {
            "status": "skipped_already_succeeded",
            "run_month": "2026-09-01",
            "not_before_day": 5,
            "output_snapshot_id": "etf_candidate_master_ai_202609_test",
            "executable_now": False,
        },
    )


@pytest.mark.asyncio
async def test_workday_plan_includes_all_a_daily_and_complete_month_atoms(discovered_tasks, monkeypatch):
    from alphahome.features.recipes.python.index.all_a_index_daily import AllAIndexDailyFeature
    from alphahome.features.recipes.python.index.all_a_expma_monthly import AllAExpmaMonthlyFeature

    monkeypatch.setattr(service.FeatureRegistry, "discover", lambda: [
        AllAIndexDailyFeature, AllAExpmaMonthlyFeature, FullOnlyFeature, MonthlyFeature,
    ])
    plan = await service.build_daily_update_plan(CalendarDB(is_open=1), "2026-09-15")
    features = next(group for group in plan["groups"] if group["key"] == "features")
    assert set(features["task_names"]) == {"all_a_index_daily", "all_a_index_expma_monthly"}
    assert set(features["skipped_task_names"]) == {"full_only_python", "market_snapshot_monthly"}


@pytest.mark.asyncio
async def test_workday_plan_skips_low_frequency_tasks(discovered_tasks):
    plan = await service.build_daily_update_plan(CalendarDB(is_open=1), "2026-09-15")
    groups = {group["key"]: group for group in plan["groups"]}

    assert plan["day_type"] == "交易日"
    assert groups["collection"]["task_names"] == ["fetch_daily"]
    assert groups["collection"]["skipped_task_names"] == [
        "fetch_manual",
        "fetch_weekly",
        "legacy_processor",
    ]
    assert groups["collection"]["manual_only_task_names"] == [
        "fetch_manual",
        "legacy_processor",
    ]
    assert groups["pit"]["task_names"] == ["pit_daily"]
    assert groups["pit"]["skipped_task_names"] == [
        "pit_daily_dependent",
        "pit_monthly",
    ]
    assert groups["factors"]["status"] == "skipped_policy"
    assert groups["features"]["task_names"] == ["daily_prices"]
    assert groups["features"]["skipped_task_names"] == [
        "daily_with_monthly_dependency",
        "full_only_python",
        "market_snapshot_monthly",
    ]
    assert groups["etf_candidate_monthly"]["status"] == "skipped_policy"
    assert "本月已成功" in groups["etf_candidate_monthly"]["action"]
    assert groups["fundpos"]["task_names"] == ["fundpos.enhanced_index"]


@pytest.mark.asyncio
async def test_weekend_plan_includes_low_frequency_tasks(discovered_tasks):
    db = CalendarDB(is_open=1)
    plan = await service.build_daily_update_plan(db, "2026-09-13")

    assert plan["day_type"] == "非交易日"
    assert db.calls == 0
    collection = next(group for group in plan["groups"] if group["key"] == "collection")
    assert collection["task_names"] == ["fetch_daily", "fetch_weekly"]
    assert collection["skipped_task_names"] == ["fetch_manual", "legacy_processor"]
    assert all(
        not group["skipped_task_names"]
        for group in plan["groups"]
        if group["key"] not in {"collection", "etf_candidate_monthly"}
    )
    assert sum(group["run_count"] for group in plan["groups"]) == 16


@pytest.mark.asyncio
async def test_candidate_monthly_group_is_due_after_day_five(monkeypatch):
    monkeypatch.setattr(
        service.candidate_maintenance,
        "build_candidate_monthly_maintenance_plan",
        lambda *_args, **_kwargs: {
            "status": "ready",
            "run_month": "2026-10-01",
            "not_before_day": 5,
            "plan_hash": "a" * 64,
            "facts_as_of": "2026-10-14",
            "current_candidate_count": 143,
            "llm_target_count": 2,
            "new_product_count": 1,
            "executable_now": True,
        },
    )

    group = await service._build_candidate_monthly_group(
        CalendarDB(), date(2026, 10, 15), order=5
    )

    assert group["status"] == "ready"
    assert group["task_names"] == ["etf_candidate_ai_monthly"]
    assert group["depends_on"] == ["features"]
    assert "评审目标 2" in group["action"]
    assert "Codex" in group["execution_mode"]


@pytest.mark.asyncio
async def test_candidate_monthly_execution_uses_internal_service(monkeypatch):
    calls = []
    refreshes = []

    async def refresh(names, **kwargs):
        refreshes.append((names, kwargs))
        return {"status": "success"}

    monkeypatch.setattr(service.feature_service, "handle_refresh_features", refresh)

    def execute(database_url, **kwargs):
        calls.append((database_url, kwargs))
        return {"status": "succeeded", "llm_target_count": 1}

    monkeypatch.setattr(
        service.candidate_maintenance,
        "execute_candidate_monthly_maintenance",
        execute,
    )

    result = await service._run_candidate_monthly(
        CalendarDB(), asyncio.Event(), date(2026, 10, 15)
    )

    assert result["status"] == "succeeded"
    assert refreshes[0][0] == ["etf_exposure_technical_current_universe_daily"]
    assert result["dependent_features"]["status"] == "success"
    assert calls == [
        (
            "postgresql://unit-test/alphadb",
            {"run_date": date(2026, 10, 15)},
        )
    ]


@pytest.mark.asyncio
async def test_calendar_failure_fails_closed_as_workday(discovered_tasks):
    plan = await service.build_daily_update_plan(
        CalendarDB(fail=True),
        "2026-09-15",
    )

    assert plan["is_workday"] is True
    assert "查询失败" in plan["calendar_source"]
    factors = next(group for group in plan["groups"] if group["key"] == "factors")
    assert factors["status"] == "skipped_policy"


@pytest.mark.asyncio
async def test_blocked_group_makes_overall_result_partial(monkeypatch):
    plan = {
        "status": "ready_with_blockers",
        "as_of_date": "2026-09-15",
        "day_type": "交易日",
        "policy_hash": "policy",
        "groups": [
            {
                "key": "collection",
                "label": "数据采集",
                "order": 1,
                "status": "ready",
                "task_names": ["a"],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            },
            {
                "key": "fundpos",
                "label": "FundPos 估算",
                "order": 5,
                "status": "blocked",
                "task_names": [],
                "skipped_task_names": [],
                "run_count": 0,
                "skip_count": 0,
                "action": "配置阻断",
            },
        ],
    }
    monkeypatch.setattr(service, "build_daily_update_plan", lambda *_args: _async(plan))
    monkeypatch.setattr(
        service,
        "_execute_group",
        lambda *_args: _async({"status": "success", "success_count": 1}),
    )
    monkeypatch.setattr(service, "_send_response_callback", lambda *_args: None)
    service._is_running = False

    result = await service.handle_run_daily_update(object(), "2026-09-15")

    assert result["status"] == "partial_success"
    assert result["completed_groups"] == 1
    assert result["failed_groups"] == 1


@pytest.mark.asyncio
async def test_stop_during_group_is_cancelled_not_failed(monkeypatch):
    events = []
    plan = {
        "status": "ready",
        "as_of_date": "2026-09-15",
        "day_type": "交易日",
        "policy_hash": "policy",
        "groups": [
            {
                "key": "features",
                "label": "Features",
                "order": 4,
                "status": "ready",
                "task_names": ["done", "not_started"],
                "skipped_task_names": [],
                "run_count": 2,
                "skip_count": 0,
            },
            {
                "key": "fundpos",
                "label": "FundPos 估算",
                "order": 5,
                "status": "ready",
                "task_names": ["fundpos.enhanced_index"],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            },
        ],
    }

    async def execute_group(_group, _db, stop_event, _day):
        stop_event.set()
        return {
            "status": "cancelled",
            "success_count": 1,
            "fail_count": 0,
            "cancelled_count": 1,
        }

    monkeypatch.setattr(service, "build_daily_update_plan", lambda *_args: _async(plan))
    monkeypatch.setattr(service, "_execute_group", execute_group)
    monkeypatch.setattr(
        service, "_send_response_callback", lambda *args: events.append(args)
    )
    service._is_running = False

    result = await service.handle_run_daily_update(object(), "2026-09-15")

    assert result["status"] == "cancelled"
    assert result["failed_groups"] == 0
    assert plan["groups"][0]["status"] == "cancelled"
    assert "失败" not in plan["groups"][0]["action"]
    assert plan["groups"][1]["status"] == "cancelled"
    assert events[-1][0] == "DAILY_UPDATE_COMPLETE"


@pytest.mark.asyncio
async def test_failed_upstream_blocks_downstream_domains(monkeypatch):
    calls = []
    plan = {
        "status": "ready",
        "as_of_date": "2026-09-15",
        "day_type": "交易日",
        "policy_hash": "policy",
        "groups": [
            {
                "key": key,
                "label": label,
                "order": order,
                "status": "ready",
                "task_names": [key],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            }
            for order, (key, label) in enumerate(
                (("collection", "数据采集"), ("pit", "PIT"), ("features", "Features")),
                start=1,
            )
        ],
    }

    async def execute_group(group, *_args):
        calls.append(group["key"])
        return {"status": "error", "error": "source unavailable"}

    monkeypatch.setattr(service, "build_daily_update_plan", lambda *_args: _async(plan))
    monkeypatch.setattr(service, "_execute_group", execute_group)
    monkeypatch.setattr(service, "_send_response_callback", lambda *_args: None)
    service._is_running = False

    result = await service.handle_run_daily_update(object(), "2026-09-15")

    assert result["status"] == "error"
    assert calls == ["collection"]
    assert plan["groups"][0]["status"] == "error"
    assert plan["groups"][1]["status"] == "blocked"
    assert plan["groups"][2]["status"] == "blocked"
    assert plan["groups"][1]["blocked_by"] == ["数据采集"]
    assert "未启动" in plan["groups"][2]["action"]


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_domain", [None, "collection", "pit", "features"])
async def test_workday_failure_crosses_policy_skipped_factor_domain(
    monkeypatch, discovered_tasks, failed_domain
):
    calls = []
    monkeypatch.setattr(
        service.candidate_maintenance,
        "build_candidate_monthly_maintenance_plan",
        lambda *_args, **_kwargs: {"status": "ready"},
    )

    async def execute_group(group, *_args):
        calls.append(group["key"])
        return {"status": "error" if group["key"] == failed_domain else "success"}

    monkeypatch.setattr(service, "_execute_group", execute_group)
    monkeypatch.setattr(service, "_send_response_callback", lambda *_args: None)
    monkeypatch.setattr(service, "_is_running", False)

    result = await service.handle_run_daily_update(CalendarDB(), "2026-09-15")
    groups = {group["key"]: group for group in result["plan"]["groups"]}

    assert groups["factors"]["status"] == "skipped_policy"
    if failed_domain is None:
        assert result["status"] == "success"
        assert calls == [
            "collection",
            "pit",
            "features",
            "fund_pool_facts",
            "etf_candidate_monthly",
            "etf_usable_pool",
            "industry_index_library",
            "fundpos",
        ]
    else:
        expected = ["collection", "pit", "features"]
        independent = [] if failed_domain == "collection" else ["fund_pool_facts", "etf_usable_pool"]
        assert calls == expected[: expected.index(failed_domain) + 1] + independent
        for key in ("etf_candidate_monthly", "fundpos"):
            assert groups[key]["status"] == "blocked"
        assert groups["etf_usable_pool"]["status"] == ("blocked" if failed_domain == "collection" else "success")
        if failed_domain != "features":
            assert groups["features"]["status"] == "blocked"
            assert groups["features"]["blocked_by"] == [groups["pit"]["label"]]


@pytest.mark.asyncio
async def test_candidate_failure_does_not_block_independent_fundpos(monkeypatch):
    calls = []
    plan = {
        "status": "ready",
        "as_of_date": "2026-10-15",
        "day_type": "交易日",
        "policy_hash": "policy",
        "groups": [
            {
                "key": "features",
                "label": "Features",
                "order": 4,
                "depends_on": [],
                "status": "ready",
                "task_names": ["etf_product_facts_current"],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            },
            {
                "key": "etf_candidate_monthly",
                "label": "ETF候选池月度维护",
                "order": 5,
                "depends_on": ["features"],
                "status": "ready",
                "task_names": ["etf_candidate_ai_monthly"],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            },
            {
                "key": "etf_usable_pool",
                "label": "ETF可用池筛选",
                "order": 6,
                "depends_on": ["features", "etf_candidate_monthly"],
                "status": "ready",
                "task_names": ["etf_usable_pool"],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            },
            {
                "key": "fundpos",
                "label": "FundPos 估算",
                "order": 6,
                "depends_on": ["features"],
                "status": "ready",
                "task_names": ["fundpos.enhanced_index"],
                "skipped_task_names": [],
                "run_count": 1,
                "skip_count": 0,
            },
        ],
    }

    async def execute_group(group, *_args):
        calls.append(group["key"])
        if group["key"] == "etf_candidate_monthly":
            return {"status": "error", "error": "model unavailable"}
        return {"status": "success", "success_count": 1}

    monkeypatch.setattr(service, "build_daily_update_plan", lambda *_args: _async(plan))
    monkeypatch.setattr(service, "_execute_group", execute_group)
    monkeypatch.setattr(service, "_send_response_callback", lambda *_args: None)
    service._is_running = False

    result = await service.handle_run_daily_update(object(), "2026-10-15")

    assert result["status"] == "partial_success"
    assert calls == ["features", "etf_candidate_monthly", "fundpos"]
    assert plan["groups"][2]["status"] == "blocked"
    assert plan["groups"][3]["status"] == "success"


@pytest.mark.asyncio
async def test_pit_cancelled_tasks_are_not_counted_as_failures(monkeypatch):
    plan = SimpleNamespace(plan_hash="pit-plan", units=[object(), object()])
    monkeypatch.setattr(
        service.pit_service,
        "plan_pit_execution",
        lambda *_args, **_kwargs: _async(plan),
    )
    monkeypatch.setattr(
        service.pit_service,
        "execute_pit_plan",
        lambda *_args, **_kwargs: _async(
            [
                {"task": "completed", "status": "success"},
                {"task": "not_started", "status": "cancelled"},
            ]
        ),
    )

    result = await service._run_pit(
        object(),
        ["completed", "not_started"],
        asyncio.Event(),
        date(2026, 9, 15),
    )

    assert result["status"] == "cancelled"
    assert result["success_count"] == 1
    assert result["fail_count"] == 0
    assert result["cancelled_count"] == 1


@pytest.mark.asyncio
async def test_plan_failure_restores_running_state_and_notifies_gui(monkeypatch):
    events = []

    async def fail_plan(*_args):
        raise RuntimeError("plan unavailable")

    monkeypatch.setattr(service, "build_daily_update_plan", fail_plan)
    monkeypatch.setattr(
        service, "_send_response_callback", lambda *args: events.append(args)
    )
    service._is_running = False

    result = await service.handle_run_daily_update(object(), "2026-09-15")

    assert result["status"] == "error"
    assert service.is_daily_update_running() is False
    assert events[-1][0] == "DAILY_UPDATE_COMPLETE"
    assert events[-1][1]["result"]["error"] == "plan unavailable"


async def _async(value):
    return value


@pytest.mark.asyncio
@pytest.mark.parametrize("day, factor_due", [("2026-09-15", False), ("2026-09-13", True)])
async def test_registered_etf_flow_and_weekly_p_in_routine_plan(discovered_tasks, monkeypatch, day, factor_due):
    from alphahome.factors.tasks.pg import PFactorTask
    from alphahome.features.recipes.mv.market.etf_flow_daily import ETFFlowDailyMV

    monkeypatch.setattr(service.FeatureRegistry, "discover", lambda: [ETFFlowDailyMV])
    plan = await service.build_daily_update_plan(CalendarDB(), day)
    groups = {group["key"]: group for group in plan["groups"]}
    assert ETFFlowDailyMV.name in groups["features"]["task_names"]
    assert (PFactorTask.name in groups["factors"]["task_names"]) == factor_due


@pytest.mark.asyncio
async def test_industry_discovery_rechecks_after_upstream_even_when_preview_noop(discovered_tasks):
    plan = await service.build_daily_update_plan(CalendarDB(), "2026-09-15")
    groups = {g["key"]: g for g in plan["groups"]}
    assert groups["industry_index_library"]["status"] == "ready"
    assert groups["industry_clusters_monthly"]["status"] == "skipped_policy"
    assert groups["industry_clusters_monthly"]["depends_on"] == ["pit", "industry_index_library"]


@pytest.mark.asyncio
async def test_industry_price_gate_is_rechecked_after_upstream(discovered_tasks, monkeypatch):
    monkeypatch.setattr(service.industry_automation, "preview_clusters",
                        lambda *_args, **_kwargs: {"status": "blocked", "reason": "benchmark_month_end_not_ready"})
    group = await service._build_industry_group(CalendarDB(), date(2026, 9, 15), order=9, library=False)
    assert group["status"] == "ready"


def test_industry_library_failure_blocks_clusters_but_not_fundpos():
    groups = {"industry_index_library": {"depends_on": ["features"]},
              "features": {"depends_on": []}, "pit": {"depends_on": []}}
    failed = {"industry_index_library": "行业指数母库维护"}
    assert service._failed_dependency_labels(
        {"depends_on": ["pit", "industry_index_library"]}, groups, failed) == ["行业指数母库维护"]
    assert service._failed_dependency_labels({"depends_on": ["features"]}, groups, failed) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("batch, cutoff", [
    ("2026-12-18", "2026-12-11"), ("2026-12-19", "2026-12-18"),
    ("2026-12-20", "2026-12-18"), ("2026-12-24", "2026-12-18"),
])
async def test_factor_adapter_uses_prior_completed_friday(monkeypatch, batch, cutoff):
    from datetime import date
    from unittest.mock import AsyncMock

    run = AsyncMock(return_value={"status": "success"})
    monkeypatch.setattr(service.factor_service, "run_factor_execution", run)
    db, stop = object(), asyncio.Event()
    await service._run_factors(db, ["factor_g"], stop, date.fromisoformat(batch))
    run.assert_awaited_once_with(db, ["factor_g"], "smart", end_date=cutoff, stop_event=stop)
