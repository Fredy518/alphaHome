"""Production receipt, actual daily scheduler and frozen close dependencies, offline."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from alphahome.governance import dependencies as deps
from alphahome.governance.planning import configuration
from alphahome.gui.services import daily_update_service as daily
from scripts.production.data_updaters.tushare import (
    data_collection_smart_update_production as prod,
)

EXT = "tinysoft_stock_fina_pit_ext"
INCOME = "tushare_fina_income"
CASH = "tushare_fina_cashflow"
BALANCE = "tushare_fina_balancesheet"
HOLDER = "tushare_stock_holdertrade"
SOURCE = "host=127.0.0.1 port=5432 dbname=fixture user=unit_test"
DAY = "2026-12-31"


def record(*failed):
    graph = deps.DependencyGraph()
    names = sorted(graph.financial)
    return dict(
        contract_version="collection_receipt_v1",
        dry_run=False,
        terminal=True,
        run_id="run",
        started_at=DAY + "T20:04:00+08:00",
        target_fingerprint="test",
        finished_at=DAY + "T20:11:04+08:00",
        collection_success=not failed,
        exit_code=int(bool(failed)),
        selected_tasks=names,
        results=[
            dict(task_name=n, status="partial_success" if n in failed else "success")
            for n in names
        ],
        batch_outcome=dict(
            status="failed" if failed else "success",
            optional_failures=[],
            blocking_tasks=list(failed),
            required_tasks=names,
        ),
    )


@pytest.mark.parametrize(
    "fault,blocked",
    [
        (EXT, set()),
        (HOLDER, {"holdertrade_weekly"}),
        ("tushare_fina_disclosure", set()),
        ("tushare_fina_indicator", set()),
        (CASH, {"pit_cashflow_quarterly", "stock_cashflow_quarterly"}),
        (
            INCOME,
            {
                "pit_income_quarterly",
                "pit_financial_indicators",
                "stock_income_quarterly",
                "factor_p",
                "factor_g",
            },
        ),
        (
            BALANCE,
            {
                "pit_balance_quarterly",
                "pit_financial_indicators",
                "stock_balance_quarterly",
                "factor_p",
                "factor_g",
            },
        ),
        (
            "tushare_fina_express",
            {
                "pit_income_quarterly",
                "pit_balance_quarterly",
                "pit_financial_indicators",
                "stock_income_quarterly",
                "stock_balance_quarterly",
                "factor_p",
                "factor_g",
            },
        ),
        (
            "tushare_fina_forecast",
            {
                "pit_income_quarterly",
                "pit_financial_indicators",
                "stock_income_quarterly",
                "factor_p",
                "factor_g",
            },
        ),
    ],
)
def test_close_matrix(fault, blocked):
    g = deps.DependencyGraph()
    view = g.close_preview(record(fault), date.fromisoformat(DAY))
    assert (
        view["preview_only"]
        and not view["production_writes"]
        and not view["observation_credit"]
    )
    assert not view["collection_success"]
    assert set().union(*(p["blocked"] for p in view["phases"].values())) == blocked
    assert sum(len(p["eligible"]) for p in view["phases"].values()) == 10 - len(blocked)
    assert view["comparison_blockers"] == (
        [fault] if fault in {EXT, INCOME, BALANCE, CASH} else []
    )


def test_new_direct_reader_cannot_inherit_blanket_exemption():
    cfg, reg = configuration()
    reg["pit_income_quarterly"]["inputs"].append("rawdata.fina_pit_ext")
    g = deps.DependencyGraph((cfg, reg))
    assert g.partition(["factor_g", "holdertrade_weekly"], {EXT}) == (
        ["holdertrade_weekly"],
        {"factor_g": [EXT]},
    )
    reg["pit_income_quarterly"]["requires"] = ["factor_g"]
    with pytest.raises(ValueError, match="dependency_cycle"):
        deps.DependencyGraph((cfg, reg))


@pytest.mark.parametrize(
    "issue",
    [
        "missing",
        "duplicate",
        "wrong_day",
        "ambiguous",
        "unknown",
        "cancelled",
        "wrong_status",
        "validation",
        "nonterminal",
        "dry",
        "cleanup",
        "missing_target",
        "unexplained_skip",
        "optional",
    ],
)
def test_unusable_evidence_cannot_grant_admission(issue):
    r = record(EXT)
    row = next(x for x in r["results"] if x["task_name"] == INCOME)
    if issue == "missing":
        r["results"].pop()
    if issue == "duplicate":
        r["results"].append(row)
    if issue == "wrong_day":
        r["finished_at"] = "2026-12-30T23:00:00+08:00"
    if issue == "ambiguous":
        row["commit_state"] = "ambiguous"
    if issue == "unknown":
        row["status"] = "unknown"
    if issue == "cancelled":
        row["status"] = "cancelled"
    if issue == "wrong_status":
        r["collection_success"] = True
    if issue == "validation":
        row["validation"] = False
    if issue == "nonterminal":
        r["terminal"] = False
    if issue == "dry":
        r["dry_run"] = True
    if issue == "cleanup":
        r["error_type"] = "RuntimeError"
    if issue == "missing_target":
        r["target_fingerprint"] = None
    if issue == "unexplained_skip":
        row["status"] = "expected_skip"
    if issue == "optional":
        r["batch_outcome"]["optional_failures"] = [EXT]
    with pytest.raises(ValueError):
        deps.DependencyGraph().close_preview(r, date.fromisoformat(DAY))


def routes():
    records = [
        dict(child=a, parent=p) for a, parents in deps._ROUTES.items() for p in parents
    ]
    records.extend(
        dict(child=t["target"], parent=None)
        for t in configuration()[1].values()
        if t["kind"] == "feature"
    )
    return records


async def exercise(
    monkeypatch,
    tmp_path,
    failed=(),
    *,
    pit_failure=None,
    fault=None,
    skipped_factor=False,
):
    graph = deps.DependencyGraph()
    names = sorted(graph.financial)
    entries = [
        dict(
            task_name=n,
            status="partial_success" if n in failed else "success",
            attempts=1,
        )
        for n in names
    ]
    assets = routes()
    if fault == "routes":
        assets.append(dict(child="rawdata.fina_income", parent="tinysoft.fina_pit_ext"))
    db = SimpleNamespace(connection_string=SOURCE, fetch=AsyncMock(return_value=assets))
    quality = AsyncMock(return_value=dict(status="matched"))
    late = AsyncMock()
    monkeypatch.setattr(
        "alphahome.common.financial_quality.check_recent_statements", quality
    )
    monkeypatch.setattr("alphahome.common.financial_late.recover_recent", late)
    monkeypatch.setattr(
        prod.UnifiedTaskFactory,
        "_task_registry",
        {n: SimpleNamespace(data_source="test") for n in names},
    )

    class Updater(prod.DataCollectionProductionUpdater):
        def __init__(self, **kwargs):
            super().__init__(**kwargs, receipt_dir=tmp_path, trigger_origin="manual")
            self.initialize = AsyncMock(return_value=True)
            self.get_fetch_tasks = AsyncMock(return_value=names)
            self.execute_tasks_parallel = AsyncMock(return_value=entries)
            self.print_execution_summary = Mock()

        async def run_production_update(self):
            result = await super().run_production_update()
            if fault == "receipt":
                self.receipt_recorded = False
            if fault == "target":
                self.run_id = "other"
            return result

    monkeypatch.setattr(daily, "_load_collection_updater_class", lambda: Updater)
    groups = []
    for key, tasks, parents in [
        ("collection", names, []),
        ("pit", graph.phases["pit"], ["collection"]),
        ("factors", graph.phases["weekly"], ["pit"]),
        ("features", graph.phases["views"] + ["stock_fina_indicator"], ["factors"]),
        (
            "fund_pool_facts",
            ["etf_product_facts_current", "lof_product_facts_current"],
            ["collection"],
        ),
    ]:
        groups.append(
            dict(
                key=key,
                task_names=tasks,
                run_count=len(tasks),
                label=key,
                order=len(groups) + 1,
                skip_count=0,
                depends_on=parents,
                status="skipped_policy"
                if key == "factors" and skipped_factor
                else "ready",
            )
        )
    plan = dict(
        groups=groups,
        policy_hash="test",
        dependency_hash=graph.digest,
        contracts_match=fault != "contracts",
        day_type="test",
        as_of_date=DAY,
    )
    monkeypatch.setattr(daily, "build_daily_update_plan", AsyncMock(return_value=plan))
    monkeypatch.setattr(daily, "_send", Mock())
    nas = Mock(return_value=False)
    monkeypatch.setattr(daily, "_request_nas_sync", nas)
    called = []

    async def pit(_db, tasks, *args):
        called.extend(tasks)
        return dict(
            status="partial_success" if pit_failure else "success",
            plan_hash="pit",
            results=[
                dict(
                    task=n,
                    status="error" if n == pit_failure else "success",
                    plan_hash="pit",
                )
                for n in tasks
            ],
        )

    async def features(tasks, *args):
        called.extend(tasks)
        return dict(status="success")

    async def factors(_db, tasks, *args):
        return await features(tasks)

    monkeypatch.setattr(daily, "_run_pit", pit)
    monkeypatch.setattr(daily, "_run_factors", factors)
    monkeypatch.setattr(daily, "_run_features", features)
    result = await daily.handle_run_daily_update(db, DAY)
    if failed or pit_failure:
        nas.assert_not_called()
    if EXT in failed:
        late.assert_not_awaited()
        quality.assert_not_awaited()
    return result, {g["key"]: g for g in groups}, set(called)


@pytest.mark.asyncio
async def test_extension_error_does_not_mean_source_is_healthy(monkeypatch, tmp_path):
    result, groups, called = await exercise(monkeypatch, tmp_path, [EXT])
    assert result["status"] == "partial_success" and result["failed_groups"] == 1
    assert result["isolated_failures"] == [EXT]
    assert deps.DependencyGraph().compute <= called
    assert groups["collection"]["status"] == "error"
    o = groups["collection"]["result"]["batch_outcome"]
    assert o["blocking_tasks"] == [EXT] and o["optional_failures"] == []
    assert (
        o["financial_late_replay"]["blocked_by"] == [EXT]
        and o["financial_quality"]["status"] == "blocked"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed",
    [
        [INCOME],
        [CASH],
        [HOLDER],
        ["tushare_fina_indicator"],
        [EXT, CASH],
        [INCOME, BALANCE, CASH],
    ],
)
async def test_only_submitted_tasks_run(monkeypatch, tmp_path, failed):
    result, groups, called = await exercise(monkeypatch, tmp_path, failed)
    assert result["status"] == "partial_success"
    ordered = [
        t for g in groups.values() if g["key"] != "collection" for t in g["task_names"]
    ]
    ready, denied = deps.DependencyGraph().partition(ordered, failed)
    assert set(ready) == called and not set(denied) & called
    assert groups["fund_pool_facts"]["status"] == "success"
    assert "pit_income_quarterly" in groups["pit"]["task_names"]
    if INCOME in failed:
        assert groups["factors"]["status"] == "blocked"
        assert groups["features"]["blocked_tasks"]["stock_income_quarterly"] == [INCOME]
    if CASH in failed and INCOME not in failed:
        assert (
            groups["pit"]["status"] == "partial_success"
            and groups["factors"]["status"] == "success"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["receipt", "target", "routes", "contracts"])
async def test_unsafe_scope_reverts_to_group_block(monkeypatch, tmp_path, fault):
    result, groups, called = await exercise(monkeypatch, tmp_path, [EXT], fault=fault)
    assert result["status"] == "error" and not called
    assert all(g["status"] == "blocked" for k, g in groups.items() if k != "collection")


@pytest.mark.asyncio
async def test_skipped_stage_cannot_erase_root(monkeypatch, tmp_path):
    _, groups, called = await exercise(
        monkeypatch, tmp_path, [INCOME], skipped_factor=True
    )
    assert (
        "stock_income_quarterly" not in called and "stock_cashflow_quarterly" in called
    )
    assert groups["factors"]["status"] == "skipped_policy"


@pytest.mark.asyncio
async def test_pit_failure_is_scoped_separately(monkeypatch, tmp_path):
    result, groups, called = await exercise(
        monkeypatch, tmp_path, pit_failure="pit_financial_indicators"
    )
    assert result["status"] == "partial_success" and "factor_p" not in called
    assert "stock_income_quarterly" in called and "holdertrade_weekly" in called
    assert groups["factors"]["blocked_by"] == ["pit_financial_indicators"]


@pytest.mark.parametrize(
    "failed,can_compare", [(EXT, False), (CASH, False), (HOLDER, True)]
)
@pytest.mark.asyncio
async def test_revisions_require_exact_healthy_inputs(
    monkeypatch, tmp_path, failed, can_compare
):
    names = sorted(deps.DependencyGraph().financial)
    updater = prod.DataCollectionProductionUpdater(
        max_workers=1,
        receipt_dir=tmp_path,
        trigger_origin="manual",
        db_manager=SimpleNamespace(connection_string=SOURCE),
        manage_factory_lifecycle=False,
    )
    updater.initialize = AsyncMock(return_value=True)
    updater.get_fetch_tasks = AsyncMock(return_value=names)
    updater.execute_tasks_parallel = AsyncMock(
        return_value=[
            dict(task_name=n, status="partial_success" if n == failed else "success")
            for n in names
        ]
    )
    monkeypatch.setattr(updater, "print_execution_summary", Mock())
    monkeypatch.setattr(
        prod.UnifiedTaskFactory,
        "_task_registry",
        {n: SimpleNamespace(data_source="test") for n in names},
    )
    check = AsyncMock(
        return_value=dict(status="review", end=DAY, revision_requests=[{"case": 1}])
    )
    late = AsyncMock(return_value={"counts": {"inserted": 0}})
    monkeypatch.setattr(
        "alphahome.common.financial_quality.check_recent_statements", check
    )
    monkeypatch.setattr("alphahome.common.financial_late.recover_recent", late)
    assert await updater.run_production_update() is False
    assert check.await_count == late.await_count == int(can_compare)
    assert updater.receipt_recorded and updater.batch_outcome["blocking_tasks"] == [
        failed
    ]


def test_all_financial_failure_combinations():
    from scripts.validation.financial_isolation import check_matrix

    assert len(check_matrix(deps.DependencyGraph())) == 512
