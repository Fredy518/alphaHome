"""Contracts at the task, historical-data and orchestration boundaries."""

import asyncio
import logging
import runpy
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import numpy as np
import pandas as pd
import pytest

from alphahome.curation.etf_candidate_ai_automation import _fact_quality_issues
from alphahome.factors.core.g_factor_calculator import GFactorCalculator
from alphahome.fetchers.tasks.macro.fred_macro_sofr import FredMacroSofrTask
from alphahome.gui.services import daily_update_service as daily
from alphahome.integrations.fundpos.production import (
    FundposProductionError,
    assess_run_manifest,
)
from alphahome.pit import pit_data_update_production as pit
from alphahome.pit.disclosure import (
    FINANCIAL_PIT_CONTRACT,
    PUBLIC_AVAILABILITY_BASIS,
    validate_public_inputs,
)

ROOT = Path(__file__).resolve().parents[2]


def validator():
    task = object.__new__(FredMacroSofrTask)
    task.logger = logging.getLogger("validation")
    return task


def test_real_sofr_numpy_false_is_a_reported_failure():
    data = pd.DataFrame({"date": ["2026-01-01"], "sofr": [99.0]})
    passed, output, details = validator()._validate_data(data)
    assert not passed and details["status"] == "failed"
    pd.testing.assert_frame_equal(output, data)


def test_nullable_ranked_masks_are_applied_by_position_including_duplicate_indexes():
    task = validator()
    data = pd.DataFrame(
        {"x": pd.array([pd.NA, 1, 9, 2], dtype="Float64")}, index=[3, 3, 3, 9]
    )
    task.validations = [
        lambda df: df.x.le(5),
        lambda df: df.x.gt(1),
        lambda df: np.bool_(True),
    ]
    passed, output, details = task._validate_data(data, validation_mode="filter")
    assert not passed and details["result_rows"] == 1
    assert output.index.tolist() == [9]


@pytest.mark.parametrize(
    "bad", [None, np.bool_(False), 1, pd.Series([True], index=[1]), pd.Series(["yes"])]
)
def test_bad_or_unaligned_validator_cannot_pass_filter(bad):
    task = validator()
    task.validations = [lambda df: bad]
    passed, output, _ = task._validate_data(
        pd.DataFrame({"x": [1]}), validation_mode="filter"
    )
    assert not passed and output.empty


@pytest.mark.parametrize("dtype", ["object", "string"])
@pytest.mark.parametrize("column", ["availability_basis", "pit_contract_version"])
def test_missing_disclosure_metadata_rejected(column, dtype):
    df = pd.DataFrame(
        {
            "ann_date": ["2026-01-01"] * 2,
            "availability_basis": [PUBLIC_AVAILABILITY_BASIS] * 2,
            "pit_contract_version": [FINANCIAL_PIT_CONTRACT] * 2,
        },
        dtype=dtype,
    )
    validate_public_inputs(df, "2026-01-01")
    df.loc[1, column] = pd.NA
    with pytest.raises(ValueError):
        validate_public_inputs(df, "2026-01-01")


@pytest.mark.parametrize(
    "ann,issue",
    [
        (None, "nav_ann_date_missing"),
        ("2026-02-01", "nav_not_known_as_of"),
        ("2026-01-27", "nav_not_known_as_of"),
        ("2026-01-30", None),
    ],
)
def test_etf_nav_must_be_public_by_snapshot(ann, issue):
    fact = dict(
        as_of_date="2026-01-30",
        price_date="2026-01-30",
        nav_date="2026-01-28",
        nav_ann_date=ann,
        share_date="2026-01-30",
        aum_100m=1,
        amount_20d_100m=2,
        age_months=30,
        amount_20d_days=20,
        total_fee_pct=0,
        core_facts_complete=True,
    )
    dates = {k: "2026-01-28" for k in ("price_date", "nav_date", "share_date")}
    assert _fact_quality_issues(
        fact, facts_as_of="2026-01-30", minimum_fact_dates=dates
    ) == ([issue] if issue else [])


def test_g_uses_one_sparse_friday_window_for_both_inputs():
    g = object.__new__(GFactorCalculator)
    g.es_params = {}
    frame = pd.DataFrame(
        {
            "calc_date": pd.to_datetime(["2026-01-09", "2025-02-14"]),
            "p_score": [50, 30],
        },
        index=[8, 8],
    )
    current = frame.iloc[0]
    assert g._get_yoy_p_factor_data(frame, current.calc_date).p_score == 30
    assert g._build_yoy_delta_series_52w(frame) == [20.0]
    g.es_params["yoy_match_tolerance_days"] = 30
    assert g._get_yoy_p_factor_data(frame, current.calc_date) is None
    assert g._build_yoy_delta_series_52w(frame) == []
    # For an equidistant match prefer the earlier Friday, independent of input order.
    frame["calc_date"] = pd.to_datetime(["2025-01-17", "2025-01-03"])
    assert g._get_yoy_p_factor_data(frame, current.calc_date).p_score == 30


@pytest.mark.asyncio
async def test_child_cancellation_blocks_descendants_and_preserves_independent_branches(
    monkeypatch,
):
    groups = [
        dict(
            key=k,
            label=k,
            run_count=1,
            skip_count=0,
            order=i,
            status="ready",
            depends_on=deps,
        )
        for i, (k, deps) in enumerate(
            [("pit", []), ("features", ["pit"]), ("other", [])]
        )
    ]
    plan = dict(
        as_of_date="2026-01-30", day_type="weekday", groups=groups, policy_hash="test"
    )
    monkeypatch.setattr(daily, "build_daily_update_plan", AsyncMock(return_value=plan))
    monkeypatch.setattr(daily, "_send", lambda *args: None)
    run = AsyncMock(side_effect=[{"status": "cancelled"}, {"status": "success"}])
    monkeypatch.setattr(daily, "_execute_group", run)
    result = await daily.handle_run_daily_update(object())
    assert result["status"] == "cancelled" and result["cancelled_groups"] == 1
    assert [g["status"] for g in groups] == ["cancelled", "blocked", "success"]
    assert run.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "required,status", [(True, "partial_success"), (False, "success")]
)
async def test_terminal_receipt_failure_is_visible(monkeypatch, required, status):
    class Updater:
        def __init__(self, **kwargs):
            self.stats = dict(
                total_tasks=1, successful_tasks=1, failed_tasks=0, skipped_tasks=0
            )
            self.receipt_dir = "test" if required else None
            self.receipt_recorded = False
            self.receipt_error = "PermissionError" if required else None
            self.batch_outcome = {"status": "success"}
            self.last_results = [{"status": "success"}]

        async def run_production_update(self):
            return True

    monkeypatch.setattr(daily, "_load_collection_updater_class", lambda: Updater)
    result = await daily._run_collection(object(), ["sample"], asyncio.Event(), {})
    assert result["status"] == status
    assert result["collection_success"] and bool(result["error_message"]) == required


@pytest.mark.parametrize(
    "counts",
    [
        {"failed": 10},
        {"ok": 11, "unavailable": -1},
        {"ok": 1.1},
        {"ok": True},
        {"ok": 0},
        {"unavailable": 1},
    ],
)
def test_bad_status_cannot_pass_fundpos_coverage(counts):
    manifest = dict(
        model_family="equity",
        status_counts=counts,
        valuation_date="2026-01-30",
        information_cutoff="2026-01-30",
        provenance=dict(provider="alphadb", sql_mode="read_only"),
    )
    with pytest.raises(FundposProductionError):
        assess_run_manifest(
            manifest, family="enhanced_index", minimum_count_coverage=0.8
        )


@pytest.mark.parametrize("code", [0, 1])
def test_compatibility_pit_exit_code(monkeypatch, code):
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(pit, "main", AsyncMock(return_value=code))
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(
            str(
                ROOT
                / "scripts/production/data_updaters/pit/pit_data_update_production.py"
            ),
            run_name="__main__",
        )
    assert exit_info.value.code == code


@pytest.mark.parametrize("suffix", ["", "_quarterly"])
def test_windows_launchers_resolve_sibling_scripts(suffix, monkeypatch, tmp_path):
    folder = ROOT / "scripts/production/factor_calculators/g_factor"
    batch = folder / f"start_parallel_g_factor_calculation{suffix}.bat"
    script = batch.with_suffix(".py")
    text = batch.read_text(encoding="utf8")
    assert script.is_file() and f'"%~dp0{script.name}"' in text
    assert "exit /b %errorlevel%" in text.lower()
    # Execute argument parsing and allocation only, never launch production workers.
    from alphahome.factors.pipelines import cli

    calls = []
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(
        sys,
        "argv",
        [str(script), "--start_year", "2025", "--end_year", "2025", "--workers", "1"],
    )
    monkeypatch.setattr(cli, "_start_worker", lambda *args: calls.append(args))
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(str(script), run_name="__main__")
    assert exit_info.value.code == 0 and len(calls) == 1
    mode = "quarter" if suffix else "year"
    worker, args, _ = calls[0]
    assert worker == folder / f"g_factor_parallel_by_{mode}.py" and worker.is_file()
    assert ("2025Q4" if suffix else "2025") in args


def test_compatibility_pit_preserves_unexpected_failure(monkeypatch):
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(
        pit, "main", AsyncMock(side_effect=RuntimeError("preflight failed"))
    )
    with pytest.raises(RuntimeError, match="preflight failed"):
        runpy.run_path(
            str(
                ROOT
                / "scripts/production/data_updaters/pit/pit_data_update_production.py"
            ),
            run_name="__main__",
        )


@pytest.mark.parametrize(
    "invalid",
    ["valuation_date", "information_cutoff", "empty_applicable", "invalid_reason"],
)
def test_manifest_requires_dates_and_positive_applicable_count(invalid):
    manifest = dict(
        model_family="equity",
        status_counts={"ok": 1},
        valuation_date="2026-01-30",
        information_cutoff="2026-01-30",
        provenance=dict(provider="alphadb", sql_mode="read_only"),
    )
    if invalid == "empty_applicable":
        manifest.update(status_counts={"unavailable": 1}, reason_counts={"excluded": 1})
    elif invalid == "invalid_reason":
        manifest.update(reason_counts={"excluded": -1})
    else:
        del manifest[invalid]
    with pytest.raises(FundposProductionError):
        assess_run_manifest(
            manifest,
            family="enhanced_index",
            minimum_count_coverage=0,
            non_applicable_reasons=["excluded"],
        )
