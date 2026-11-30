import logging
from datetime import datetime, timedelta
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from alphahome.common.task_system.task_factory import UnifiedTaskFactory
from alphahome.fetchers.sources.tushare.tushare_data_transformer import TushareDataTransformer
from alphahome.fetchers.tasks import discover_tasks
from alphahome.fetchers.tasks.macro.excel_macro_dr007_history import ExcelMacroDR007HistoryTask
from alphahome.fetchers.tasks.macro.excel_macro_style_rotation_legacy import ExcelMacroStyleRotationLegacyTask
from alphahome.fetchers.tasks.macro.tushare_macro_dr007 import TushareMacroDR007Task


@pytest.fixture
def task():
    task = object.__new__(TushareMacroDR007Task)
    task.logger = logging.getLogger(__name__)
    task.page_size = 2000
    task.max_pages = None
    task.data_transformer = TushareDataTransformer(task)
    return task


def source_row(**overrides):
    return {
        "trade_date": "20250527", "ts_code": "DR007.IB",
        "repo_maturity": "DR007", "weight": 1.6186, "close": 1.7,
        **overrides,
    }


def test_discovery_replaces_excel_collectors_with_online_dr007():
    discover_tasks(force_reload=True)
    for cls in (ExcelMacroDR007HistoryTask, ExcelMacroStyleRotationLegacyTask):
        assert cls.name not in UnifiedTaskFactory._task_registry
        assert cls.archived and cls.hide_from_gui
    assert "tushare_macro_dr007" in UnifiedTaskFactory._task_registry


async def test_fetch_uses_weight_not_close_and_preserves_provenance(task):
    task.api = AsyncMock()
    task.api.query.return_value = pd.DataFrame([source_row()])
    batch = {"ts_code": "DR007.IB", "start_date": "20250527", "end_date": "20250527"}
    fetched = await task.fetch_batch(await task.prepare_params(batch))
    result = task.process_data(fetched, **batch)
    row = result.iloc[0]
    assert row.dr007_pct == 1.6186
    assert row.close_pct == 1.7
    assert row.source_field == "weight"
    assert row.availability_date_proxy == row.trade_date
    assert row.evidence_status == "vendor_daily_snapshot_not_historical_vintage"
    assert task.api.query.call_args.kwargs["ts_code"] == "DR007.IB"


@pytest.mark.parametrize("changes", [
    {"weight": None}, {"weight": "bad"}, {"weight": float("inf")},
    {"weight": -1}, {"ts_code": "R007.IB"}, {"repo_maturity": "FDR007"},
    {"trade_date": "bad"}, {"trade_date": "20990101"},
])
def test_invalid_weight_instrument_or_date_fails_closed(task, changes):
    fetched = task.data_transformer.process_data(pd.DataFrame([source_row(**changes)]))
    with pytest.raises(ValueError):
        task.process_data(fetched)


def test_missing_weight_never_falls_back_to_close(task):
    frame = pd.DataFrame([source_row()]).drop(columns="weight")
    with pytest.raises(ValueError, match="missing required fields"):
        task.process_data(task.data_transformer.process_data(frame))


def test_duplicate_dates_fail_closed(task):
    fetched = task.data_transformer.process_data(pd.DataFrame([source_row(), source_row()]))
    with pytest.raises(ValueError, match="unique"):
        task.process_data(fetched)


def test_outside_requested_window_fails_closed(task):
    fetched = task.data_transformer.process_data(pd.DataFrame([source_row()]))
    with pytest.raises(ValueError, match="outside requested"):
        task.process_data(fetched, start_date="20250528")


def test_normal_execution_uses_effective_date_window(task):
    task._effective_start_date = "20250528"
    task._effective_end_date = "20250529"
    fetched = task.data_transformer.process_data(pd.DataFrame([source_row()]))
    with pytest.raises(ValueError, match="outside requested"):
        task.process_data(fetched)


def test_working_weekend_is_retained(task):
    fetched = task.data_transformer.process_data(pd.DataFrame([source_row(trade_date="20241012")]))
    assert task.process_data(fetched).iloc[0].trade_date.dayofweek == 5


async def test_batches_cover_full_range_without_gaps_or_api_truncation(task):
    batches = await task.get_batch_list(start_date="20141215", end_date="20250527")
    assert batches[0]["start_date"] == "20141215"
    assert batches[-1]["end_date"] == "20250527"
    previous = None
    for batch in batches:
        start, end = pd.Timestamp(batch["start_date"]), pd.Timestamp(batch["end_date"])
        assert batch["ts_code"] == "DR007.IB"
        assert 0 <= (end - start).days < 365
        if previous is not None:
            assert start == previous + pd.Timedelta(days=1)
        previous = end


async def test_batches_exclude_current_day_and_reject_other_codes(task):
    today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    batches = await task.get_batch_list(start_date=today - timedelta(days=3), end_date=today)
    assert batches[-1]["end_date"] == (today - timedelta(days=1)).strftime("%Y%m%d")
    assert await task.get_batch_list(start_date=today, end_date=today) == []
    with pytest.raises(ValueError, match="only accepts"):
        await task.get_batch_list(ts_code="FR007.IB")
