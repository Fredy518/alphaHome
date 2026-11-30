import logging
from datetime import date
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.sources.tushare.tushare_task import TushareTask
from alphahome.fetchers.tasks.stock.tushare_stock_dcmember import (
    TushareStockDcMemberTask,
)
from alphahome.fetchers.tasks.stock.tushare_stock_kplmember import (
    TushareStockKplMemberTask,
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "task_type",
    [TushareStockDcMemberTask, TushareStockKplMemberTask],
)
async def test_smart_monthly_member_marks_current_incomplete_month_as_expected(task_type):
    task = object.__new__(task_type)
    task.logger = logging.getLogger(task_type.name)
    task.db = AsyncMock()
    task.get_latest_date_for_task = AsyncMock(return_value=date(2026, 8, 31))

    batches = await task.get_batch_list(
        update_type=UpdateTypes.SMART,
        start_date="20260901",
        end_date="20260915",
    )

    assert batches == []
    assert "没有新的完整月末批次" in task._smart_skip_reason
    assert "2026-08-31" in task._smart_skip_reason


@pytest.mark.asyncio
async def test_dc_offset_limit_partitions_by_same_day_board(monkeypatch):
    day = "20261130"
    boards = ["BK0001.DC", "BK0002.DC"]
    task = object.__new__(TushareStockDcMemberTask)
    task.logger = logging.getLogger(task.name)
    task.page_size = 5000
    task.api = AsyncMock()
    task.api.query.return_value = pd.DataFrame({"ts_code": boards, "trade_date": day})
    fetch = AsyncMock(side_effect=[
        ValueError("50101: offset不能大于100000"),
        *(pd.DataFrame({"ts_code": [code], "con_code": ["000001.SZ"], "trade_date": [day]}) for code in boards)
    ])
    monkeypatch.setattr(TushareTask, "fetch_batch", fetch)
    result = await task.fetch_batch({"trade_date": day})
    assert list(result.ts_code) == boards
    assert [call.args[0].get("ts_code") for call in fetch.await_args_list] == [None, *boards]
