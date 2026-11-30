from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from alphahome.fetchers.tasks.stock import month_end_batches as module
from alphahome.fetchers.tasks.stock.tushare_stock_dcmember import TushareStockDcMemberTask
from alphahome.fetchers.tasks.stock.tushare_stock_kplmember import TushareStockKplMemberTask


@pytest.mark.asyncio
@pytest.mark.parametrize('task', [TushareStockDcMemberTask, TushareStockKplMemberTask])
async def test_completed_weekend_month_fetches_last_trading_date(monkeypatch, task):
    calendar = AsyncMock(return_value=['20261028', '20261029', '20261030'])
    monkeypatch.setattr(module, 'get_trade_days_between', calendar)
    instance = SimpleNamespace(db=object(), logger=Mock(), name=task.name,
                               get_latest_date_for_task=AsyncMock(return_value=date(2026, 9, 30)))
    batches = await task.get_batch_list(instance, update_type='smart', end_date='20261102')
    assert batches == [{'trade_date': '20261030'}]
    assert calendar.call_args.kwargs['db_manager'] is instance.db


@pytest.mark.asyncio
async def test_incomplete_month_is_not_published(monkeypatch):
    calendar = AsyncMock()
    monkeypatch.setattr(module, 'get_trade_days_between', calendar)
    assert await module.month_end_batches('20261001', '20261030', object()) == []
    calendar.assert_not_called()


@pytest.mark.asyncio
async def test_no_calendar_cannot_fall_back_to_weekend(monkeypatch):
    monkeypatch.setattr(module, 'get_trade_days_between', AsyncMock(return_value=[]))
    with pytest.raises(ValueError, match='trading_calendar_missing'):
        await module.month_end_batches('20261001', '20261102', object())


@pytest.mark.asyncio
async def test_date_bounds_do_not_pull_an_earlier_trading_day(monkeypatch):
    monkeypatch.setattr(module, 'get_trade_days_between', AsyncMock(return_value=['20261030']))
    assert await module.month_end_batches('20261031', '20261031', object()) == []
