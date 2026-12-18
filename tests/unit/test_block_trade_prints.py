from decimal import Decimal
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest
from alphahome.fetchers.tasks.stock.tushare_stock_blocktrade import (
    TushareStockBlockTradeTask,
    number_prints,
)


def prints():
    row = dict(
        ts_code="920098.BJ",
        trade_date="20260720",
        buyer="A",
        seller="B",
        price=12.5,
        volume=10,
        amount=125,
    )
    return pd.DataFrame(
        [
            row,
            row,
            dict(row, volume=1.2345, amount=15.4313),
            dict(row, buyer=None, seller=None),
        ]
    )


def test_slots_keep_multiplicity_and_precision():
    x = number_prints(prints())
    pd.testing.assert_frame_equal(x, number_prints(prints().iloc[::-1]))
    assert x.print_no.tolist() == [1, 2, 3, 4]
    assert x.amount_exact.iloc[0] == Decimal("15.4313")
    assert x.amount.iloc[0] == Decimal("15.43")
    assert x.buyer.isna().sum() == 1
    assert not x.duplicated(TushareStockBlockTradeTask.primary_keys).any()


@pytest.mark.parametrize(
    "field,value",
    [
        ("volume", 0),
        ("price", None),
        ("amount", float("nan")),
        ("ts_code", ""),
        ("volume", 0.00001),
    ],
)
def test_invalid_print_fails_before_write(field, value):
    frame = prints()
    frame[field] = value
    with pytest.raises(ValueError):
        number_prints(frame)


@pytest.mark.asyncio
async def test_actual_fetch_and_save():
    raw = prints().rename(columns={"volume": "vol"})
    api = Mock(query=AsyncMock(return_value=raw))
    db = Mock()
    conn = AsyncMock()
    conn.fetchval.return_value = False
    conn.execute.return_value = "INSERT 0 4"
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def transaction():
        yield conn

    db.transaction = transaction
    task = TushareStockBlockTradeTask(db, api=api, api_token="test")
    frame = await task.fetch_batch(dict(trade_date="20260720"))
    result = await task._save_data(frame, ensure_table=False)
    assert result["rows"] == 4
    conn.fetchval.return_value = True
    with pytest.raises(ValueError, match="shrank"):
        await task._save_data(frame, ensure_table=False)


@pytest.mark.asyncio
async def test_empty_snapshot_only_valid_for_unpopulated_day():
    api = Mock(query=AsyncMock(return_value=pd.DataFrame()))
    db = Mock(fetch_val=AsyncMock(side_effect=[False, True]))
    task = TushareStockBlockTradeTask(db, api=api, api_token="test")
    assert await task.fetch_batch({"trade_date": "20260720"}) is None
    with pytest.raises(ValueError, match="empty block"):
        await task.fetch_batch({"trade_date": "20260720"})
