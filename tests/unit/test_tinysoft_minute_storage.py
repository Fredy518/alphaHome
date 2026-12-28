"""One-minute units and failure boundaries. No database or provider connections."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.common import config_manager
from alphahome.fetchers.sources.tinysoft import minute_store as store
from alphahome.fetchers.tasks.fund.tinysoft_fund_minute import TinySoftFundMinuteTask as Fund
from alphahome.fetchers.tasks.index.tinysoft_index_minute import TinySoftIndexMinuteTask as Index
from alphahome.fetchers.tasks.stock.tinysoft_stock_minute import TinySoftStockMinuteTask as Stock
from scripts.production import tinysoft_minute as cli

TARGET = "postgresql://127.0.0.1:59444/alphahome_test_minute"
DAILY = "postgresql://127.0.0.1:59444/alphahome_test_daily"


def task(kind, **cfg):
    return kind(
        db_connection=SimpleNamespace(connection_string=DAILY),
        api=AsyncMock(),
        tinysoft_config={"mode": "opi"},
        minute_database_url="",
        task_config=cfg,
    )


def frame(symbols):
    return pd.DataFrame(
        [
            dict(
                StockID=code,
                date="2026-12-25 09:31",
                open=10,
                high=10,
                low=10,
                close=10,
                vol=1250,
                amount=12500,
            )
            for code in symbols
        ]
    )


@pytest.mark.parametrize(
    "cls,id_", [(Stock, "SH600000"), (Stock, "SZ000001"), (Fund, "SH510300"), (Fund, "SZ159919")]
)
def test_stock_and_fund_normalized_once(cls, id_):
    raw = frame([id_])
    data = task(cls).process_data(raw)
    assert data.volume.tolist() == [12.5]
    assert data.amount.tolist() == [12.5]
    assert raw.vol.tolist() == [1250]
    assert task(cls, normalize_units=False).process_data(raw).volume.tolist() == [1250]


def test_mixed_index_market_in_one_batch():
    raw = frame(
        ["SH000001", "SH000016", "SH000300", "SH000905", "SZ399001", "SZ399006", "CSI000300"]
    )
    # The legacy global factor must not double-divide SH indices.
    got = task(Index, volume_scale=0.01).process_data(raw)
    assert got.volume.tolist() == [1250] * 4 + [12.5] * 3
    assert got.amount.tolist() == [12.5] * 7
    custom = task(Index, volume_scale_by_market={"CSI": 1}).process_data(raw)
    assert custom.volume.tolist() == [1250] * 4 + [12.5] * 2 + [1250]
    assert task(Index, normalize_units=False).process_data(raw).volume.tolist() == [1250] * 7


def test_units_follow_returned_stock_id_even_with_request_alias():
    raw = frame(["SH000300", "CSI000300"])
    raw["ts_code"] = ["000300.CSI", "000300.SH"]
    assert task(Index).process_data(raw).volume.tolist() == [1250, 12.5]


@pytest.mark.parametrize("factor", [0, -1, float("nan"), float("inf")])
def test_invalid_scale_rejected(factor):
    with pytest.raises(ValueError, match="有限正数"):
        task(Stock, volume_scale=factor).process_data(frame(["SZ000001"]))


@pytest.mark.parametrize("cls", [Stock, Fund, Index])
def test_trading_month_uses_shanghai_time(cls):
    raw = frame(["SH000300"])
    raw["date"] = "2026-12-31T16:01:00+00:00"
    got = task(cls).process_data(raw)
    assert got.trade_date.tolist() == [date(2027, 1, 1)]
    assert store.month_ranges(got) == [(date(2027, 1, 1), date(2027, 2, 1))]
    got.loc[0, "trade_date"] = date(2026, 12, 31)
    with pytest.raises(ValueError, match="交易日"):
        store.month_ranges(got)


def test_config_routes_only_to_explicit_destination(monkeypatch):
    monkeypatch.delenv("ALPHAHOME_MINUTE_DATABASE_URL", raising=False)
    config = {"database": {"url": DAILY}}
    monkeypatch.setattr(config_manager._config_manager, "load_config", lambda: config)
    assert config_manager.get_minute_database_url() is None
    config["minute_database"] = {"url": TARGET}
    assert config_manager.get_minute_database_url() == TARGET
    monkeypatch.setenv("ALPHAHOME_MINUTE_DATABASE_URL", "")
    assert config_manager.get_minute_database_url() is None
    monkeypatch.setenv("ALPHAHOME_MINUTE_DATABASE_URL", TARGET + "_two")
    assert config_manager.get_minute_database_url() == TARGET + "_two"
    assert store.validate_url(TARGET, DAILY) == "alphahome_test_minute"


@pytest.mark.parametrize(
    "url",
    [
        "",
        DAILY,
        DAILY.replace("127.0.0.1", "localhost"),
        "postgresql://127.0.0.1:59999/alphadb",
        "postgresql://u:secret@host:bad/foo",
        TARGET + "?database=prod",
    ],
)
def test_refuse_ambiguous_endpoint_without_echoing_credentials(url):
    with pytest.raises(ValueError) as error:
        store.validate_url(url, DAILY)
    assert "secret" not in str(error.value)


@pytest.mark.asyncio
async def test_missing_minute_database_never_opens_daily_connection():
    obj = task(Stock)
    obj.reference_db.connect = AsyncMock()
    result = await obj.execute()
    assert result["status"] == "error"
    obj.api.query_panel.assert_not_called()
    obj.reference_db.connect.assert_not_called()
    obj.api.close.assert_awaited_once()


@pytest.mark.parametrize("config", [{"cycle": "5m"}, {"normalize_units": False}])
@pytest.mark.asyncio
async def test_write_rejects_mixed_frequencies_or_units(config, monkeypatch):
    obj = Stock(
        db_connection=None,
        api=AsyncMock(),
        minute_database_url=TARGET,
        tinysoft_config={"mode": "opi"},
        task_config=config,
    )
    connect = AsyncMock()
    monkeypatch.setattr(obj.db, "connect", connect)
    result = await obj.execute()
    assert result["status"] == "error"
    connect.assert_not_called()
    obj.api.query_panel.assert_not_called()


def test_manual_cli_requires_bounded_scope():
    with pytest.raises(SystemExit):
        cli.arguments(
            ["run", "stock", "--codes", "invalid", "--start", "20260101", "--end", "20260102"]
        )
    args = cli.arguments(
        [
            "run",
            "stock",
            "--codes",
            "SZ000001",
            "000001.SZ",
            "--start",
            "20260101",
            "--end",
            "20260102",
        ]
    )
    assert args.codes == ["000001.SZ"]
