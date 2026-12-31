"""Failures during an empty disclosure period must not look like missing data."""

import asyncio
import json
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.common.collection_receipt import task_receipt
from alphahome.fetchers.sources.tinysoft.tinysoft_api import (
    TinySoftAuthError,
    TinySoftRateLimitError,
    TinySoftTransientError,
)
from alphahome.fetchers.tasks.stock.tinysoft_stock_fina_pit_ext import (
    TinySoftStockFinaPitExtTask,
)


def build():
    api = AsyncMock()
    task = TinySoftStockFinaPitExtTask(
        db_connection=object(),
        api=api,
        tinysoft_config={},
        task_config={
            "max_retries": 2,
            "retry_delay": 0,
            "concurrent_limit": 1,
            "skip_failed_symbols": True,
        },
    )
    task._save_data = AsyncMock(return_value={"rows": 1})
    task._determine_date_range = AsyncMock(
        return_value={"start_date": "20260101", "end_date": "20261231"}
    )
    task.retry_delay = 0
    task.max_retries = 2
    task.concurrent_limit = 1
    return task, api


def data(code="SH600000"):
    return pd.DataFrame(
        {
            "StockID": [code],
            "截止日": [20260930],
            "公布日": [20261030],
            "每股收益(摊薄)": [1.2],
        }
    )


async def run(task, codes=None):
    return await task.execute(
        ts_codes=codes or ["600000.SH", "600001.SH"],
        smart_symbol_batch_size=2,
        metric_profiles=task.default_metric_profiles[:1],
    )


def receipt(task, r):
    return task_receipt(dict(task_name=task.name, status=r["status"], result=r))


@pytest.mark.asyncio
async def test_transient_batch_retry_does_not_fan_out():
    t, api = build()
    api.call_dataframe_for_stocks.side_effect = [TinySoftTransientError("test"), data()]
    r = await run(t)
    assert r["status"] == "success" and r["validation"]
    assert api.call_dataframe_for_stocks.await_count == 2
    api.call_dataframe.assert_not_called()
    t._save_data.assert_awaited_once()
    assert receipt(t, r)["pit_fetch_errors"] == 1
    assert receipt(t, r)["pit_fetch_samples"][0]["reason"] == "transient"


@pytest.mark.asyncio
async def test_single_symbol_failure_never_saves_other_symbols_even_with_legacy_skip():
    t, api = build()
    api.call_dataframe_for_stocks.side_effect = NotImplementedError()
    api.call_dataframe.side_effect = [data(), ValueError("secret_test")]
    r = await run(t)
    assert r["status"] == "error" and not r["retryable"]
    t._save_data.assert_not_awaited()
    rec = receipt(t, r)
    assert rec["pit_fetch_errors"] == 1
    assert rec["pit_fetch_samples"] == [
        dict(
            first_code="600001.SH",
            last_code="600001.SH",
            table_id=42,
            symbol_count=1,
            reason="provider_error",
        )
    ]
    assert "secret_test" not in json.dumps(rec)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exc,reason",
    [(TinySoftAuthError, "authentication"), (TinySoftRateLimitError, "rate_limited")],
)
async def test_blocked_provider_does_not_dispatch_remaining_batches(exc, reason):
    t, api = build()
    api.call_dataframe_for_stocks.side_effect = exc("secret_test")
    r = await run(t, ["600000.SH", "600001.SH", "600002.SH", "600003.SH"])
    assert r["status"] == "error" and not r["retryable"]
    api.call_dataframe.assert_not_awaited()
    assert api.call_dataframe_for_stocks.await_count == 1
    t._save_data.assert_not_awaited()
    assert receipt(t, r)["pit_fetch_samples"][0]["reason"] == reason
    api.call_dataframe_for_stocks.side_effect = None
    api.call_dataframe_for_stocks.return_value = data()
    again = await run(t)
    assert again["status"] == "success" and receipt(t, again)["pit_fetch_errors"] == 0


@pytest.mark.asyncio
async def test_empty_response_stays_empty():
    t, api = build()
    api.call_dataframe_for_stocks.return_value = pd.DataFrame()
    r = await run(t)
    assert r["status"] in ("no_data", "expected_no_data")
    t._save_data.assert_not_awaited()
    api.call_dataframe.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhausted_transient_aborts_before_save():
    t, api = build()
    api.call_dataframe_for_stocks.side_effect = TimeoutError()
    r = await run(t)
    assert r["status"] == "error" and r["retryable"]
    assert api.call_dataframe_for_stocks.await_count == 2
    assert r["pit_fetch_errors"] == 2
    t._save_data.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_is_not_an_empty_result():
    t, api = build()
    api.call_dataframe_for_stocks.side_effect = asyncio.CancelledError()
    r = await run(t)
    assert r["status"] == "cancelled"
    t._save_data.assert_not_awaited()


def test_receipt_rejects_untrusted_samples():
    t, _ = build()
    sample = dict(
        table_id=44,
        first_code="600000.SH",
        last_code="600001.SH",
        symbol_count=2,
        reason="transient",
        raw="sensitive",
    )
    rec = receipt(
        t,
        {
            "status": "error",
            "validation": False,
            "pit_fetch_samples": [
                None,
                dict(sample, first_code="sensitive"),
                dict(sample, reason="sensitive"),
                sample,
            ],
        },
    )
    assert rec["validation"] is False and len(rec["pit_fetch_samples"]) == 1
    assert "sensitive" not in json.dumps(rec)
