from datetime import date
from decimal import Decimal
import json
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.common.financial_period_audit import (
    FIELDS, anomaly_flags, multiset, periods_for_week, reconcile,
)
from alphahome.common.financial_quality import classify, check_recent_statements
from alphahome.common.financial_source_versions import resolve_financial_source_versions
from alphahome.fetchers.tasks.finance.tushare_fina_income import TushareFinaIncomeTask
from alphahome.fetchers.tasks.stock.tinysoft_stock_fina_pit_ext import TinySoftStockFinaPitExtTask


@pytest.mark.parametrize("new,old,status", [
    (123, 124, "match"), (0, 50, "zero_difference"), (3, None, "null_amount"),
    (100000, 100, "unit_mismatch"), (1, 10000, "unit_mismatch"),
    (50, -10, "sign_difference"), (50, 40, "same_date_difference"),
])
def test_status(new, old, status):
    assert classify(dict(published=1, benchmark_date=1, amount=new, benchmark=old)) == status


def test_source_and_benchmark_coverage_are_distinct():
    row = dict(published=None, benchmark_date=10, amount=None, benchmark=100, issuer=False)
    assert classify(row) == "missing_source"
    assert classify(dict(row, issuer=True)) == "issuer_fallback"
    assert classify(dict(row, published=1, benchmark_date=None)) == "missing_benchmark"
    assert classify(dict(row, published=1, amount=200)) == "different_date_review"


def test_weekly_rotation_and_anomalies():
    assert periods_for_week(date(2026, 12, 17))[:2] == [date(2026, 9, 30), date(2026, 6, 30)]
    assert periods_for_week(date(2027, 1, 1))[0] == date(2026, 12, 31)
    flags = anomaly_flags(dict(a=10**10, b=10**9), dict(a=10**7, b=10**6), ["a", "b"], "a")
    assert set(flags) == {"possible_unit_1000", "yoy_jump"}
    assert anomaly_flags({"n_cashflow_act": -2}, {"n_cashflow_act": 3}, [], "n_cashflow_act") == ["cash_sign_change"]


@pytest.mark.asyncio
async def test_recent_window_excludes_third_quarter():
    db = AsyncMock()
    db.fetch.return_value = []
    result = await check_recent_statements(db, date(2026, 12, 17))
    assert result["start"] == "2026-04-01"
    assert result["status"] == "no_data"


def rows():
    row = dict(ts_code="600155.SH", end_date="20260630", ann_date="20260831",
               f_ann_date="20260831", report_type="1", comp_type="1",
               **dict.fromkeys(FIELDS[46].split(), 1))
    return pd.DataFrame([dict(row, update_flag="0", n_income_attr_p=10000),
                         dict(row, update_flag="1", n_income_attr_p=10)])


def test_reconcile_never_picks_a_conflicting_revision():
    frame = rows()
    local = frame.iloc[:1].drop(columns=["report_type", "comp_type", "update_flag"])
    result = reconcile(frame, local.copy(), 46, date(2026, 6, 30))
    assert result["issues"][0]["status"] == "value_difference"
    assert multiset(frame) == multiset(frame.iloc[::-1])
    assert multiset(frame) != multiset(pd.concat([frame, frame]))
    result = reconcile(frame.assign(update_flag="1"), local.copy(), 46, date(2026, 6, 30))
    assert [r["status"] for r in result["issues"]] == ["ambiguous"]


def test_postgres_numeric_nan_is_a_review_item_not_an_amount():
    frame = rows()
    local = frame.iloc[1:].drop(columns=["report_type", "comp_type", "update_flag"])
    local["n_income_attr_p"] = Decimal("NaN")
    result = reconcile(frame, local, 46, date(2026, 6, 30))
    assert {r["status"] for r in result["issues"]} == {"non_finite_db", "one_null"}
    json.dumps(result, default=str, allow_nan=False)
    assert classify(dict(amount=Decimal("NaN"), benchmark=1, published=1, benchmark_date=1)) == "null_amount"
    assert not anomaly_flags({"a": Decimal("NaN")}, {"a": Decimal("100")}, ["a"], "a")


@pytest.mark.asyncio
async def test_financial_metadata_survives_the_task_pipeline():
    task = TushareFinaIncomeTask(None, api_token="test", api=object(), task_config={})
    assert (task.date_column, task.page_size, task.smart_lookback_days) == ("ann_date", 3000, 30)
    task._save_to_database = AsyncMock(return_value=1)
    frame = task.data_transformer.process_data(rows())
    await task._save_data(frame, ensure_table=False)
    saved = task._save_to_database.await_args.args[0]
    assert saved.n_income_attr_p.tolist() == [10]
    assert len(saved.attrs["received_source_versions"]) == 2
    assert json.loads(saved.attrs["financial_selected_flags"])[0]["update_flag"] == "1"
    with pytest.raises(ValueError, match="revision_flag_invalid"):
        resolve_financial_source_versions(frame.iloc[:1].assign(update_flag=None),
                                          task.primary_keys, "update_flag", "update_time")


def test_same_publication_keeps_both_periods():
    task = TinySoftStockFinaPitExtTask(None, api=object(), tinysoft_config={}, task_config={})
    profile = next(p for p in task._resolve_metric_profiles() if p["table_id"] == 46)
    raw = pd.DataFrame([{"截止日": p, "公布日": 20261030, "StockID": "SH600155",
                         "finance_source": profile["finance_source"], "source_table_id": 46,
                         "metric_defs": profile["metric_defs"],
                         **{x["field_name"]: Decimal("100.25") for x in profile["metric_defs"]}}
                        for p in (20260630, 20260930)])
    result = task.process_data(raw)
    assert len(result) == 12 and not result.duplicated(task.primary_keys).any()
    assert result.report_date.nunique() == 2
