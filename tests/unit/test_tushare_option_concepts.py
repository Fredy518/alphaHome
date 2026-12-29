from datetime import date, datetime
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from alphahome.fetchers.tasks.option import tushare_option_positions as option
from alphahome.fetchers.tasks.stock import tushare_concept_history as concept
from alphahome.gui.services.daily_update_service import _collection_cadence
from scripts.maintenance.check_tushare_option_concepts import coverage, due_date, missing_segments
from scripts.maintenance.install_tushare_option_concepts import TASKS
from scripts.production.data_updaters.tushare import option_concepts_daily as runner


def task(cls, mode="smart"):
    db = SimpleNamespace(table_exists=AsyncMock(return_value=True), fetch=AsyncMock(return_value=[]))
    return cls(db_connection=db, api=SimpleNamespace(query=AsyncMock()),
               api_token="test", update_type=mode)


def greek(day="20261225"):
    return dict(ts_code="10000001.SH", trade_date=day, contract_name="购", contract_id="10000001",
                symbol="510050C", call_put="认购", delta=0.234, gamma=1.02,
                theta=-0.07, vega=0.12, rho=0.03)


def test_dedicated_daily_scope_preserves_existing_providers():
    classes = [option.TushareOptionFactor, option.TushareOptionOiOrg, option.TushareOptionRankOrg,
               concept.TushareStockTsMemberDaily, concept.TushareStockTdxMemberDaily,
               concept.TushareStockThsMemberDaily, concept.TushareStockKplMemberDaily]
    assert {t.name for t in classes} == set(TASKS)
    assert {t.api_name for t in classes} == {
        "opt_factor", "opt_oi_org", "opt_rank_org", "ts_member", "tdx_member", "ths_member", "kpl_member"}
    for cls in classes:
        assert cls.skip_unchanged_upserts and cls.reject_conflicting_primary_keys
        assert _collection_cadence(cls, cls.name) == "daily"


@pytest.mark.asyncio
async def test_opt_factor_must_use_two_identical_date_filters(monkeypatch):
    monkeypatch.setattr(option, "get_trade_days_between", AsyncMock(return_value=["20261224", "20261225"]))
    t = task(option.TushareOptionFactor, "manual")
    batches = await t.get_batch_list("20261224", "20261225")
    assert batches == [dict(start_date=d, end_date=d) for d in ("20261224", "20261225")]
    t.api.query.return_value = pd.DataFrame([greek()])
    df = await t.fetch_batch(batches[1])
    assert df.delta.iloc[0] == 0.234
    assert "trade_date" not in t.api.query.await_args.kwargs
    with pytest.raises(ValueError, match="one session"):
        await t.fetch_batch(dict(start_date="20261224", end_date="20261225"))
    with pytest.raises(ValueError, match="unexpected dates"):
        await t.fetch_batch(batches[0])
    t.api.query.return_value = pd.DataFrame()
    with pytest.raises(ValueError, match="no rows"):
        await t.fetch_batch(batches[1])


def test_reject_duplicate_risk_rows_and_nonfinite_values():
    with pytest.raises(ValueError, match="duplicate"):
        option.TushareOptionFactor.validate_payload(pd.DataFrame([greek(), greek()]))
    with pytest.raises(ValueError, match="non-finite"):
        option.TushareOptionFactor.validate_payload(pd.DataFrame([dict(greek(), gamma=float("inf"))]))


@pytest.mark.asyncio
async def test_previously_observed_contract_cannot_silently_vanish():
    t = task(option.TushareOptionFactor)
    t.sessions = ["20261225"]
    t.api.query.return_value = pd.DataFrame([greek()])
    t.db.fetch.return_value = [(date(2026, 12, 25), "10000002.SH")]
    with pytest.raises(ValueError, match="lost previously"):
        await t.fetch_batch(dict(start_date="20261225", end_date="20261225"))


@pytest.mark.asyncio
async def test_previously_observed_snapshot_cannot_silently_vanish():
    t = task(concept.TushareStockThsMemberDaily)
    t.trading_days = {"20261225"}
    t.db.fetch.return_value = [(date(2026, 12, 25), "885800.TI")]
    df = pd.DataFrame([concept.pack_snapshot("ths_member", "885801.TI", "20261225", {"a": "b"})])
    with pytest.raises(ValueError, match="lost a previously"):
        await t._save_data(df)


@pytest.mark.asyncio
async def test_rank_pagination_splits_on_open_sessions(monkeypatch):
    days = ["20261224", "20261225"]
    monkeypatch.setattr(option, "get_trade_days_between", AsyncMock(return_value=days))
    t = task(option.TushareOptionRankOrg, "manual")
    params, = await t.get_batch_list(days[0], days[-1])
    def sample(day):
        row = dict.fromkeys(t.fields, "test")
        row.update(trade_date=day, rank_no=0, indicator_value=100, change_value=-2)
        return pd.DataFrame([row, dict(row, rank_no=1)])
    t.api.query.side_effect = [RuntimeError("pagination guard reached"), sample(days[0]), sample(days[1])]
    result = await t.fetch_batch(params)
    assert list(result.rank_no) == [0, 1, 0, 1]
    assert len(t.api.query.await_args_list) == 3


@pytest.mark.asyncio
async def test_board_slices_read_dated_directories_not_current_count(monkeypatch):
    days = ["20261224", "20261225"]
    monkeypatch.setattr(concept, "get_trade_days_between", AsyncMock(return_value=days))
    t = task(concept.TushareStockTdxMemberDaily, "manual")
    def listing(day):
        return pd.DataFrame([dict(ts_code=k, trade_date=day, name="样本", idx_type=v, idx_count=1)
                             for k, v in [("A.TDX", "概念板块"), ("B.TDX", "地区板块")]])
    t.api.query.side_effect = [listing(day) for day in days]
    batches = await t.get_batch_list(days[0], days[1])
    assert batches == [dict(ts_code="A.TDX", start_date=days[0], end_date=days[1])]
    t.api.query.side_effect = None
    t.api.query.return_value = pd.DataFrame([dict(ts_code="A.TDX", trade_date=days[0],
                                                 con_code="a", con_name="原始名")])
    df = await t.fetch_batch(batches[0])
    assert set(df.source_status) == {"matched", "missing"}
    assert json.loads(df.iloc[0].member_map) == {"a": "原始名"}
    assert pd.isna(df.iloc[1].member_count) and df.iloc[1].member_map is None
    t.update_type = "smart"
    with pytest.raises(ValueError, match="differ"):
        await t.fetch_batch(batches[0])


def test_no_backfill_by_carry_forward_or_using_latest_ths_label():
    rec = concept.pack_rows("ths_member", [("885800.TI", "20261225", "600000.SH", "样本")],
                            {}, {"20261224", "20261225"})
    assert len(rec) == 1 and rec[0]["trade_date"] == "20261225"
    assert rec[0]["board_name"] is None and rec[0]["reported_count"] is None
    assert rec[0]["source_status"] == "observed"


@pytest.mark.parametrize("trade,ref,expected", [
    (False, ("板块", 1), "off_calendar"),
    (True, None, "unlisted"),
    (True, ("板块", 2), "count_mismatch"),
    (True, ("板块", 1), "matched"),
])
def test_separate_raw_anomalies_from_observed_history(trade, ref, expected):
    row = concept.pack_snapshot("ts_member", "800001.TS", "20261225", {"x": "名称"}, ref, trading=trade)
    assert row["source_status"] == expected


def test_no_duplicate_or_conflicting_identities():
    row = ("801859.KP", "20261225", "600000.SH", "地方国企")
    rec = concept.pack_rows("kpl_member", [row], {}, {"20261225"})[0]
    assert rec["board_name"] == "地方国企"
    assert json.loads(rec["member_map"]) == {"600000.SH": None}
    with pytest.raises(ValueError, match="duplicate"):
        concept.pack_rows("kpl_member", [row, row], {}, {"20261225"})
    with pytest.raises(ValueError, match="conflicting"):
        concept.pack_rows("kpl_member", [row, (*row[:2], "600001.SH", "其他")], {}, {"20261225"})


@pytest.mark.asyncio
async def test_ts_pagination_guard_splits_tied_dates(monkeypatch):
    t = task(concept.TushareStockTsMemberDaily)
    assert t.page_size == 5000
    t.api.query.side_effect = [RuntimeError("pagination guard reached"), pd.DataFrame(), pd.DataFrame()]
    await t._source(dict(ts_code="800001.TS", start_date="20261224", end_date="20261225"), None)
    calls = t.api.query.await_args_list
    assert calls[1].kwargs["end_date"] == "20261224"
    assert calls[2].kwargs["start_date"] == "20261225"


def test_missing_single_venue_detected_even_if_other_market_reported():
    days = {"20191220", "20191223", "20200812", "20261225"}
    present = {("20191220", "SH"), ("20191223", "SH"), ("20191223", "SZ"),
               ("20200812", "SZ"), ("20261225", "SZ")}
    starts = {"SH": "20150209", "SZ": "20191223"}
    assert missing_segments(days, present, starts, {("20200812", "SH")}) == [("20261225", "SH")]


@pytest.mark.asyncio
async def test_tdx_requeries_a_repeated_page_instead_of_silently_deduplicating():
    t = task(concept.TushareStockTdxMemberDaily, "manual")
    first = pd.DataFrame([dict(ts_code="880973.TDX", trade_date="20250820",
                               con_code="000028.SZ", con_name="国药一致")])
    second = first.assign(trade_date="20250821")
    duplicate = pd.concat([first, first, second, second])
    args = dict(ts_code="880973.TDX", start_date="20250820", end_date="20250821")
    t.api.query.side_effect = [duplicate, first, second]
    result = await t._source(args, None)
    assert result.trade_date.tolist() == ["20250820", "20250821"]
    assert t.api.query.await_count == 3
    t.api.query.side_effect = [duplicate, pd.concat([first, first])]
    with pytest.raises(ValueError, match="duplicate concept member"):
        await t._source(args, None)


def test_ready_gate_is_not_just_latest_timestamp():
    calendar = {"20250718", "20250721", "20250722"}
    checks = coverage("stock_tdx_member_daily", calendar, {"20250722": 1})
    assert checks["known_blank_days"] == ["20250718"] and checks["unexpected_gaps"] == ["20250721"]
    assert due_date(datetime(2026, 12, 28, 19, 59)).isoformat() == "2026-12-27"
    assert due_date(datetime(2026, 12, 28, 20, 0)).isoformat() == "2026-12-28"


@pytest.mark.parametrize("collected,quality", [(True, True), (False, True), (True, False)])
def test_run_requires_both_successes(monkeypatch, collected, quality):
    monkeypatch.setattr(runner, "collect", AsyncMock(return_value=("id", collected)))
    monkeypatch.setattr("scripts.maintenance.check_tushare_option_concepts.check", lambda: {"passed": quality})
    assert runner.run(False, "manual")["passed"] is (collected and quality)
