from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.stock import tushare_stock_margin_market as market
from alphahome.fetchers.tasks.fund.tushare_fund_csrc_new import TushareFundCsrcNew
from alphahome.gui.services.daily_update_service import _collection_cadence
from scripts.maintenance.check_tushare_margin_funds import coverage, inspect_snapshot, month_ends
from scripts.maintenance.install_tushare_margin_funds import TASKS
from scripts.production.data_updaters.tushare import margin_funds_daily as runner

Daily = market.TushareStockMarginMarketDaily
Monthly = market.TushareStockMarginMarketMonthly
Collateral = market.TushareStockMarginCollateral
Filings = TushareFundCsrcNew


def task(cls, update_type=UpdateTypes.SMART):
    db = SimpleNamespace(
        table_exists=AsyncMock(return_value=True),
        fetch=AsyncMock(return_value=[]),
        fetch_val=AsyncMock(return_value=0),
    )
    return cls(db_connection=db, api=SimpleNamespace(query=AsyncMock()), api_token="test",
               update_type=update_type)


def filing(status="受理", day="20240506"):
    return dict(title="示例申请", company="基金公司", fund_name="样本", type=None,
                report_date="20200101", status=status, status_date=day,
                report_category="申请注册", has_license=1)


def collateral(code="600000.SH", seq=1):
    return dict(trade_date="20161101", ts_code=code, seq_no=seq, name="A",
                pre_qty=11.5, change_qty=-1, qty=10.5, guar_ratio=1, guar_mcap=1,
                total_mcap=100)


def test_scoped_daily_registration():
    classes = (Daily, Monthly, Collateral, Filings)
    assert {cls.name for cls in classes} == set(TASKS)
    for cls in classes:
        assert _collection_cadence(cls, cls.name) == "daily"
        assert cls.skip_unchanged_upserts and cls.reject_conflicting_primary_keys


@pytest.mark.asyncio
async def test_no_monthly_truncation_or_partial_month():
    t = task(Monthly)
    batches = await t.get_batch_list("20120101", "20240314")
    assert all(len(pd.period_range(b["start_month"], b["end_month"], freq="M")) <= 60 for b in batches)
    assert batches[0]["start_month"] == "201201" and batches[-1]["end_month"] == "202402"
    assert sum(len(pd.period_range(b["start_month"], b["end_month"], freq="M"))
               for b in batches) == 146
    record = dict.fromkeys(t.fields, 0)
    record.update(month="202402", rzye=123.11, rqye=1.0, rzrqye=124.11, avg_maint_ratio=262.3)
    t.api.query.return_value = pd.DataFrame([record])
    data = await t.fetch_batch(batches[-1])
    assert data.month_end.iloc[0].date() == date(2024, 2, 29)
    assert data.avg_maint_ratio.iloc[0] == 262.3
    assert not await t.get_batch_list("20240301", "20240330")


@pytest.mark.asyncio
async def test_daily_dates_precision_and_reject_unbalanced_payload():
    t = task(Daily)
    batches = await t.get_batch_list("20120927", "20240201")
    assert len(batches) == 2
    assert pd.Timestamp(batches[0]["end_date"]) + timedelta(days=1) == pd.Timestamp(batches[1]["start_date"])
    record = dict.fromkeys(t.fields, 0)
    record.update(trade_date="20190701", fin_balance=9068.9, sec_balance=93.8,
                  total_balance=9162.8, maintenance_ratio=271.2)
    t.api.query.return_value = pd.DataFrame([record])
    assert (await t.fetch_batch(batches[0])).maintenance_ratio.iloc[0] == 271.2
    with pytest.raises(ValueError, match="trade date"):
        await t.fetch_batch(batches[1])
    t.api.query.return_value = pd.DataFrame([dict(record, total_balance=101)])
    with pytest.raises(ValueError, match="balance"):
        await t.fetch_batch(batches[0])


@pytest.mark.asyncio
async def test_collateral_sequence_not_identity():
    t = task(Collateral)
    batch = {"trade_date": "20161101"}
    rows = [collateral(), collateral("600001.SH", 1), collateral("600002.SH", 4)]
    t.api.query.return_value = pd.DataFrame(rows)
    assert len(await t.fetch_batch(batch)) == 3
    t.api.query.return_value = pd.DataFrame([rows[0], rows[0]])
    with pytest.raises(ValueError, match="key"):
        await t.fetch_batch(batch)


@pytest.mark.asyncio
async def test_no_silent_collateral_loss():
    t = task(Collateral)
    t.api.query.return_value = pd.DataFrame([collateral()])
    t.db.fetch_val.side_effect = [1, 1, 0, 1000]
    with pytest.raises(ValueError, match="previously observed"):
        await t.fetch_batch({"trade_date": "20161101"})
    with pytest.raises(ValueError, match="5%"):
        await t.fetch_batch({"trade_date": "20161101"})


@pytest.mark.asyncio
async def test_source_gap_replay_and_current_session(monkeypatch):
    t = task(Collateral)
    today = date.today().strftime("%Y%m%d")
    monkeypatch.setattr(market, "get_trade_days_between", AsyncMock(return_value=["20240329", "20240401", today]))
    assert await t.get_batch_list("20240329", today) == [
        {"trade_date": "20240329"}, {"trade_date": "20240401"}]
    t.api.query.return_value = pd.DataFrame()
    assert await t.fetch_batch({"trade_date": "20240329"}) is None
    assert await t.fetch_batch({"trade_date": "20240401"}) is None
    with pytest.raises(ValueError, match="missing margin"):
        await t.fetch_batch({"trade_date": "20240328"})
    t.db.fetch_val.return_value = 1
    with pytest.raises(ValueError, match="missing margin"):
        await t.fetch_batch({"trade_date": "20240401"})


@pytest.mark.asyncio
async def test_long_lag_filings_and_multiple_events_survive():
    t = task(Filings)
    windows = await t.get_batch_list("20240430", "20240507")
    assert windows[0]["start_date"] == "20160701"
    assert windows[-1]["end_date"] == "20240507"
    for a, b in zip(windows, windows[1:]):
        assert pd.Timestamp(a["end_date"]) + timedelta(days=1) == pd.Timestamp(b["start_date"])
    events = pd.DataFrame([filing(), filing("批准"), filing("受理", "20191201")])
    t.api.query.return_value = events
    batch = dict(start_date="20200101", end_date="20200101")
    data = await t.fetch_batch(batch)
    assert len(data) == 3 and not data.duplicated(t.primary_keys).any()
    assert (data.report_date > data.status_date).sum() == 1
    t.db.fetch.return_value = [(date(2020, 1, 1), "示例申请", date(2024, 5, 6), "批准")]
    assert len(await t.fetch_batch(batch)) == 3
    for partial in [events.iloc[:1], pd.DataFrame()]:
        t.api.query.return_value = partial
        with pytest.raises(ValueError, match="previously observed"):
            await t.fetch_batch(batch)


@pytest.mark.asyncio
async def test_split_saturated_filing_window_but_fail_closed_on_one_day():
    t = task(Filings)
    full = RuntimeError("pagination guard reached")
    t.api.query.side_effect = [full, pd.DataFrame([filing()]), pd.DataFrame(), full]
    assert len(await t.fetch_batch(dict(start_date="20200101", end_date="20200102"))) == 1
    calls = t.api.query.await_args_list
    assert calls[1].kwargs["end_date"] == "20200101"
    assert calls[2].kwargs["start_date"] == "20200102"
    with pytest.raises(RuntimeError, match="pagination guard"):
        await t.fetch_batch(dict(start_date="20200101", end_date="20200101"))


def test_coverage_known_gaps_do_not_mask_fresh_holes():
    earlier, lost = date(2014, 12, 10), date(2024, 1, 2)
    report = coverage(set(), {earlier, lost}, market.DAILY_GAPS)
    assert report["known_source_gaps"] == ["20141210"]
    assert report["unexpected_gaps"] == ["20240102"]
    assert list(month_ends(date(2024, 1, 1), date(2024, 3, 31))) == [date(2024, 2, 29), date(2024, 1, 31)]


@pytest.mark.parametrize("new_hole", [False, True])
def test_readiness_checks_missing_days_even_when_latest_is_current(new_hole):
    today = date(2025, 1, 8)
    dates = pd.date_range("20120927", today).date
    sessions = [d for d in dates if d.weekday() < 5]
    daily = [(d, 3000, 230, 0) for d in sessions[:-1] if d.strftime("%Y%m%d") not in market.DAILY_GAPS]
    monthly = [(d.strftime("%Y%m"), d, 3000, 230, 0)
               for d in reversed(list(month_ends(date(2012, 1, 1), today)))]
    coll = [(d, 5000) for d in sessions[:-1] if d >= date(2015, 4, 28)
            and d.strftime("%Y%m%d") not in market.COLLATERAL_GAPS]
    if new_hole:
        coll.pop(-2)
    cur = Mock()
    cur.fetchall.side_effect = [
        [(d, int(d.weekday() < 5)) for d in dates], daily,
        [(date(2014, 1, 20), True)], monthly, coll,
    ]
    cur.fetchone.side_effect = [
        (0, 0), (100, 50, date(2016, 7, 1), today, today, 2, 0, 1, 1489), (98,), (0,),
    ]
    report = inspect_snapshot(cur, today)
    assert report["passed"] is (not new_hole)
    assert report["stock_margin_coll"]["latest"] == date(2025, 1, 7)
    assert report["stock_margin_coll"]["unexpected_gaps"] == (["20250106"] if new_hole else [])


@pytest.mark.parametrize("collected,passed", [(False, True), (True, False), (True, True)])
def test_scheduler_needs_both_collection_and_readiness(monkeypatch, collected, passed):
    monkeypatch.setattr(runner, "collect", AsyncMock(return_value=("id", collected)))
    monkeypatch.setattr("scripts.maintenance.check_tushare_margin_funds.check", lambda: {"passed": passed})
    assert runner.run(False, "manual")["passed"] == (collected and passed)
