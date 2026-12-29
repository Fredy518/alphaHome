from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.fetchers.tasks.option import exchange_session as exchange
from alphahome.fetchers.tasks.option.tushare_option_positions import TushareOptionFactor


TODAY = date.today()
D = TODAY.strftime("%Y%m%d")
OLD = (TODAY - timedelta(days=1)).strftime("%Y%m%d")


def risk_reports():
    sh = dict(TRADE_DATE=str(TODAY), SECURITY_ID="10000001", CONTRACT_SYMBOL="沪购",
              CONTRACT_ID="510050C1", CONTRACT_TYPE="认购", DELTA_VALUE="0.1",
              GAMMA_VALUE="0.2", THETA_VALUE="-0.3", VEGA_VALUE="0.4", RHO_VALUE="0.5")
    sz = dict(rowid="1", hybm="90000001", hydm="159915P1", hyjc="深沽", delta="-.1",
              theta="-.3", gamma=".2", vega=".4", rho="-.5")
    table = pd.DataFrame([list(sz.values())], columns=["序号", "合约编码", "合约代码", "合约简称",
                                                        "Delta", "Theta", "Gamma", "Vega", "Rho"])
    return [sh], dict(metadata=dict(subname=str(TODAY), recordcount=1), data=[sz]), table


@pytest.mark.asyncio
async def test_only_entire_latest_absence_can_use_exchange(monkeypatch):
    task = SimpleNamespace(api_name="opt_oi_org", sessions=[OLD, D], fields=["trade_date"])
    base = pd.DataFrame({"trade_date": [pd.Timestamp(OLD)]})
    last = pd.DataFrame({"trade_date": [pd.Timestamp(D)]})
    loader = AsyncMock(return_value=last)
    monkeypatch.setattr(exchange, "exchange_day", loader)
    for dates, vendor in [([OLD], None), ([OLD, D], None), ([OLD, D], last),
                          ([D], last), ([D], base), ([D], base.assign(extra=0))]:
        assert await exchange.complete_latest(task, dates, vendor) is vendor
    loader.assert_not_awaited()
    result = await exchange.complete_latest(task, [OLD, D], base)
    assert list(result.trade_date) == [pd.Timestamp(OLD), pd.Timestamp(D)]
    loader.assert_awaited_once_with(task, D)
    task.api_name = "opt_rank_org"
    assert await exchange.complete_latest(task, [D], None) is None


@pytest.mark.asyncio
async def test_match_contracts_dates_and_preexisting_values(monkeypatch, tmp_path):
    sh, sz, table = risk_reports()
    monkeypatch.setattr(pd, "read_excel", lambda *a, **kw: table)
    data = exchange._greeks(TODAY, sh, sz, b"x")
    assert list(data.gamma) == ["0.2", ".2"]
    assert list(data.theta) == ["-0.3", "-.3"]
    monkeypatch.setattr(exchange, "_reports", lambda *a: (data.copy(), tmp_path))
    task = SimpleNamespace(api_name="opt_factor", fields=TushareOptionFactor.fields,
                           schema_def=TushareOptionFactor.schema_def, logger=Mock(),
                           validate_payload=TushareOptionFactor.validate_payload,
                           get_full_table_name=lambda: "tushare.option_factor", db=Mock())
    quotes = [(c, False) for c in data.ts_code]
    task.db.fetch = AsyncMock(side_effect=[quotes + [("extra", False)]])
    with pytest.raises(ValueError, match="quote_coverage"):
        await exchange.exchange_day(task, D)
    task.db.fetch = AsyncMock(side_effect=[quotes + [("expired", True)], []])
    frame = await exchange.exchange_day(task, D)
    row = list(frame.iloc[0])
    row[-1] = 0.123
    task.db.fetch = AsyncMock(side_effect=[quotes, [row]])
    with pytest.raises(ValueError, match="stored_value_conflict"):
        await exchange.exchange_day(task, D)
    table.iloc[0, -1] = "0"
    with pytest.raises(ValueError, match="risk_export"):
        exchange._greeks(TODAY, sh, sz, b"x")
    sz["metadata"]["subname"] = OLD
    with pytest.raises(ValueError, match="risk_date"):
        exchange._greeks(TODAY, sh, sz, b"x")


@pytest.mark.asyncio
async def test_positions_require_top_five_both_sides_and_unique_mapping():
    groups, sz = [], []
    for i in range(3):
        rows = []
        for n in range(1, 6):
            record = {}
            for j, cp in enumerate("CP", 1):
                rows.append(dict(TRADE_DATE=str(TODAY), UNDERLYING_SYMBOL=f"沪{i}", CALL_OR_PUT=cp,
                                 MEMBER_RANK=n, MEMBER_ABBR=f"甲{n}", HOLD_QUANTITY="1,000", MEMBER_HOLD="10"))
                for field, value in dict(bdzqjc=f"深{i}(15991{i})", hyjc=f"乙{n}", hymc=n,
                                         bdzqccsl="2,000", hyzccsl="10").items():
                    record[field + str(j)] = value
            sz.append(record)
        groups.append(rows)
    data = exchange._positions(TODAY, groups, dict(metadata=dict(subname=str(TODAY)), data=sz))
    assert len(data) == 60 and data.vol_ratio.iloc[-1] == 0.5
    mapping = [(f"沪{i}", f"OP51000{i}.SH") for i in range(3)]
    db = SimpleNamespace(fetch=AsyncMock(return_value=mapping))
    await exchange._check_positions(db, TODAY, data)
    with pytest.raises(ValueError, match="position_market"):
        await exchange._check_positions(db, TODAY, data.iloc[:-1].copy())
    data.loc[0, "rank_no"] = 2
    with pytest.raises(ValueError, match="position_rank"):
        await exchange._check_positions(db, TODAY, data)
    db.fetch.return_value = mapping + [("沪0", "another")]
    with pytest.raises(ValueError, match="position_mapping"):
        await exchange._check_positions(db, TODAY, data)
