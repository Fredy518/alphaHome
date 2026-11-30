from datetime import date, datetime
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from openpyxl import Workbook

from alphahome.fetchers.sources.wind.edb import _read_book
from alphahome.fetchers.tasks.macro.global_allocation_daily import (
    FredHighYieldOAS, FredTreasuryRealYield10Y, observations,
)


def test_fred_window_retains_zero_rates_and_month_end_weekends():
    raw = pd.DataFrame({"observation_date": ["2025-05-29", "2025-05-30", "2025-05-31", "2025-06-02"],
                        "value": [None, 0, -0.1, None]})
    window = {"start_date": "20250530", "end_date": "20250602"}
    result = observations(raw, "value", window)
    assert result["date"].tolist() == [date(2025, 5, 30), date(2025, 5, 31)]
    assert result["value"].tolist() == [0, -0.1]
    with pytest.raises(ValueError, match="Non-positive"):
        observations(raw, "value", window, positive=True)
    with pytest.raises(ValueError, match="Invalid dates"):
        observations(pd.concat([raw, raw]), "value", window)


@pytest.mark.asyncio
async def test_paginated_ice_table_uses_full_csv(monkeypatch):
    module = "alphahome.fetchers.tasks.macro.global_allocation_daily"
    monkeypatch.setattr(module + "._ice_observation_table", lambda _: None)
    raw = pd.DataFrame({"observation_date": ["2025-05-31", "2025-06-02"], "BAMLH0A0HYM2": [3.5, 3.6]})
    monkeypatch.setattr(module + ".FredAPI.fetch_series", AsyncMock(return_value=raw))
    task = FredHighYieldOAS(db_connection=None)
    data = await task.fetch_batch({"start_date": "20250601", "end_date": "20250602"})
    assert data["value"].tolist() == [3.6]
    assert FredTreasuryRealYield10Y.series_id == "DFII10"


def test_wind_codes_and_excel_zero_placeholders(tmp_path):
    codes = ("M0067855", "G8322317", "G1147401")
    book = Workbook()
    for label in ("Wind", "国家", "指标名称", "频率", "单位", "指标ID", "时间区间", "来源", "更新时间"):
        fields = codes if label == "指标ID" else ("日",) * 3
        book.active.append((label, *fields))
    book.active.append((datetime(2025, 5, 30), 7.1234, 0, -0.1))
    book.active.append((datetime(2025, 5, 31), 0, -999999, 0))
    path = tmp_path / "response.xlsx"
    book.save(path)
    book.close()
    result = _read_book(path, codes, "20250530", "20250531")
    assert dict(zip(result.series_id, result.value)) == {"M0067855": 7.1234, "G1147401": -0.1}
    with pytest.raises(ValueError, match="series or frequency"):
        _read_book(path, tuple(reversed(codes)), "20250530", "20250531")
