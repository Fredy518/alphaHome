from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from alphahome.factors import repair
from alphahome.pit.calculators.financial_indicators_calculator import FinancialIndicatorsCalculator
from alphahome.pit.pit_income_quarterly_manager import PITIncomeQuarterlyManager
from alphahome.features.recipes.mv.stock.stock_fina_indicator import StockFinaIndicatorMV
from alphahome.features.recipes.mv.stock.stock_sharefloat_schedule import StockSharefloatScheduleMV
from alphahome.features.recipes.mv.stock.stock_income_quarterly import StockIncomeQuarterlyMV


def observations():
    return [
        dict(ts_code="000001.SZ", end_date=end.date(), ann_date=end.date(), balance_ann_date=end.date(),
             data_source="report", tot_assets=200, tot_equity=100,
             revenue=50, oper_cost=30, operate_profit=10, n_income_attr_p=5)
        for end in reversed(pd.date_range("2024-03-31", periods=6, freq="QE"))
    ]


def compute(rows):
    calculator = FinancialIndicatorsCalculator(Mock())
    return calculator._calculate_validated_event_record("X", date(2025, 8, 1), rows[0], rows)


@pytest.mark.parametrize("indices", [[0], [0, 1, 2], [0, 1, 2, 4], [0, 1, 1, 3]])
def test_incomplete_ttm_does_not_pass_on_extreme_leverage(indices):
    data = observations()
    data[0]["tot_assets"] = 999999
    out = compute([data[i] for i in indices])
    assert out["data_quality"] == "invalid"
    assert all(out.get(key) is None for key in ("roe_excl_ttm", "roa_excl_ttm", "gpa_ttm", "roi_ttm"))


@pytest.mark.parametrize("missing", [1, 3, 4])
def test_missing_cost_only_affects_gross_margin(missing):
    data = observations()
    for row in data[:missing]:
        row["oper_cost"] = None
    data[1].update(tot_assets=None, balance_ann_date=None)
    out = compute(data)
    assert out.get("gpa_ttm") is None
    assert out["roe_excl_ttm"] == 20 and out["roa_excl_ttm"] == 10
    assert out["operating_margin_ttm"] == 20 and out["data_quality"] == "normal"


def test_exact_prior_year_visible_and_no_nearest_period_substitution():
    data = observations()
    data[4].update(n_income_attr_p=-10, restatement_date=date(2025, 7, 16))
    out = compute(data)
    assert out["n_income_yoy_growth"] == 150
    assert out["source_available_date"] == date(2025, 7, 16)
    assert out["gpa_ttm"] == 40
    del data[4]
    assert compute(data).get("n_income_yoy_growth") is None
    data[2]["conversion_status"] = "RPT_ORIG"
    assert compute(data).get("roe_excl_ttm") is None


def test_loss_base_growth_and_one_sided_forecast(monkeypatch):
    manager = PITIncomeQuarterlyManager()
    manager.logger = Mock()
    data = pd.DataFrame({
        "ts_code": ["000001.SZ"] * 3, "end_date": ["2025-03-31"] * 3,
        "ann_date": ["2025-03-01", "2025-03-02", "2025-03-03"],
        "net_profit_min": [Decimal("NaN"), None, Decimal("NaN")], "net_profit_max": [None, None, 80],
        "last_parent_net": [-100] * 3, "p_change_min": [40, -50, 50],
        "p_change_max": [60, None, None],
    })
    monkeypatch.setattr(manager, "_get_table_columns", lambda *_: set(data.columns))
    monkeypatch.setattr(manager, "context", Mock(query_dataframe=Mock(return_value=data)))
    result = manager._fetch_income_forecast("2025-01-01", "2025-04-01")
    assert result.net_profit_mid.tolist() == [-500000, -1500000, 800000]


def test_proxy_lineage_does_not_replace_conversion_status():
    manager = PITIncomeQuarterlyManager()
    manager.logger = Mock()
    data = pd.DataFrame([
        dict(ts_code="X", data_source="report", end_date="2025-03-31",
             ann_date="2025-04-20", n_income_attr_p=25),
        *[dict(ts_code="X", data_source="forecast", end_date="2025-06-30",
               ann_date=day, n_income_attr_p=100, net_profit_mid=100)
          for day in ["2025-04-18", "2025-04-21"]],
    ])
    out = manager._fill_forecast_profit_proxies(manager._quarterize_to_single(data))
    assert out.loc[1, "conversion_status"] == "FC_MID_KEEP"
    assert out.loc[1, "net_profit_mid"] == 100
    assert out.loc[1, ["n_income_attr_p", "n_income", "total_profit", "forecast_proxy_fields"]].isna().all()
    assert out.loc[2, "conversion_status"] == "QTR_DIFF_FC"
    assert out.loc[2, "forecast_proxy_fields"] == "n_income,total_profit"
    assert out.loc[2, "n_income"] == out.loc[2, "total_profit"] == 75


def test_quarterization_error_stops_preprocessing(monkeypatch):
    manager = PITIncomeQuarterlyManager()
    manager.logger = Mock()
    monkeypatch.setattr(manager, "_quarterize_to_single", Mock(side_effect=ValueError("stop here")))
    with pytest.raises(ValueError, match="stop here"):
        manager._preprocess_data(pd.DataFrame(observations()))


def test_equal_shadow_records_current_success(monkeypatch):
    service = Mock()
    calculator = Mock()
    frame = pd.DataFrame({"ts_code": ["X"]})
    calculator.compute_p_factors_pit.return_value = frame
    service._fetch_frame.return_value = frame
    monkeypatch.setattr(repair, "PFactorCalculator", Mock(return_value=calculator))
    monkeypatch.setattr(repair, "FactorRepository", Mock())
    monkeypatch.setattr(repair, "factor_frame_checksum", Mock(return_value="same"))
    monkeypatch.setattr(repair, "validate_factor_frame",
                        Mock(return_value=SimpleNamespace(expected_count=1, coverage_rate=1)))
    day = date(2026, 12, 18)
    repair.FactorRepairService._repair_p_dates(service, "repair", "run", [day], {"p_unchanged_dates": []})
    call = service.governance.record_date.call_args
    assert call.args == ("run", "factor_p", day, "success")
    assert call.kwargs["is_current"] and call.kwargs["output_checksum"] == "same"
    assert call.kwargs["details"]["repair_action"] == "shadow_unchanged"
    calculator._save_p_factors_mvp.assert_not_called()


def test_period_windows_and_share_units():
    windows = StockFinaIndicatorMV().get_create_sql()
    assert "PARTITION BY ts_code, end_date ORDER BY ann_date" in windows
    assert "DISTINCT ON (ts_code, end_date, ann_date)" in windows
    shares = StockSharefloatScheduleMV().get_create_sql()
    assert shares.count("/ (float_shares_wan * 10000.0)") == 3
    assert "f.ann_date <=" in shares and "trade_date <=" in shares
    income = StockIncomeQuarterlyMV().get_create_sql()
    assert "NULLIF(source.net_profit_min, 'NaN')" in income
    assert "prior + abs(prior)" in income


def test_batch_indicator_error_logs_period_and_continues_same_stock(caplog):
    import logging

    calculator = FinancialIndicatorsCalculator(Mock())
    calculator.logger = logging.getLogger("test_idx_fix")
    saved = []
    calculator._save_indicators_batch = lambda rows: saved.extend(rows)

    def fake_calc(ts_code, as_of_dt, row, context):
        if row["end_date"] == date(2025, 6, 30):
            raise ValueError("bad single period")
        return {"ts_code": ts_code, "end_date": row["end_date"], "roe_excl_ttm": 12.0}

    calculator._calculate_validated_event_record = fake_calc
    df = pd.DataFrame(
        [
            dict(
                ts_code="000001.SZ",
                end_date=date(2025, 6, 30),
                ann_date=date(2025, 8, 1),
                balance_ann_date=date(2025, 8, 1),
                data_source="report",
                tot_assets=200.0,
                tot_equity=100.0,
            ),
            dict(
                ts_code="000001.SZ",
                end_date=date(2025, 3, 31),
                ann_date=date(2025, 4, 25),
                balance_ann_date=date(2025, 4, 25),
                data_source="report",
                tot_assets=180.0,
                tot_equity=90.0,
            ),
        ]
    )
    from alphahome.pit.disclosure import FINANCIAL_PIT_CONTRACT, PUBLIC_AVAILABILITY_BASIS

    calculator._get_pit_data_for_calculation = lambda *args, **kwargs: df
    df["pit_contract_version"] = FINANCIAL_PIT_CONTRACT
    df["availability_basis"] = PUBLIC_AVAILABILITY_BASIS
    with caplog.at_level(logging.ERROR, logger="test_idx_fix"):
        result = calculator._calculate_batch_indicators("2025-08-01", ["000001.SZ"], ["report"])

    assert result == {"success": 1, "failed": 1, "skipped": 0}
    assert len(saved) == 1 and saved[0]["end_date"] == date(2025, 3, 31)
    assert "000001.SZ" in caplog.text
    assert "2025-06-30" in caplog.text
    assert "bad single period" in caplog.text
