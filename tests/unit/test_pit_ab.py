from datetime import date
from unittest.mock import Mock
import pandas as pd
import pytest
from alphahome.pit.pit_income_quarterly_manager import PITIncomeQuarterlyManager
from alphahome.pit.calculators.financial_indicators_calculator import (
    FinancialIndicatorsCalculator,
)


def event(end, day, source="forecast", **extra):
    return dict(
        ts_code="X",
        end_date=date.fromisoformat(end),
        ann_date=date.fromisoformat(day),
        data_source=source,
        **extra,
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_target_identity_and_revisions(reverse):
    m = PITIncomeQuarterlyManager()
    targets = pd.DataFrame(
        [
            event("2025-06-30", d, total_profit=99)
            for d in ["2025-04-10", "2025-05-10", "2025-05-30"]
        ]
    )
    targets.index = [4, 4, 5]
    reports = pd.DataFrame(
        [
            event("2025-03-31", d, "report", revenue=v, total_profit=10)
            for d, v in [("2025-04-30", 100), ("2025-05-30", 200)]
        ]
    )
    m._batch_query_historical_data = Mock(return_value=pd.DataFrame())
    if reverse:
        reports = reports.iloc[::-1]

    def fill(rows):
        return m._fill_missing_from_report(rows, True, reports)

    x = fill(targets)
    assert x.revenue.tolist() == [None, 100, 200]
    assert x.total_profit.tolist() == [99] * 3
    pd.testing.assert_frame_equal(
        x, pd.concat([fill(targets.iloc[[i]]) for i in range(3)])
    )
    m._batch_query_historical_data = Mock(return_value=reports)
    pd.testing.assert_frame_equal(x, m._fill_missing_from_report(targets))


def test_same_day_different_periods():
    m = PITIncomeQuarterlyManager()
    ends = ["2024-12-31", "2025-03-31"]
    m._batch_query_historical_data = Mock(
        return_value=pd.DataFrame(
            [event(e, "2025-04-18", "report", oper_cost=i) for i, e in enumerate(ends)]
        )
    )
    x = m._fill_missing_from_report(
        pd.DataFrame([event(e, "2025-04-20", "express") for e in ends])
    )
    assert x.oper_cost.tolist() == [0, 1]


def test_restatement_is_available_only_after_disclosure():
    calc = FinancialIndicatorsCalculator(Mock())
    calc._get_pit_data_for_calculation = Mock(
        return_value=pd.DataFrame(
            [
                event(
                    "2023-09-30",
                    "2023-10-31",
                    "report",
                    restatement_date=date(2023, 12, 13),
                    balance_ann_date=date(2023, 10, 31),
                    pit_contract_version="public_disclosure_v2",
                    availability_basis="public_disclosure_reconstructed",
                )
            ]
        )
    )
    with pytest.raises(ValueError, match="future restatement"):
        calc._calculate_batch_indicators("2023-12-12", ["X"], ["report"])
