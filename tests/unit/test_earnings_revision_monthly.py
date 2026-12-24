from datetime import date
import pandas as pd
import pytest

from alphahome.pit.calculators.earnings_revision import (
    aggregate,
    opening_weight,
    panel,
    stock_changes,
    window_start,
)
from alphahome.pit.calculators.index_fttm_calculator import IndexFTTMCalculator
from alphahome.pit.calculators.industry_fttm_calculator import IndustryFTTMCalculator

A = date(2025, 12, 31)
B = date(2026, 1, 31)


def records():
    return [
        (org, day, y, base + (y - 2026) * 50)
        for day, base in ((A, 100), (B, 105))
        for org in ("a", "b", "c")
        for y in (2026, 2027)
    ]


def test_january_uses_new_reports_at_constant_weight():
    history = {
        "s": records()
        + [
            ("d", B, 2026, 10000),
            ("d", B, 2027, 10000),
            ("a", date(2026, 2, 1), 2026, 800),
        ]
    }
    assert stock_changes(history, A, B)["s"] == (100, 105, 3, B, 3)
    assert opening_weight(A, B) == 0
    assert opening_weight(date(2024, 6, 30), date(2024, 7, 31)) == pytest.approx(
        182 / 366
    )
    assert window_start(date(2024, 8, 31)) == date(2024, 2, 29)
    with pytest.raises(ValueError):
        opening_weight(A, date(2026, 2, 28))


def test_report_recency_conflicts_and_incomplete_coverage():
    assert "a" not in panel(
        [("a", window_start(B), 2026, 100), ("a", B, 2027, 1)], B, 2026
    )
    # A missing new leg can still use the latest valid observation in six months.
    assert stock_changes({"s": records()[:-1]}, A, B)["s"][2] == 3
    missing = [x for x in records() if not (x[0] == "c" and x[2] == 2027)]
    assert not stock_changes({"s": missing}, A, B)
    assert not stock_changes({"s": records()[:-1] + [("c", B, 2027, None)]}, A, B)


def test_composition_and_no_new_reports():
    names = {str(i) for i in range(12)}
    data = {s: (100, 110, 3, B, 3) for s in names}
    data["new"] = (1, 1000, 3, B, 3)
    data["exit"] = (1, 1, 3, B, 3)

    def total(changes):
        return aggregate(
            A,
            B,
            "index",
            "X",
            names | {"exit"},
            names | {"new"},
            changes,
            source_dates=(A, B),
        )

    r = total(data)
    assert r["revision_rate"] == pytest.approx(0.1) and r["revision_breadth"] == 1
    assert r["entries"] == r["exits"] == 1 and r["is_revision_eligible"]
    r = total({s: (100, 100, 3, A, 0) for s in names})
    assert r["revision_rate"] is None and "no_new_reports" in r["quality_reasons"]
    assert total({s: (100, 100, 3, B, 1) for s in names})["revision_rate"] == 0
    assert not total({})["is_revision_eligible"]


@pytest.mark.parametrize("calculator", [IndexFTTMCalculator, IndustryFTTMCalculator])
def test_v1_unobservable_year_roll_is_not_an_eligible_zero(calculator):
    frame = pd.DataFrame(
        [
            dict(
                obs_date=stamp,
                industry_level="L1",
                universe_type="index",
                revision_rate=0,
                revision_comparable_stock_count=100,
                revision_comparable_weight_rate=1,
                revision_comparable_org_count=20,
            )
            for stamp in (A, B)
        ]
    )
    result = calculator()._apply_revision_quality(frame)
    assert result.is_revision_eligible.tolist() == [True, False]
    assert result.revision_rate.tolist() == [0, 0]
    assert "year_roll_unobservable_v1" in result.revision_quality_reasons.iloc[1]
