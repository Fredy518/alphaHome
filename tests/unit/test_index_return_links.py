from decimal import Decimal

import pytest

from scripts.maintenance.index_return_links import FIELDS, returns, reviewed_rows


def make_row(day, previous, reference, close):
    prices = [Decimal(reference), Decimal(close)]
    numbers = [*prices, Decimal("150"), *returns(*prices)]
    return dict(
        code="399002.SZ",
        day=day,
        prior=previous,
        ref_price=reference,
        close_price=close,
        before=numbers.copy(),
        after=numbers.copy(),
        write=False,
    )


def plan(*rows):
    return dict(codes=["399002.SZ"], names=FIELDS, rows=rows)


def test_decimal_percentage_and_negative_tie():
    assert returns(Decimal("100"), Decimal("101.25")) == (
        Decimal("1.25"),
        Decimal("1.25"),
    )
    assert returns(Decimal("200"), Decimal("199.999999")) == (
        Decimal("-0.000001"),
        Decimal("-0.000001"),
    )
    with pytest.raises(ValueError):
        returns(Decimal("0"), Decimal("12"))


def test_exact_link_with_previous_close_correction():
    first = make_row("1995-03-01", "1995-02-28", "100", "101")
    first["before"][1] = Decimal("100")
    first["write"] = True
    second = make_row("1995-03-02", "1995-03-01", "101", "103")
    assert len(reviewed_rows(plan(first, second))) == 2
    broken = make_row("1995-03-02", "1995-03-01", "102", "103")
    with pytest.raises(ValueError, match="linked close"):
        reviewed_rows(plan(first, broken))


def test_duplicate_evidence_and_off_reference_rejected():
    row = make_row("1995-03-01", "1995-02-28", "100", "101")
    with pytest.raises(ValueError, match="Duplicate"):
        reviewed_rows(plan(row, row))
    with pytest.raises(ValueError, match="approved reference"):
        reviewed_rows(plan(dict(row, close_price="101.006")))
    assert len(reviewed_rows(plan(dict(row, close_price="101.005")))) == 1


def test_no_unrelated_high_change_or_bad_pct():
    row = make_row("1995-03-01", "1995-02-28", "100", "101")
    row["write"] = True
    row["after"][2] = Decimal("151")
    with pytest.raises(ValueError, match="high"):
        reviewed_rows(plan(row))
    row["after"] = row["before"].copy()
    row["after"][4] = Decimal("0.01")
    with pytest.raises(ValueError, match="arithmetic"):
        reviewed_rows(plan(row))
