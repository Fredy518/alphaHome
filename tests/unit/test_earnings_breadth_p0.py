"""Offline tests of the P0 SW L1 study. No provider calls or database access."""

from datetime import date

import numpy as np
import pytest

from scripts.validation import earnings_breadth_inputs as inputs
from scripts.validation import earnings_breadth_p0 as model


def test_activity_counts_once_per_day_not_per_forecast_leg():
    dec = date(2025, 12, 31)
    jan = date(2026, 1, 31)
    base = [(org, dec, y, 10) for org in "ABC" for y in (2026, 2027)]
    records = base + [
        ("A", date(2026, 1, 10), 2026, 12),
        ("A", jan, 2026, 11),
        ("A", jan, 2027, 13),
        ("B", date(2026, 2, 1), 2026, 9),
    ]
    assert inputs.stock_activity(records, dec, jan) == (3, 1, 2, 1)
    assert inputs.stock_activity(base, dec, jan) == (3, 0, 0, 0)
    assert inputs.stock_activity(base[:-1], dec, jan) is None


def test_extreme_group_ties_and_size():
    x = np.array([1, 1, 1, 2, 3, 4, 5, 6, 6, 7])
    y = np.arange(10)
    high, low = model.tail_weights(x)
    np.testing.assert_allclose(high, [0] * 7 + [0.25, 0.25, 0.5])
    np.testing.assert_allclose(low, [1 / 3] * 3 + [0] * 7)
    assert model.quintile_gap(x, y) == pytest.approx((high - low) @ y)


def test_residuals_agree_with_joint_regression_and_fixed_baskets_add_up():
    rng = np.random.default_rng(124)
    mat = {k: model.zr(rng.normal(size=28)) for k in (*model.BASIC, "breadth")}
    mat["returns"] = (
        0.05 * mat["m1"] + 0.015 * mat["breadth"] + rng.normal(size=28) * 0.02
    )
    mat["ret"] = model.zr(mat["returns"])
    for k in set(sum(model.SPECS.values(), ())) - set(mat):
        mat[k] = model.zr(rng.normal(size=28))
    fit, score = model.fit_month(mat, model.BASIC)
    base = model.controls(mat, model.BASIC)
    np.testing.assert_allclose(base.T @ score, 0, atol=1e-12)
    b = np.linalg.lstsq(
        np.column_stack([base, mat["breadth"]]), mat["ret"], rcond=None
    )[0]
    assert fit["rank_coef"] == pytest.approx(b[-1])
    fixed = model.fixed_baskets(mat)
    assert fixed["residual"] == pytest.approx(fixed["high"] - fixed["low"])
    assert fixed["residual"] + fixed["momentum"] + fixed["attention"] == pytest.approx(
        model.quintile_gap(mat["breadth"], mat["returns"])
    )


def test_hac_preserves_gap_and_intercept():
    dates = ["2020-01-31", "2020-03-31", "2020-05-31"]
    stat = model.nw([1.0, -2.0, 1.0], dates, 1)
    assert stat["mean"] == 0
    assert stat["se"] == pytest.approx(1.0)
    assert model.nw([2, 2, 2], dates)["t"] is None


def test_walk_forward_cannot_learn_from_unfinished_previous_month():
    rng = np.random.default_rng(42)
    groups = {}
    start = date(2018, 1, 31)
    for i in range(51):
        obs = model.shift(start, i)
        groups[obs.isoformat()] = [
            {
                **{
                    k: rng.normal()
                    for k in set(sum(model.SPECS.values(), ())) | {"breadth", "ret"}
                },
                "entry": model.shift(obs, 1).isoformat(),
                "exit": model.shift(obs, 2).isoformat(),
            }
            for _ in range(25)
        ]
    a = model.rolling(groups)["months"]
    assert a[0]["train"] == 47 and a[0]["last_exit"] == a[0]["obs"]
    for t in groups["2021-12-31"]:
        t["ret"] *= -1
    b = model.rolling(groups)["months"]
    assert a[0] == b[0]
    assert a[1]["beta"] != b[1]["beta"]
