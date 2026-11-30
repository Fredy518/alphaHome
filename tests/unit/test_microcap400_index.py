from datetime import date

import numpy as np
import pytest

from alphahome.features.recipes.python.index.microcap400_daily_ew import (
    SERIES as DAILY_EW_SERIES, Microcap400DailyEWFeature, daily_index_frame, daily_schedule,
)
from alphahome.features.recipes.python.index.microcap400_index_daily import (
    BASE_DATE, Microcap400IndexDailyFeature, price_basket, rebalance_schedule,
)
from alphahome.gui.services.daily_update_service import _feature_cadences


def test_rebalance_uses_last_open_close_even_when_friday_is_a_holiday():
    thu, mon, fri, next_mon = map(date.fromisoformat, [
        "2024-05-09", "2024-05-13", "2024-06-14", "2024-06-17",
    ])
    assert rebalance_schedule([BASE_DATE, thu, mon, fri, next_mon]) == {
        BASE_DATE: BASE_DATE, mon: thu, next_mon: fri,
    }
    assert rebalance_schedule([BASE_DATE, thu, mon, fri]) == {BASE_DATE: BASE_DATE, mon: thu}


def test_only_rebalance_resets_weights_and_unquoted_member_keeps_its_value():
    relatives = np.array([[2.0, 1.0], [1.0, 2.0]])
    quoted = np.array([[True, False], [False, True]])
    close, returns, missing = price_basket(relatives, quoted, 1000.0)
    np.testing.assert_allclose(close, [1500, 2000])
    np.testing.assert_allclose(returns, [0.5, 1 / 3])
    np.testing.assert_allclose(missing, [0.5, 2 / 3])
    next_close, _, _ = price_basket(relatives[:1], quoted[:1], close[-1])
    assert next_close[0] == 3000


def test_missing_full_session_or_invalid_price_cannot_be_published():
    with pytest.raises(ValueError):
        price_basket(np.ones((1, 2)), np.array([[False, False]]), 1000)
    with pytest.raises(ValueError):
        price_basket(np.array([[np.nan, 1.0]]), np.array([[True, True]]), 1000)


def test_daily_update_selects_registered_series():
    recipe = Microcap400IndexDailyFeature
    assert _feature_cadences([recipe])[recipe.name] == "daily"
    assert recipe().full_name == "features.microcap400_index_daily"


def test_daily_rebalance_uses_previous_open_session_and_resets_weights_each_day():
    friday, monday = date(1999, 12, 31), date(2000, 1, 3)
    sessions = daily_schedule([BASE_DATE, friday, monday])
    assert sessions == [(BASE_DATE, BASE_DATE), (friday, BASE_DATE), (monday, friday)]
    # A two-stock example has the same equal-weight gain on both trading days,
    # although the stock that doubles changes. The other 398 are flat.
    # One of the flat names is unquoted on the last day and retains its weight.
    basket = np.ones((3, 400))
    basket[1, 0] = 2
    basket[2, 1] = 2
    frame = daily_index_frame([
        dict(effective_date=effective, formation_date=formation, gross=gross,
             risk_source="name_history_proxy", eligible_count=401, quoted_count=quoted, members="[]")
        for (effective, formation), gross, quoted in zip(sessions, basket.mean(axis=1), (400, 400, 399))
    ])
    assert frame["series_id"].unique().tolist() == [DAILY_EW_SERIES]
    np.testing.assert_allclose(frame["close"], [1000, 1002.5, 1005.00625])
    np.testing.assert_allclose(frame["daily_return"], [0, .0025, .0025])
    np.testing.assert_allclose(frame["unquoted_weight"], [0, 0, .0025])


def test_daily_rebalanced_series_has_its_own_table_and_members_view():
    recipes = [Microcap400IndexDailyFeature, Microcap400DailyEWFeature]
    assert set(_feature_cadences(recipes).values()) == {"daily"}
    daily = Microcap400DailyEWFeature()
    assert daily.full_name == "features.microcap400_daily_ew"
    assert "features.microcap400_daily_ew_members" in daily.get_post_create_sqls()[0]
    assert "FROM features.microcap400_daily_ew d" in daily.get_post_create_sqls()[0]
