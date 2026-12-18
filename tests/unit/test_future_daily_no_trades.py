import pandas as pd

from alphahome.fetchers.tasks.future.tushare_future_daily import _valid_daily_range


def test_only_untraded_contracts_with_carried_close_can_omit_the_daily_range():
    flat = dict(volume=0, amount=0, open=None, high=None, low=None, close=110.515, pre_close=110.515)
    cases = [
        (flat, True),
        (dict(flat, volume=1), False),
        (dict(flat, amount=12), False),
        (dict(flat, high=111), False),
        (dict(flat, close=111), False),
        (dict(flat, open=110), False),
        (dict(flat, high=109, low=110), False),
        (dict(flat, high=111, low=110, volume=4), True),
    ]
    assert _valid_daily_range(pd.DataFrame([row for row, _ in cases])).tolist() == [
        expected for _, expected in cases
    ]
