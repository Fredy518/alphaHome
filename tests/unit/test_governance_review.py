import pytest
from scripts.validation.governance_review import classify, target_state


@pytest.mark.parametrize(
    "name,kind,gui,temporary,expected",
    [
        ("tinysoft_stock_minute", "fetch", "manual_only", False, "按需"),
        ("wind_new", "fetch", "daily", False, "受限待核"),
        ("tushare_stock_daily", "fetch", "daily", True, "保留观察任务"),
        ("fred_macro_ted", "fetch", "daily", False, "冻结待核"),
        ("mv_test", "feature", "daily", False, "重算条件待核"),
        ("tushare_test", "fetch", "daily", False, "缺少终态证据"),
    ],
)
def test_monthly_scope(name, kind, gui, temporary, expected):
    task = dict(name=name, kind=kind, gui=gui, writers=[], temporary=temporary)
    assert classify(task, None, True, False, 0)[2] == expected
    assert classify(task, None, False, False, 0)[2] == "缺少目标"


def test_running_is_not_a_definition_change():
    a = dict(action="test", trigger="daily", mode="interactive", state="Running")
    assert target_state(a) == target_state(dict(a, state="Ready"))
    assert target_state(a) != target_state(dict(a, state="Disabled"))
