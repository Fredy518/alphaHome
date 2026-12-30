from datetime import date, datetime, timedelta
from decimal import Decimal
import pandas as pd
import pytest
from alphahome.governance import fund_intake, nav
from alphahome.governance.acceptance import quality_dependencies
from alphahome.governance.vault import (
    load_release,
    pack,
    publish,
    unpack,
    restore_pointer,
)
from alphahome.governance.planning import previous_session
from alphahome.governance.morning import runtime_guard, monitor, receipt_status, LABELS
from alphahome.governance.local import TZ, save, local_target

DAY = date(2026, 1, 5)
STAMP = datetime(2026, 1, 6, 8, 15, tzinfo=TZ)


def release(tmp_path, n, check=True, day=DAY, stamp=STAMP):
    c = pack(tmp_path, ["id", "value"], ["id"], [("a", n), ("b", 3)])
    return publish(
        tmp_path,
        "p",
        day,
        {"panel": c},
        {"pairing": check},
        run_id="test",
        inputs={"n": n},
        formula="v1",
        asof=stamp,
    )


def test_immutable_revisions_and_no_implicit_fallback(tmp_path):
    first = release(tmp_path, 5)
    assert release(tmp_path, 5)["status"] == "unchanged"
    assert release(tmp_path, 6, False)["status"] == "blocked"
    assert load_release(tmp_path, "p")["version"] == first["version"]
    second = release(tmp_path, 6, stamp=STAMP + timedelta(hours=1))
    assert second["version"] != first["version"]
    assert sorted(
        unpack(
            tmp_path,
            load_release(tmp_path, "p", release=first["release"])["products"]["panel"],
        )
    ) == [["a", 5], ["b", 3]]
    with pytest.raises(LookupError):
        load_release(tmp_path, "p", business_date=DAY + timedelta(days=1))
    with pytest.raises(ValueError, match="order"):
        release(tmp_path, 9)
    earlier = release(tmp_path, 9, day=DAY - timedelta(days=2))
    assert load_release(tmp_path, "p")["version"] == second["version"]
    with pytest.raises(ValueError):
        restore_pointer(
            tmp_path, "p", expected=second["release"], previous=earlier["release"]
        )
    restore_pointer(
        tmp_path, "p", expected=second["release"], previous=first["release"]
    )
    assert load_release(tmp_path, "p")["version"] == first["version"]


def test_missing_editions_before_first_observation_are_blocked(tmp_path):
    result = publish(
        tmp_path,
        "french",
        DAY,
        {},
        {"available": False},
        run_id="test",
        inputs={},
        formula="v1",
        asof=STAMP,
    )
    assert result["status"] == "blocked" and result["failed"] == ["available"]
    assert not (tmp_path / "released" / "french" / "history.json").exists()


def test_damaged_archive_no_reuse(tmp_path):
    release(tmp_path, 1)
    p = load_release(tmp_path, "p")["products"]["panel"]
    key = next(iter(p["blocks"].values()))
    (tmp_path / "chunks" / key[:2] / (key + ".gz")).write_bytes(b"broken")
    with pytest.raises((ValueError, OSError)):
        load_release(tmp_path, "p")


@pytest.mark.parametrize("rows", [[(None, 1)], [(1, 1), (1, 2)], [(1, 1, 3)]])
def test_identity(rows, tmp_path):
    with pytest.raises(ValueError):
        pack(tmp_path, ["id", "x"], ["id"], rows)


def test_automatic_friday_includes_market_holidays():
    from alphahome.governance.acceptance import factor_cutoff

    last_trade = date(2026, 12, 31)
    assert factor_cutoff(last_trade) == date(2026, 12, 25)
    assert factor_cutoff(last_trade, date(2027, 1, 4)) == date(2027, 1, 1)
    assert factor_cutoff(last_trade, date(2027, 1, 1)) == date(2026, 12, 25)


def test_early_schedule_guard():
    runtime_guard(STAMP.replace(hour=5), "early")
    for h in [0, 3, 6, 8, 9, 13, 23]:
        with pytest.raises(ValueError):
            runtime_guard(STAMP.replace(hour=h), "early")
    with pytest.raises(ValueError):
        runtime_guard(STAMP, "all")


def test_scope_isolation():
    b = quality_dependencies(
        dict(hard_check_ids=["scope.unobserved", "nan.pit.pit_income_quarterly"])
    )
    assert set(b) == {"financial", "pg", "crosscheck"}
    assert quality_dependencies(dict(hard_check_ids=["unexpected"])) == {
        "*": ["unexpected"]
    }
    assert (
        receipt_status({"results": {k: {"status": "published"} for k in LABELS}})
        == "passed"
    )
    assert receipt_status({"results": {}}) == "error"


def test_reconcile_never_overwrites():
    a = {"x": 1, "y": 2, "z": 3, "a": 10}
    b = {"x": 1, "y": 2, "z": 4}
    new, issues = nav.delta({"x": 55}, a, b)
    assert new == [2] and issues == dict(
        unstable=2, stored_not_seen=0, existing_different=1
    )


@pytest.mark.parametrize("bad", ["NaN", "Infinity", None, "-1", "0"])
def test_invalid_nav_not_saved(bad):
    row = ("000001.OF", "20260105", "20260105", bad, None, None, None, None, None)
    with pytest.raises(ValueError):
        nav.normalized([row], DAY, DAY)


def test_announcement_date_guard():
    row = ("000001.OF", "20260106", "20260105", "1.3", None, None, None, None, None)
    with pytest.raises(ValueError):
        nav.normalized([row], DAY, DAY)
    with pytest.raises(ValueError):
        nav.normalized([row, row], DAY, STAMP.date())


def test_real_legacy_copy_rounding_and_bad_date():
    cols = fund_intake.COLUMNS["fund_daily"]
    data = pd.DataFrame(
        [["162415.SZ", DAY, 2, 4, 1, 3, 2, 1, 50, 1000, 2089.4365]], columns=cols
    )
    values = fund_intake.normalize(data, "fund_daily", DAY, dict.fromkeys(cols, 3))
    assert values["162415.SZ"][-1] == Decimal("2089.436")
    with pytest.raises(ValueError):
        fund_intake.normalize(data, "fund_daily", STAMP.date(), dict.fromkeys(cols, 3))


def test_calendar_no_yesterday_guess():
    class Fake:
        def __init__(self, rows):
            self.rows = rows

        def __iter__(self):
            return iter(self.rows)

        def execute(self, *a):
            pass

    days = [(DAY - timedelta(days=n), flag) for n, flag in enumerate([1, 0, 0, 0, 1])]
    assert previous_session(Fake(days), DAY) == (date(2026, 1, 1), True)
    with pytest.raises(ValueError):
        previous_session(Fake(days[:1] + days[2:]), DAY)


def test_report_outage_and_recovery(tmp_path):
    path = tmp_path / "history" / str(STAMP.date()) / "report.json"
    assert monitor(tmp_path, STAMP.date())["health"] == "missing"
    for h, expected in [(8, "on_time"), (9, "late")]:
        save(path, dict(finished=STAMP.replace(hour=h), status="partial", run="r"))
        assert monitor(tmp_path, STAMP.date())["health"] == expected


def test_remote_environment_refused(monkeypatch):
    from alphahome.common import config_manager

    monkeypatch.setattr(
        config_manager,
        "get_database_url",
        lambda: "postgresql://localhost:5432/alphadb",
    )
    monkeypatch.setenv("PGHOSTADDR", "192.0.2.1")
    with pytest.raises(RuntimeError, match="target_mismatch"):
        local_target()
