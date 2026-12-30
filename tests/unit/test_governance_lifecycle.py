"""Real monitoring must fail closed; simulation cannot qualify as live evidence."""

from datetime import date
from alphahome.governance.lifecycle import policy, observation
from alphahome.governance.morning import LABELS
from alphahome.governance.local import save


def test_manual_and_archive():
    assert (
        policy("tinysoft_stock_minute", dict(cadence="manual_only"), "close")[0]
        == "manual_only"
    )
    assert policy("fred_macro_ted", dict(cadence="daily"), None)[0] == "history_review"
    assert (
        policy("wind_index_ftm_monthly", dict(cadence="daily"), None)[0]
        == "licensed_or_file"
    )


def test_rehearsal_not_real(tmp_path):
    day = date(2026, 12, 30)
    reports = {k: {"status": "published"} for k in LABELS}
    save(
        tmp_path / "history" / str(day) / "report.json",
        dict(
            run="x",
            origin="rehearsal",
            finished="2026-12-30 08:22:00+08:00",
            results=reports,
            status="passed",
            quality=dict(checks=47, hard_anomalies=0),
        ),
    )
    save(
        tmp_path / "attempts" / str(day) / "report_x" / "receipt.json",
        dict(action="report", run="x", state="passed"),
    )
    result = observation(tmp_path, [day], day)
    assert not result["morning_window_complete"]
    assert result["verified_streak"] == 0
    assert not result["sessions"][0]["qualifies"]


def test_continuous_window_required(tmp_path):
    result = observation(
        tmp_path,
        [date(2026, 12, d) for d in (21, 22, 23, 24, 25, 28)],
        date(2026, 12, 28),
    )
    assert len(result["sessions"]) == 6
    assert result["verified_streak"] == 0 and not result["weekends"]
