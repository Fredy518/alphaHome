from datetime import date, timedelta
from copy import deepcopy
from alphahome.governance.morning import LABELS
from scripts.validation.governance_window import summary, render


def test_window_requires_weekend_complete_restorations_and_pool():
    days = [str(date(2026, 12, 14) + timedelta(days=i)) for i in range(5)]
    cohort = dict(groups=list(LABELS), end="2026-12-20")
    record = dict(
        status="passed",
        on_time=True,
        quality=dict(checks=47, hard_anomalies=0),
        blocked={},
        replayed=list(LABELS),
        pool=dict(status="success"),
    )
    row = dict(
        expected="2026-12-11",
        report=record,
        settle=deepcopy(record),
        heartbeat=True,
        actions=dict(early=["completed"], repair=["completed"]),
        recovered_at_settle=[],
    )
    scores = dict(sessions={d: deepcopy(row) for d in days}, weekends=["2026-12-19"])
    macros = dict.fromkeys(days + ["2026-12-19"], True)
    assert summary(scores, cohort, macros)["window"] != "window_verified"
    macros["2026-12-20"] = True
    assert summary(scores, cohort, macros)["window"] == "window_verified"
    for problem in ("report", "settle", "late", "repair", "heartbeat", "pool"):
        amended = deepcopy(scores)
        item = amended["sessions"][days[-1]]
        if problem in ("report", "settle"):
            item[problem]["replayed"].pop()
        elif problem == "late":
            item["report"]["on_time"] = False
        elif problem == "repair":
            item["actions"]["repair"] = ["partial"]
        elif problem == "heartbeat":
            item["heartbeat"] = False
        elif problem == "pool":
            item["settle"]["pool"]["status"] = "failed"
        assert summary(amended, cohort, macros)["streak"] == 0


def test_report_no_fake_denominators():
    no_data = {"n": 0, "total": 0}
    page = render(
        dict(
            at="2026-12-30",
            start="2026-12-31",
            end="2027-01-10",
            macro_status="pending",
            tinysoft="<in progress>",
            morning_reports=no_data,
            on_time_groups=no_data,
            verified_releases=no_data,
            totals=dict(streak=0, weekends=[], window="observing", rows=[]),
        )
    )
    assert "尚未到期" in page and "&lt;in progress&gt;" in page and "0 / 0" not in page
