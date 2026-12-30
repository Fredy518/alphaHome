from datetime import date
import pytest
from scripts.validation.governance_scorecard import (
    fraction,
    inspect_batch,
    on_day,
    score,
)
from alphahome.governance.local import save, fingerprint
from alphahome.governance.vault import publish, pack

DAY = date(2026, 1, 6)
CUTOFF = "2026-01-05"


def test_intake_mapping_does_not_activate_other_funds():
    from alphahome.governance.inventory import owners_by_schedule

    tasks = [
        dict(
            name=n,
            registered_windows_writers="",
            temporary="False",
            target=n,
            kind="fetch",
            gui="daily",
        )
        for n in ["tushare_fund_nav", "tushare_fund_basic"]
    ]
    active = [
        dict(
            task="AlphaHome-Governance-" + k,
            state=state,
            matched="True",
            action="launch.py",
        )
        for k, state in [
            ("early", "Ready"),
            ("repair", "Disabled"),
            ("settle", "Ready"),
        ]
    ]
    a, b = owners_by_schedule(tasks, active, {})
    assert a["writers"] == ["AlphaHome-Governance-early/insert_missing"]
    assert b["writers"] == [] and a["initial_map"] == "unmapped"


def test_no_divide_by_zero_or_bad_clock():
    assert fraction(0, 0)["rate"] is None
    with pytest.raises(ValueError):
        fraction(2, 1)
    with pytest.raises(ValueError):
        on_day("2026-01-06 08:01:00", DAY)
    with pytest.raises(ValueError):
        on_day("2026-01-06 20:01:00+00:00", DAY)


def test_first_linked_receipt_and_tampering(tmp_path):
    folder = tmp_path / "attempts" / str(DAY) / "report_x"
    run = "probe_" + "a" * 32
    rule = dict(plan="x", cutoff=CUTOFF, open=True)
    cohort = dict(
        groups=["equity", "nav"],
        definition="test",
        days={str(DAY): rule},
        binding=fingerprint({}),
    )
    p = pack(tmp_path / "vault", ["id", "row"], ["id"], [(1, 8)])
    item = publish(
        tmp_path / "vault",
        "equity",
        CUTOFF,
        {"eq": p},
        {"count": True},
        run_id=run,
        inputs={"eq": "fixture"},
        formula="projection-v1:test",
    )
    begin = "2026-01-06 08:15:00+08:00"
    end = "2026-01-06 08:19:00+08:00"
    report = dict(
        origin="report",
        run=run,
        status="partial",
        pool={},
        cutoff=CUTOFF,
        started=begin,
        finished=end,
        definition="test",
        quality=dict(hard_anomalies=0),
        results={"equity": item, "nav": dict(status="blocked", failed=["late"])},
    )
    save(tmp_path / "binding.json", {})
    save(tmp_path / "baseline.json", dict(hash=fingerprint(cohort), cohort=cohort))
    save(folder / "report.json", report)
    save(folder / "quality.json", dict(summary=report["quality"]))
    save(tmp_path / "history" / str(DAY) / "report.json", report)
    save(
        tmp_path / "runs" / run / "equity.json",
        dict(checks=dict(count=True), products={"eq": p}),
    )
    with pytest.raises(ValueError, match="missing_receipt"):
        inspect_batch(tmp_path, DAY, "report", rule, cohort)
    receipt = dict(
        run=run,
        started=begin,
        finished=end,
        attempt=folder.name,
        state="partial",
        action="report",
        plan_hash="x",
    )
    save(folder / "receipt.json", receipt)
    result = inspect_batch(tmp_path, DAY, "report", rule, cohort)
    assert (
        result["on_time"]
        and result["replayed"] == ["equity"]
        and result["blocked"] == {"nav": ["late"]}
    )
    from alphahome.governance.local import read

    tally = read(score(tmp_path, tmp_path / "baseline.json"))
    assert tally["on_time_groups"] == fraction(1, 2) and tally[
        "verified_releases"
    ] == fraction(1, 1)
    receipt["finished"] = "2026-01-06 08:30:01+08:00"
    save(folder / "receipt.json", receipt)
    assert not inspect_batch(tmp_path, DAY, "report", rule, cohort)["on_time"]
    save(
        tmp_path / "history" / str(DAY) / "report.json",
        dict(report, origin="unqualified"),
    )
    with pytest.raises(ValueError, match="report_mismatch"):
        inspect_batch(tmp_path, DAY, "report", rule, cohort)
