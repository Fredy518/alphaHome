from datetime import date
from unittest.mock import AsyncMock, Mock

import pytest

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.base.fetcher_task import FetcherTask
from alphahome.governance import handover as h, intake
from alphahome.governance.local import read, fingerprint
from alphahome.governance.planning import configuration
from alphahome.overseas.registry import CADENCE, GROUPS
from scripts.validation.operating_inventory import JOBS, write


def test_etf_bridge_is_a_subset_of_one_handover(manifest):
    from alphahome.fetchers.tasks.macro.allocation_markets import ETF_SYMBOLS

    jobs = [o for o in manifest["obligations"] if o["task"] == "yahoo_global_etf_returns"]
    assert len(jobs) == 1
    job = jobs[0]
    assert job["origin"] == "AlphaHome-ETF-Close-Laptop" and job["source_enabled"]
    assert job["origin_series"] == ["IDEV", "PBUS", "URTH"]
    assert set(job["series"]) == set(ETF_SYMBOLS)
    assert job["phase"] == "world_close"


@pytest.fixture
def manifest(tmp_path):
    folder = tmp_path / "inventory"
    folder.mkdir()
    nodes, registry = configuration()
    tasks = [
        dict(
            name=k,
            kind=v["kind"],
            target=v["target"],
            source_module="alphahome.fetchers.tasks.stock.test",
            review="",
        )
        for k, v in registry.items()
    ]
    write(folder / "tasks.csv", tasks)
    write(
        folder / "schedule.csv",
        [
            dict(
                task=k.replace("*", "20261230"),
                action=v[0],
                state="Disabled"
                if k
                in ("AlphaHome-ETF-Candidate-AI-Monthly", "AlphaHome-Fundpos-Shadow")
                else "Ready",
                trigger="daily",
                mode="Interactive",
            )
            for k, v in JOBS.items()
        ],
    )
    files = []
    for group, n in GROUPS.items():
        names = sorted(intake.MACRO_SOURCE) if group == "macro" else map(str, range(n))
        files.extend(
            dict(group=group, product=name, section="panel", measure="returns")
            for name in names
        )
    write(folder / "extensions.csv", files)
    groups = nodes["nodes"]
    watched = {
        "CLOSE_MARKETS": groups["close"]["tasks"][:-3],
        "SETTLE": groups["close"]["tasks"][-3:] + groups["options"]["tasks"][:3],
        "FINANCIAL": groups["financial"]["tasks"],
        "PG": groups["weekly"]["tasks"],
        "PIT": groups["finance_pit"]["tasks"],
        "VIEWS": groups["financial_views"]["tasks"],
    }
    script = tmp_path / "control.py"
    script.write_text(
        "raise AssertionError('must not execute')\n"
        + "\n".join(f"{k}={v!r}" for k, v in watched.items()),
        encoding="utf8",
    )
    return intake.catalog(tmp_path, script)


def test_catalog_handles_phases_without_duplicate_rf_or_static_sample(
    manifest, tmp_path
):
    assert not manifest["gaps"]
    assert manifest["summary"]["downstream"] == 10
    assert len(manifest["us_bundle"]) == 14
    rows = {r["id"]: r for r in manifest["datasets"]}
    assert rows[intake.RF_TASK]["obligations"] == ["us/" + intake.RF_TASK]
    assert rows["edition.teaching.0"]["obligations"] == []
    assert rows["edition.jkp.0"]["policy"] == "personal_noncommercial"
    assert rows["edition.jst.0"]["policy"] == "personal_noncommercial"
    assert rows["edition.jst.0"]["cadence_days"] == 30
    assert rows["edition.jst.0"]["adapter"] == "native"
    assert rows["edition.fred.0"]["target"] != rows["edition.jkp.0"]["target"]
    assert rows["edition.macro.liquidity"]["provider"] == "Pastor-Stambaugh"
    assert len(rows["tushare_fund_share"]["obligations"]) == 3
    assert len(h.preview(manifest, "fund", date(2026, 12, 31))["obligations"]) == 7
    assert not h.preview(manifest, "weekend", date(2026, 12, 31))["obligations"]
    assert len(h.preview(manifest, "weekend", date(2027, 1, 2))["obligations"]) == 6
    manifest["obligations"][0]["target"] = "wrong"
    with pytest.raises(ValueError, match="inventory_drift"):
        h.index(manifest)


def test_fails_closed_on_ambiguous_or_missing_source(manifest, tmp_path):
    script = tmp_path / "control.py"
    with script.open("a", encoding="utf8") as f:
        f.write("\nPG=['other']")
    with pytest.raises(ValueError, match="invalid observed"):
        intake.observed_groups(script)
    with pytest.raises(ValueError, match="unknown_phase"):
        h.preview(manifest, "*", date.today())


def test_group_due_uses_certification_date_and_no_force(manifest):
    ledger = {g: dict(date="2026-12-30", run="obs", sha="ready") for g in CADENCE}
    assert not h.preview(manifest, "overseas", date(2026, 12, 31), ledger=ledger)[
        "obligations"
    ]
    plan = h.preview(manifest, "overseas", date(2027, 1, 6), ledger=ledger)
    assert {o["task"] for o in plan["obligations"]} == {
        "edition." + g for g, n in CADENCE.items() if n == 7
    }
    assert (
        len(
            h.preview(manifest, "overseas", date(2027, 1, 29), ledger=ledger)[
                "obligations"
            ]
        )
        == 9
    )
    with pytest.raises(ValueError, match="future_ledger"):
        h.due_groups(ledger, date(2026, 12, 29))
    ledger["q5"].pop("sha")
    with pytest.raises(ValueError, match="unverified_ledger"):
        h.due_groups(ledger, date(2027, 1, 29))


@pytest.fixture
def pair():
    jobs = [dict(id="daily", role="fetch"), dict(id="low", role="edition")]
    plan = dict(
        obligations=jobs, config_hash=fingerprint(list(configuration())), gaps=[]
    )
    plan["baseline"] = fingerprint(plan)
    proof = dict(evidence="ref", deployment="desk", **{k: True for k in h.HANDOFF})
    scheduled = dict(
        id="daily",
        business_date="2026-12-30",
        due_at="2026-12-31T06:15:00+08:00",
        deadline="2026-12-31T08:30:00+08:00",
    )
    event = dict(
        deployment="desk",
        evidence="receipt",
        status="verified",
        finished_at="2026-12-31T08:15:00+08:00",
    )
    records = dict(
        baseline=plan["baseline"],
        deployment="desk",
        release_day="2026-12-31",
        bindings={k: dict(proof) for k in ("daily", "low")},
        calendar=[scheduled],
        not_due={
            "low": dict(reason="not_due", next_check="2027-01-29", evidence="ledger")
        },
        runs=[
            dict(event, **scheduled, mode="production"),
            dict(event, id="low", mode="replay"),
        ],
    )
    return plan, records


def test_replay_never_counts_as_production(pair):
    plan, rec = pair
    day = date(2026, 12, 31)
    ok = h.assess(plan, rec, day)
    assert ok["evidence_complete"] and ok["pending_natural_run"] == ["low"]
    rec["runs"][0]["mode"] = "replay"
    no = h.assess(plan, rec, day)
    assert no["passed"] == 0 and no["issues"][0]["status"] == "missing"
    rec["calendar"] = []
    none = h.assess(plan, rec, day)
    assert none["due_rate"] is None and not none["evidence_complete"]


@pytest.mark.parametrize(
    "what", ["binding", "affected", "late", "unconfirmed", "pending_review"]
)
def test_blocking_paths(pair, what):
    plan, rec = pair
    if what == "binding":
        rec["bindings"]["daily"]["legacy_guard"] = False
    if what == "affected":
        rec["runs"][0]["status"] = "committed_pending"
    if what == "late":
        rec["not_due"]["low"]["next_check"] = "2026-12-30"
    if what == "unconfirmed":
        rec["runs"].pop()
    if what == "pending_review":
        rec["not_due"].clear()
    assert not h.assess(plan, rec, date(2026, 12, 31))["evidence_complete"]


def test_deduplication_retains_first_late_attempt(pair):
    plan, rec = pair
    first = rec["runs"][0]
    first["status"] = "failed"
    second = dict(first, status="unchanged", finished_at="2026-12-31T09:15:00+08:00")
    rec["runs"] += [second, second]
    res = h.assess(plan, rec, date(2026, 12, 31))
    assert (res["passed"], res["due"], res["first_on_time"]) == (1, 1, 0)
    assert res["evidence_complete"]
    rec["runs"].append(dict(second, status="failed"))
    with pytest.raises(ValueError, match="conflicting_attempt"):
        h.assess(plan, rec, date(2026, 12, 31))


def test_unbound_deployment_rejected(pair):
    plan, rec = pair
    rec["runs"][0]["deployment"] = "old"
    with pytest.raises(ValueError, match="unbound_receipt"):
        h.assess(plan, rec, date(2026, 12, 31))


def test_immutable_d35_and_late_followup(tmp_path, pair):
    plan, rec = pair
    assert not h.report(plan, rec, date(2027, 2, 3), tmp_path)["report_due"]
    assert not list(tmp_path.glob("*/day35.json"))
    result = h.report(plan, rec, date(2027, 2, 4), tmp_path)
    assert result["report_due"] and not result["evidence_complete"]
    (path,) = tmp_path.glob("*/day35.json")
    assert read(path) == result
    later = h.report(plan, rec, date(2027, 2, 5), tmp_path)
    assert read(path) == result and read(path.with_name("latest.json")) == later


async def test_smart_cutoff_applies_to_both_end_and_anchor():
    task = Mock(name="cutoff")
    task.update_type = UpdateTypes.SMART
    task._should_skip_smart_by_recent_update_time = AsyncMock(return_value=False)
    task.get_latest_date_for_task = AsyncMock(return_value=date(2024, 1, 3))
    task.default_start_date = "20000101"
    task.smart_cutoff = date(2023, 12, 29)
    task.smart_lookback_days = 3
    assert await FetcherTask._determine_date_range(task) == {
        "start_date": "20231227",
        "end_date": "20231229",
    }


def test_approved_scope_order_survives_unordered_controller(manifest, tmp_path):
    path = tmp_path / "control.py"
    s = path.read_text(encoding="utf8")
    import ast

    group = intake.observed_groups(path)["PIT"]
    path.write_text(s.replace(repr(group), repr(group[::-1])), encoding="utf8")
    assert ast.parse(path.read_text("utf8"))
    plan = intake.catalog(tmp_path, path)
    selected = h.preview(plan, "pit", date(2026, 12, 31))["obligations"]
    assert selected[-1]["task"] == "pit_financial_indicators"
    assert all(o["upstream_phases"] == ["financial"] for o in selected)
    assert plan["baseline"] == manifest["baseline"]


def test_unknown_windows_action_cannot_be_counted(manifest, tmp_path):
    from alphahome.governance.local import records

    f = tmp_path / "inventory/schedule.csv"
    entries = records(f)
    for job in entries:
        if job["task"] == "AlphaHome-Overseas-Laptop":
            job["action"] = "other.py"
    write(f, entries)
    broken = intake.catalog(tmp_path, tmp_path / "control.py")
    assert broken["gaps"] == ["action:AlphaHome-Overseas-Laptop"]


def test_late_d35_report_and_first_attempt(pair, tmp_path):
    data, records = pair
    r = h.report(data, records, date(2027, 2, 8), tmp_path)
    assert r["days_after_deadline"] == 4 and r["report_due"]
    assert r["outcomes"][0]["receipts"] == ["receipt"]
    assert r["outcomes"][0]["attempts"] == 1


def test_precision_does_not_mask_nan_among_finite_values(monkeypatch, tmp_path):
    from contextlib import contextmanager
    from decimal import Decimal
    from alphahome.governance import precision

    @contextmanager
    def snapshot(timeout):
        q = Mock()
        q.fetchone.return_value = (3, Decimal("1.0"), Decimal("4.0"), 3, 1)
        yield q

    monkeypatch.setattr(precision, "snapshot", snapshot)
    result = precision.audit(
        [
            dict(
                target="s.t",
                column="v",
                type_status="smaller_scale",
                actual_type="numeric(16,4)",
                declared_type="numeric(16,6)",
            )
        ],
        tmp_path / "check.json",
    )
    assert result[0]["stored_review"] == "review" and result[0]["nonfinite"] == 1


def test_rehearsal_refuses_wrong_cluster_and_autocommit():
    from scripts.validation.intake_rehearsal import _target

    db = Mock(autocommit=True)
    with pytest.raises(ValueError, match="implicit_commit"):
        _target(db)
    from unittest.mock import MagicMock

    db = MagicMock(autocommit=False)
    db.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        "alphadb",
        "prod",
        True,
        5432,
        False,
    )
    with pytest.raises(ValueError, match="wrong_sandbox"):
        _target(db)


async def test_pool_collection_passes_prior_session_to_smart(monkeypatch, tmp_path):
    from alphahome.curation import fund_pools as fp

    captured = []

    async def task(name, **options):
        captured.append((name, options["smart_cutoff"]))
        return Mock(execute=AsyncMock(return_value={"status": "success"}))

    monkeypatch.setattr(fp, "discover_tasks", lambda: None)
    monkeypatch.setattr(
        fp,
        "UnifiedTaskFactory",
        Mock(initialize=AsyncMock(), shutdown=AsyncMock(), create_task_instance=task),
    )
    await fp.collect("fixture", "2026-12-30", tmp_path, periodic=True)
    assert len(captured) == 13
    assert {s for _, s in captured} == {date(2026, 12, 30)}


def close_events(manifest, pair):
    _, template = pair
    jobs = [
        r
        for r in manifest["obligations"]
        if r["phase"] in {"financial", "pit", "weekly", "views"}
    ]
    ev = template["runs"][0]
    schedule, events = [], []
    for pos, row in enumerate(jobs):
        schedule.append(dict(template["calendar"][0], id=row["id"]))
        events.append(
            dict(ev, id=row["id"], finished_at=f"2026-12-31T07:{pos:02}:00+08:00")
        )
    return dict(
        template,
        baseline=manifest["baseline"],
        runs=events,
        calendar=schedule,
        not_due={},
        bindings={},
    )


def test_extension_cannot_veto_healthy_close_or_turn_green(manifest, pair):
    records = close_events(manifest, pair)
    next(
        r for r in records["runs"] if r["id"].endswith("/tinysoft_stock_fina_pit_ext")
    )["status"] = "failed"
    result = h.assess(manifest, records, date(2026, 12, 31))
    assert (
        result["passed"] == 18
        and result["due"] == 19
        and not result["evidence_complete"]
    )
    assert all(
        r["status"] == "verified"
        for r in result["outcomes"]
        if not r["id"].startswith("financial/")
    )


@pytest.mark.parametrize(
    "issue", ["failed", "missing", "committed_pending", "late_parent", "replay"]
)
def test_cannot_claim_success_on_bad_or_superseded_parent(manifest, pair, issue):
    records = close_events(manifest, pair)
    src = next(r for r in records["runs"] if r["id"] == "financial/tushare_fina_income")
    if issue == "missing":
        records["runs"].remove(src)
    elif issue == "late_parent":
        records["runs"].append(dict(src, finished_at="2026-12-31T08:00:00+08:00"))
    elif issue == "replay":
        src["mode"] = "replay"
    else:
        src["status"] = issue
    result = h.assess(manifest, records, date(2026, 12, 31))
    denied = {r["id"] for r in result["outcomes"] if r["status"] == "blocked"}
    assert denied == {
        "pit/pit_income_quarterly",
        "pit/pit_financial_indicators",
        "weekly/factor_p",
        "weekly/factor_g",
        "views/stock_income_quarterly",
    }
    if issue == "late_parent":
        for pos, row in enumerate(records["runs"][:19]):
            if row["id"] in denied:
                records["runs"].append(
                    dict(row, finished_at=f"2026-12-31T08:{pos + 5:02}:00+08:00")
                )
        recovered = h.assess(manifest, records, date(2026, 12, 31))
        assert recovered["passed"] == 19 and recovered["first_on_time"] == 14


def test_change_to_dependencies_requires_refreeze(manifest):
    manifest["dependency_hash"] = "changed"
    manifest["baseline"] = fingerprint(
        {k: v for k, v in manifest.items() if k not in {"summary", "baseline"}}
    )
    with pytest.raises(ValueError, match="dependency_inventory_drift"):
        h.index(manifest)


def test_tinysoft_financial_has_its_own_next_morning_delivery(manifest):
    day = date(2026, 12, 31)
    close = h.preview(manifest, "financial", day)
    later = h.preview(manifest, "financial_extension", day)
    assert len(close["obligations"]) == 8
    assert all(not x["task"].startswith("tinysoft_") for x in close["obligations"])
    assert [x["task"] for x in later["obligations"]] == ["tinysoft_stock_fina_pit_ext"]
    assert later["run_date"] == "2027-01-01"
    assert later["smart_cutoff"] == "2026-12-31"
    assert all(x["source_window"] == "shanghai_morning" for x in manifest["obligations"]
               if x["task"].startswith("tinysoft_") or x["task"] == "halt_check")
