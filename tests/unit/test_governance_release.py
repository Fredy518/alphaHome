"""Release gates for example SQL, state isolation and late fund changes."""

from datetime import date, timedelta

import pytest

from alphahome.governance import acceptance, morning, vault
from alphahome.governance.local import now, save, records
from alphahome.governance.planning import configuration, selection, resolve
from alphahome.governance.__main__ import main
from scripts.validation.operating_inventory import write

DAY = date(2025, 6, 30)


def test_parent_directory_named_build_does_not_mask_changed_code(tmp_path):
    from alphahome.governance.operation import source_id

    project = tmp_path / "build" / "example"
    for file in (
        "pyproject.toml",
        "uv.lock",
        "scripts/analysis/tinysoft_cashflow48_probe.py",
        "alphahome/dependency.py",
    ):
        f = project / file
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("first", encoding="utf8")
    first = source_id(project)
    (project / "alphahome/dependency.py").write_text("second", encoding="utf8")
    assert first != source_id(project)


@pytest.mark.parametrize("product", ["income", "balance", "cash"])
def test_disclosure_clock(product):
    expression, qualifier = selection(configuration()[0]["products"][product])
    assert expression == 'greatest("ann_date","f_ann_date")'
    assert qualifier == ' AND "report_type" = 1'


@pytest.mark.parametrize("product,scope", [("calendar", "SSE"), ("usbill", "RF_1M")])
def test_last_available_period_matches_projection(
    monkeypatch, tmp_path, product, scope
):
    def one(q, stmt, params):
        assert scope in stmt and params == (DAY,)
        return None

    monkeypatch.setattr(acceptance.v, "single", one)
    assert acceptance.summary_task(None, tmp_path, DAY, product)[1] == {"seen": False}


def test_inventory_empty_export_clears_old_windows_metadata(tmp_path):
    f = tmp_path / "schedule.csv"
    write(f, [dict(job="retired")])
    write(f, [])
    assert records(f) == []


@pytest.mark.parametrize("command", ["audit", "inventory"])
def test_never_rehearse_in_production(tmp_path, command):
    save(tmp_path / "binding.json", {})
    args = [command, "--out", str(tmp_path)]
    if command == "audit":
        args += ["--cutoff", str(DAY)]
    with pytest.raises(SystemExit) as exc:
        main(args)
    assert exc.value.code == 2
    assert list(tmp_path.iterdir()) == [tmp_path / "binding.json"]


def test_archived_but_unissued_version_cannot_be_selected(tmp_path):
    segment = vault.pack(tmp_path, ["id"], ["id"], [("a",)])
    good = vault.publish(
        tmp_path,
        "prices",
        DAY,
        {"p": segment},
        {"ok": True},
        run_id="x",
        inputs={"v": "1"},
        formula="f",
    )
    staged = dict(vault.get(tmp_path, good["release"]), run="interrupted")
    key = vault.put(tmp_path, staged)
    with pytest.raises(LookupError, match="not_published"):
        vault.load_release(tmp_path, "prices", release=key)
    with pytest.raises(ValueError, match="future_observation"):
        vault.publish(
            tmp_path,
            "prices",
            DAY,
            {"p": segment},
            {"ok": True},
            run_id="y",
            inputs={"v": "2"},
            formula="f",
            asof=now() + timedelta(days=1),
        )


def test_nav_difference_isolated_until_source_reconciled(tmp_path, monkeypatch):
    current = DAY + timedelta(days=1)
    path = tmp_path / "intake" / "nav"
    incoming = {"A": ["A", str(DAY), "1.5000"]}
    proof = vault.put(path, dict(day=str(DAY), pass_a=vault.put(path, incoming)))
    receipt = dict(
        state="partial",
        started=str(current),
        cutoff=str(DAY),
        results={
            "nav": dict(state="blocked", error="existing_nav_differs", plan=proof),
            "quotes": dict(state="verified"),
            "shares": dict(state="blocked"),
        },
    )
    save(tmp_path / "attempts" / str(current) / "repair_1" / "receipt.json", receipt)
    assert acceptance.intake_check(None, tmp_path, "etf", DAY, current)[0]
    assert not acceptance.intake_check(None, tmp_path, "shares", DAY, current)[0]
    monkeypatch.setattr(
        morning.nav, "stored", lambda q, d: {"A": ["A", str(DAY), "1.0000"]}
    )
    assert not acceptance.intake_check(None, tmp_path, "nav", DAY, current)[0]
    monkeypatch.setattr(morning.nav, "stored", lambda q, d: incoming)
    assert acceptance.intake_check(None, tmp_path, "nav", DAY, current)[0]


def test_full_looking_fund_partition_still_compares_keys(tmp_path, monkeypatch):
    from alphahome.governance import exceptions

    seen = []
    monkeypatch.setattr(morning, "runtime_guard", lambda *a: None)

    def plan(path, cutoff, group):
        seen.extend(group)
        return {"plan": "x"}

    monkeypatch.setattr(morning.fund_intake, "preview", plan)
    monkeypatch.setattr(morning.fund_intake, "apply", lambda *a: {"state": "verified"})
    monkeypatch.setattr(
        morning.nav,
        "preview",
        lambda *a: dict(
            plan="x",
            insert_count=0,
            issues={"unstable": 0, "stored_not_seen": 0, "existing_different": 2},
        ),
    )
    monkeypatch.setattr(exceptions, "capture_halts", lambda *a: {"state": "verified"})
    res = morning.write_early(
        tmp_path, DAY, "repair", resolve("preopen", DAY), tmp_path / "trial"
    )
    assert seen == ["fund_daily", "fund_adjfactor", "fund_share"]
    assert res["nav"]["state"] == "blocked" and res["quotes"]["state"] == "verified"
