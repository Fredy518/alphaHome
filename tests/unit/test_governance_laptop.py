from copy import deepcopy
from datetime import date
from pathlib import Path
import pytest

from alphahome.governance.planning import configuration, validate, verify_plan
from alphahome.governance.local import read, save, records
from alphahome.governance.catalog import checked_product
from alphahome.governance.precision import compare_original
from alphahome.governance.coverage import receipts
from alphahome.governance.__main__ import cli_plan
from alphahome.gui.ui.daily_update_tab import named_preview
from scripts.validation.governance_precision import normalized_pairs

ROOT = Path(__file__).resolve().parents[2]
DAY = date(2026, 12, 30)


@pytest.mark.parametrize("profile", sorted(configuration()[0]["profiles"]))
def test_same_scope(profile):
    plan = cli_plan(profile, DAY)
    assert plan == cli_plan(profile, DAY, True) == named_preview(profile, DAY)
    assert plan == verify_plan(plan)
    altered = deepcopy(plan)
    altered["units"][0]["tasks"].append("unsafe")
    with pytest.raises(ValueError, match="drift"):
        verify_plan(altered)


def test_target_bindings_match_live_contract():
    from scripts.generate_entrypoint_inventory import inventory
    from alphahome.common.task_system import UnifiedTaskFactory
    from alphahome.gui.services.daily_update_service import _collection_cadence
    from scripts.validation.operating_inventory import targets

    cfg, registry = configuration()
    inv = inventory()
    actual = inv["tasks"] + inv["features"]
    assert len(actual) == len(registry)
    for spec in actual:
        name = spec["name"]
        row = registry[name]
        assert row["target"] == targets(spec)
        assert row["kind"] == spec.get("type", "feature")
        assert row["inputs"] == (spec.get("contract") or {}).get(
            "source_tables", spec.get("sources", [])
        )
        if row["kind"] == "fetch":
            cls = UnifiedTaskFactory._task_registry[name]
            assert row["keys"] == list(getattr(cls, "primary_keys", []) or [])
            assert row["cadence"] == _collection_cadence(cls, name)
    assert validate(cfg, registry)


@pytest.mark.parametrize(
    "change",
    [
        "empty",
        "unknown",
        "paid",
        "cycle",
        "order",
        "overlap",
        "manual",
        "unsafe",
        "unbound",
    ],
)
def test_deny_implicit_scope(change):
    cfg, reg = configuration()
    nodes = cfg["nodes"]
    if change == "empty":
        cfg["profiles"]["close"] = []
    if change == "unknown":
        nodes["close"]["tasks"].append("unknown")
    if change == "paid":
        nodes["fund_pool"]["fee"] = "paid"
    if change == "cycle":
        nodes["financial"]["requires"] = ["finance_pit"]
    if change == "order":
        nodes["weekly"]["tasks"].reverse()
    if change == "overlap":
        nodes["close"]["tasks"] += nodes["margin"]["tasks"]
    if change == "manual":
        nodes["close"]["tasks"].append("tinysoft_stock_minute")
    if change == "unsafe":
        cfg["products"]["nav"]["fields"].append("a/b")
    if change == "unbound":
        cfg["products"]["nav"]["fields"].remove("ts_code")
    with pytest.raises(ValueError):
        validate(cfg, reg)


def test_catalog_core_fields_complete_and_identity():
    cfg, reg = configuration()
    rows = records(ROOT / "docs/architecture/field-semantics.csv")
    semantics = {(r["target"], r["column"]): r for r in rows}
    assert len(rows) == len(semantics)
    for p in cfg["products"].values():
        t = p["table"]
        keys = next(x["keys"] for x in reg.values() if x["target"] == t)
        db = {
            t: dict(
                columns=[dict(name=c) for c in p["fields"]],
                indexes=[
                    dict(
                        valid=True,
                        unique=True,
                        partial_or_expression=False,
                        columns=keys,
                    )
                ],
            )
        }
        assert checked_product(p, reg, db, semantics)[0] == keys
        db[t]["indexes"][0]["partial_or_expression"] = True
        with pytest.raises(ValueError):
            checked_product(p, reg, db, semantics)


def test_scheduled_default_refuses_all():
    from scripts.production.data_updaters.tushare.data_collection_smart_update_production import (
        DataCollectionProductionUpdater,
    )

    for names in (None, [], ["  "]):
        with pytest.raises(ValueError, match="named_tasks"):
            DataCollectionProductionUpdater(
                task_names=names, trigger_origin="scheduled"
            )


def test_receipts_exclude_cross_db_and_duplicate(tmp_path):
    d = tmp_path / "collection_runs"
    sample = dict(
        dry_run=False,
        terminal=True,
        run_id="run",
        selected_tasks=["x"],
        results=[dict(task_name="x", status="success")],
        finished_at="2026-12-30T17:23:01+00:00",
        target_fingerprint="local",
    )
    save(d / "a.json", sample)
    save(d / "b.json", sample)
    save(d / "c.json", dict(sample, run_id="other", target_fingerprint="fixture"))
    counts, ignored = receipts(tmp_path, {"x"}, "2026-12-31", "2026-12-31", "local")
    assert len(counts["x"]) == 1
    assert ignored == {"duplicate": 1, "target_unverified": 1}
    assert not counts["x"][0]["batch_ok"]


def test_numeric_scale_and_nonfinite():
    from alphahome.fetchers.tasks.stock.tushare_stock_adjfactor import (
        TushareStockAdjFactorTask,
    )

    assert TushareStockAdjFactorTask.schema_def["adj_factor"]["type"] == "NUMERIC(20,8)"
    assert compare_original("NaN", "12", 4) == "invalid"
    assert compare_original("3.00005", "3", 4) == "rounding_candidate"
    assert compare_original("10055.640100", "10055.6401", 6) == "exact"
    assert normalized_pairs(
        [["", "18538142634.9", "18538142.6349", "different"]], 4, 1000
    )["counts"] == {"exact": 1}


def test_atomic_receipt_on_encoding_failure(tmp_path):
    p = tmp_path / "state.json"
    save(p, dict(ready=True))
    with pytest.raises(ValueError):
        save(p, dict(a=float("nan")))
    assert read(p) == dict(ready=True)
    assert list(tmp_path.iterdir()) == [p]
