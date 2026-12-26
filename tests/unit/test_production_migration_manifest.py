"""Production migration dependency planning regressions."""

import hashlib
from pathlib import Path

import pytest

from scripts.production.migrate_database import MigrationError, load_registry, ordered


def names(registry, target=None):
    return [item["id"] for item in ordered(registry, target)]


def test_migration_checkout_preserves_deployed_sql_bytes():
    root = Path(__file__).resolve().parents[2]
    main = root / "scripts/production/migrations"
    fundpos = root / "packages/fundpos/migrations"
    legacy = main / "20261224_g_factor_quality.sql"
    # This historical SQL has one CRLF in the applied version on both databases.
    assert hashlib.sha256(legacy.read_bytes()).hexdigest() == (
        "1faf4421b135edefa8c1962cfe82430a21c25b23e8b6d2a2521b3345e369210b"
    )
    for folder in (main, fundpos):
        for path in folder.glob("*.sql"):
            if path != legacy:
                assert b"\r" not in path.read_bytes(), path.name


def test_wind_dependencies_follow_sql_objects():
    registry = load_registry()
    all_ids = names(registry)
    assert all_ids.index("wind_p0") < all_ids.index("wind_shared_history")
    assert all_ids.index("wind_shared_history") < all_ids.index(
        "credit_freight_monthly"
    )
    assert all_ids.index("wind_shared_history") < all_ids.index("wind_global_valuation")
    assert all_ids.index("wind_monthly_history") < all_ids.index(
        "wind_global_valuation"
    )
    assert all_ids.index("wind_global_valuation") < all_ids.index("wind_history_2010")
    assert all_ids.index("wind_index_ftm_scope") < all_ids.index(
        "wind_index_ftm_coverage"
    )
    assert names(registry, ["credit_freight_monthly"]) == [
        "wind_p0",
        "wind_shared_history",
        "credit_freight_monthly",
    ]
    assert "pit_forecast_proxy_fields" in all_ids
    assert all_ids.index("issuer_valuation_monthly") < all_ids.index(
        "issuer_attempt_outcome"
    )
    assert len(all_ids) == 18


@pytest.mark.parametrize(
    "key,message", [("dependent", "Cyclic"), ("missing", "Unknown")]
)
def test_reject_broken_dependency_graph(key, message):
    registry = {"dependent": {"depends_on": [key]}}
    with pytest.raises(MigrationError, match=message):
        ordered(registry)


def test_managed_shape_versions_follow_their_migration():
    import json
    import re

    registry = load_registry()
    root = Path(__file__).resolve().parents[2] / "scripts/production/migrations"
    shapes = json.loads((root / "managed_shapes.json").read_text(encoding="utf8"))
    assert set(shapes) == set(registry)
    for name, versions in shapes.items():
        item = registry[name]
        assert set(item["creates"]) <= set(versions) <= set(item["creates"] + item["touches"])
        assert all(re.fullmatch(r"[a-f0-9]{64}", digest) for digest in versions.values())


def test_factor_maintenance_sql_is_declared_in_wheel():
    import tomllib

    from alphahome.factors.governance import DDL_PATH

    root = Path(__file__).resolve().parents[2]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf8"))
    patterns = project["tool"]["setuptools"]["package-data"]["alphahome.factors"]
    assert any(DDL_PATH in (root / "alphahome/factors").glob(pattern) for pattern in patterns)
