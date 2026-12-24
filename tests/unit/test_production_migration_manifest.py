"""Production migration dependency planning regressions."""

import pytest

from scripts.production.migrate_database import MigrationError, load_registry, ordered


def names(registry, target=None):
    return [item["id"] for item in ordered(registry, target)]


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


@pytest.mark.parametrize(
    "key,message", [("dependent", "Cyclic"), ("missing", "Unknown")]
)
def test_reject_broken_dependency_graph(key, message):
    registry = {"dependent": {"depends_on": [key]}}
    with pytest.raises(MigrationError, match=message):
        ordered(registry)
