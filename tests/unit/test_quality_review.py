import pytest
from psycopg2 import OperationalError

from alphahome.governance.quality_review import coverage, field_decision, sample_numeric

BASE = dict(
    target="test.prices", key={"code": "TEST", "date": "2026-12-30"}, field="close"
)
RECEIPTS = [
    dict(**BASE, provider="vendor", receipt=n, value="2.30") for n in ["a", "b"]
]
REF = dict(
    **BASE,
    provider="independent",
    evidence="version1",
    comparable=True,
    basis="same",
    value=2.3,
)


def decide(value="2.3", reads=RECEIPTS, refs=(REF,)):
    return field_decision(
        **BASE, raw_value=value, provider="vendor", receipts=reads, references=refs
    )


def test_source_equality_does_not_imply_truth():
    assert decide()["research_value"] == "2.3"
    assert decide(refs=[])["research_value"] is None
    assert not decide(reads=[RECEIPTS[0], RECEIPTS[0]])["verified"]
    assert not decide(reads=RECEIPTS + [dict(RECEIPTS[0], value=7)])["verified"]
    assert not decide(reads=RECEIPTS + [dict(RECEIPTS[1], field="low")])["verified"]
    assert decide("2.4")["value_hash"] != decide()["value_hash"]
    assert not decide("2.4")["verified"]


@pytest.mark.parametrize(
    "change",
    [
        dict(value="2.31"),
        dict(key={"code": "TEST"}),
        dict(field="high"),
        dict(comparable=False),
        dict(provider=" VENDOR "),
        dict(evidence=""),
        dict(basis=""),
        dict(target="other"),
    ],
)
def test_bad_reference_blocks_even_with_another_match(change):
    assert decide(refs=(REF, dict(REF, **change)))["research_value"] is None


@pytest.mark.parametrize("value", [True, None, "infinity", "-inf", "NaN", "invalid"])
def test_invalid_not_verified_by_repetition(value):
    assert not decide(
        value, [dict(r, value=value) for r in RECEIPTS], [dict(REF, value=value)]
    )["verified"]


def test_zero_is_not_missing_and_empty_identity_is_rejected():
    assert decide("0", [dict(r, value=0) for r in RECEIPTS], [dict(REF, value=0)])[
        "verified"
    ]
    with pytest.raises(ValueError):
        field_decision(
            "t", {"id": " "}, "v", 0, provider="vendor", receipts=[], references=[]
        )


ASSET = dict(
    columns=[dict(name="x", type="numeric(20,4)")],
    classification="registered",
    kind="r",
    estimated_rows=1000,
    indexes=[],
    signature="sig",
)


def test_check_constraint_and_unregistered():
    asset = dict(
        ASSET,
        indexes=[
            dict(columns=["x"], unique=True, valid=True, partial_or_expression=True)
        ],
    )
    result = coverage(
        {"a": asset, "b": dict(ASSET, classification="unregistered_review")},
        {
            "producer": dict(target="a", keys=["x"], date="missing"),
            "other": dict(target="c"),
        },
    )
    assert result["actions"] == {"review": 2}
    assert result["absent_targets"] == ["c"]
    assert result["objects"][0]["issues"] == [
        ["producer", "missing_clock"],
        ["producer", "check_unique_key"],
    ]


class Cursor:
    def __init__(self, results):
        self.rows = iter(results)
        self.calls = []

    def fetchone(self):
        value = next(self.rows)
        if isinstance(value, Exception):
            raise value
        return value

    def execute(self, stmt, params=None):
        self.calls.append(stmt)


def test_probe_failures_and_empty_samples_are_inconclusive(tmp_path):
    q = Cursor([("on",), OperationalError("timeout"), (15, 2), (0, 0), (256, 0)])
    items = {f"schema.t{i}": ASSET for i in range(4)}
    items["schema.skip"] = dict(ASSET, kind="v")
    s = sample_numeric(q, tmp_path, items, 202612)
    assert s["states"] == dict(failed=1, review=1, empty_sample=1, sampled=1)
    assert s["rows"] == 271
    assert "rollback to savepoint quality_probe" in q.calls


def test_time_budget_and_readonly(tmp_path):
    with pytest.raises(RuntimeError):
        sample_numeric(Cursor([("off",)]), tmp_path, {}, 202612)
    s = sample_numeric(
        Cursor([("on",)]), tmp_path, {"schema.t": ASSET}, 202612, budget_seconds=0
    )
    assert s["states"] == {"deferred": 1}
