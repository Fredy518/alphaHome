"""Opt-in checks on a disposable loopback FundPos database."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date
import json
import os
from threading import Barrier
from urllib.parse import urlsplit

import pandas as pd
import pytest

from fundpos.constants import FIXED_INCOME_OUTPUTS
from fundpos.database import FundposDatabase
from fundpos.errors import ProtocolError
from fundpos.storage import atomic_json, atomic_parquet
from test_v3_database import make_run

pytestmark = pytest.mark.skipif(
    not os.getenv("FUNDPOS_TEST_DATABASE_URL"), reason="needs isolated PostgreSQL"
)


@pytest.fixture
def database(settings, tmp_path, monkeypatch):
    url = os.environ["FUNDPOS_TEST_DATABASE_URL"]
    parsed = urlsplit(url)
    assert parsed.scheme == "postgresql"
    assert parsed.hostname in ("127.0.0.1", "::1") and parsed.port and parsed.port != 5432
    assert parsed.path.startswith("/alphahome_test_") and not parsed.query and not parsed.fragment
    for env in (
        "FUNDPOS_READ_DATABASE_URL",
        "FUNDPOS_WRITE_DATABASE_URL",
        "FUNDPOS_MIGRATION_DATABASE_URL",
    ):
        monkeypatch.setenv(env, url)
    settings.values["data"]["alphahome_config"] = str(tmp_path / "no_live_config.json")
    db = FundposDatabase(settings)
    with db.connect(read_only=True) as conn:
        assert conn.execute("SELECT current_database()").fetchone()[0] == parsed.path[1:]
    db.apply_migrations()
    return db


def prepare(path, db, run_id, *, day="2024-06-28", product="F", state="none", formal=False):
    make_run(path, db.settings)
    estimates_path, aggregates_path = path / "estimates.parquet", path / "aggregates.parquet"
    estimates, aggregates = pd.read_parquet(estimates_path), pd.read_parquet(aggregates_path)
    estimates["valuation_date"] = day
    estimates[["fund_code", "master_code"]] = product
    aggregates["valuation_date"] = day
    if formal:
        estimates["status"] = "ok"
        aggregates["status"] = "complete"
        aggregates["valid_count"] = 1
        aggregates["count_coverage"] = 1.0
        aggregates["aum_coverage"] = 1.0
    atomic_parquet(estimates_path, estimates)
    atomic_parquet(aggregates_path, aggregates)
    m = path / "manifest.json"
    manifest = json.loads(m.read_text(encoding="utf-8"))
    manifest.update(
        run_id=run_id,
        previous_state_hash=state,
        valuation_date=day,
        information_cutoff=day,
        formal_publication=formal,
        acceptance_id="isolated" if formal else None,
        final_holdout_opened=formal,
        created_at=f"{day}T22:00:00+08:00",
    )
    atomic_json(m, manifest)
    return path


def load(db, query, params=()):
    with db.connect(read_only=True) as conn:
        return conn.execute(query, params).fetchall()


def concurrent(*jobs):
    gate = Barrier(len(jobs))

    def enter(job):
        gate.wait(timeout=10)
        return job()

    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futures = [pool.submit(enter, job) for job in jobs]
        return [future.result(timeout=30) for future in futures]


def test_repeated_ingest_maps_request_to_legacy_row_and_checks_facts(database, tmp_path):
    db = database
    first = prepare(tmp_path / "first", db, "scope-a")
    alias = prepare(tmp_path / "alias", db, "scope-a-alias")
    assert db.ingest_run(first, commit=True)["status"] == "committed"
    legacy_key = db.preflight_run(first)["legacy_run_key"]
    with db.connect() as conn:
        conn.execute(
            "UPDATE fundpos.estimation_run SET logical_run_key=%s WHERE run_id='scope-a'",
            (legacy_key,),
        )
    with pytest.raises(ProtocolError, match="scope"):
        with db.connect() as conn, conn.cursor() as cur:
            cur.execute("UPDATE fundpos.fund_estimate SET category='wrong' WHERE run_id='scope-a'")
            db._resolve_run(cur, db.preflight_run(first))
    reused = db.ingest_run(alias, commit=True)
    assert reused["status"] == "reused"
    assert reused["requested_run_id"] == "scope-a-alias" and reused["run_id"] == "scope-a"
    assert reused["logical_run_key"] == legacy_key
    assert reused["estimate_rows"] == 1
    assert db.ingest_run(alias, commit=True)["run_id"] == "scope-a"
    with pytest.raises(ProtocolError, match="different stored run ID"):
        db.reconcile(alias, expected_run_id="scope-a-alias")
    reconciled = db.reconcile(alias, expected_run_id="scope-a")
    assert reconciled["status"] == "passed" and reconciled["requested_run_id"] == "scope-a-alias"
    assert reconciled["product_scope_sha256"] == reused["product_scope_sha256"]
    assert load(
        db,
        "SELECT product_id,representative_share FROM fundpos.fund_estimate WHERE run_id='scope-a'",
    ) == [("F", "F")]
    assert (
        load(
            db,
            """SELECT detail->>'requested_run_id',run_id FROM fundpos.estimation_attempt
                       WHERE status='reused' AND run_id='scope-a'""",
        )
        == [("scope-a-alias", "scope-a")] * 2
    )

    changed = prepare(tmp_path / "changed", db, "scope-a-changed")
    e = changed / "estimates.parquet"
    frame = pd.read_parquet(e)
    frame["cash"] = 0.9
    atomic_parquet(e, frame)
    with pytest.raises(ProtocolError, match="fund_exposure"):
        db.ingest_run(changed, commit=True)
    assert load(
        db, "SELECT count(*) FROM fundpos.estimation_run WHERE run_id='scope-a-changed'"
    ) == [(0,)]
    assert (
        load(
            db,
            "SELECT exposure FROM fundpos.fund_exposure WHERE run_id='scope-a' AND asset_code='cash'",
        )[0][0]
        == 1
    )

    other_scope = prepare(tmp_path / "product", db, "scope-b", product="G")
    other_state = prepare(tmp_path / "state", db, "scope-other-state", state="prior-different")
    scopes = [db.ingest_run(path, commit=True) for path in (other_scope, other_state)]
    assert [r["status"] for r in scopes] == ["committed", "committed"]
    assert scopes[0]["product_scope_sha256"] != reused["product_scope_sha256"]
    assert scopes[1]["product_scope_sha256"] == reused["product_scope_sha256"]
    assert scopes[1]["logical_run_key"] != reused["logical_run_key"]
    assert db.reconcile(other_scope)["status"] == db.reconcile(other_state)["status"] == "passed"


def test_concurrent_ingest_of_equal_runs_has_one_canonical_run(database, tmp_path):
    db = database
    first = prepare(tmp_path / "one", db, "thread-one", day="2024-07-01")
    alias = prepare(tmp_path / "two", db, "thread-two", day="2024-07-01")
    results = concurrent(
        *(lambda run=run: db.ingest_run(run, commit=True) for run in (first, alias))
    )
    assert sorted(r["status"] for r in results) == ["committed", "reused"]
    assert len({r["run_id"] for r in results}) == 1
    assert {r["requested_run_id"] for r in results} == {"thread-one", "thread-two"}
    actual = results[0]["run_id"]
    assert db.reconcile(first, expected_run_id=actual)["status"] == "passed"
    assert db.reconcile(alias, expected_run_id=actual)["status"] == "passed"


def test_concurrent_publications_and_revocation(database, tmp_path):
    db = database
    for index, day in enumerate(("2024-07-05", "2024-07-12", "2024-07-19"), 1):
        run = prepare(tmp_path / f"pub{index}", db, f"pub{index}", day=day, formal=True)
        db.ingest_run(run, commit=True)
    # Seed a reviewed validation fixture. These tests verify publication, not the model.
    with db.connect() as conn:
        conn.execute("""INSERT INTO fundpos.validation_result
          (validation_id,model_version,phase,scope_version,truth_version,status,metrics,evidence_sha256,final_holdout_opened)
          SELECT 'test-approved',model_version,'final','test','fixture','passed','{}','test',true
          FROM fundpos.model_registry WHERE model_family='equity'""")

    def publish(run_id, key):
        return db.publish(run_id, "test-approved", key)

    with db.connect() as conn:
        conn.execute("""INSERT INTO fundpos.validation_result
            (validation_id,model_version,phase,scope_version,truth_version,status,metrics,evidence_sha256,final_holdout_opened)
            SELECT 'wrong-scope',model_version,'final','other','fixture','passed','{}','test',true
            FROM fundpos.model_registry WHERE model_family='equity'""")
    with pytest.raises(ProtocolError, match="Publication requires"):
        db.publish("pub1", "wrong-scope", "same")
    statuses = concurrent(lambda: publish("pub1", "same"), lambda: publish("pub1", "same"))
    assert sorted(r["status"] for r in statuses) == ["published", "reused"]
    assert all(result["is_current"] for result in statuses)
    assert load(
        db, "SELECT count(*) FROM fundpos.publication_event WHERE publication_key='same'"
    ) == [(1,)]

    concurrent(lambda: publish("pub1", "ordered"), lambda: publish("pub2", "ordered"))
    assert load(
        db, "SELECT run_id FROM fundpos.publication WHERE publication_key='ordered' AND is_current"
    ) == [("pub2",)]
    old = publish("pub1", "ordered")
    assert old["status"] in {"reused", "superseded"} and not old["is_current"]
    assert load(
        db,
        "SELECT DISTINCT valuation_date, product_id FROM fundpos.published_current WHERE publication_key='ordered'",
    ) == [(date(2024, 7, 12), "F")]

    publish("pub1", "revocation")

    def revoke():
        return db.revoke("revocation", "test")

    concurrent(lambda: publish("pub3", "revocation"), revoke)
    current = load(
        db,
        "SELECT run_id,revoked_at FROM fundpos.publication WHERE publication_key='revocation' AND is_current",
    )
    assert len(current) == 1 and current[0][0] in ("pub1", "pub3") and current[0][1] is None
    assert load(
        db, "SELECT count(*) FROM fundpos.publication_event WHERE publication_key='revocation'"
    ) == [(3,)]


def test_legacy_coverage_and_scenario_gaps_block_reuse(database, tmp_path):
    import shutil

    db = database
    first = prepare(tmp_path / "first", db, "legacy-fixed", day="2024-08-01")
    manifest_path = first / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf8"))
    manifest["model_family"] = "fixed_income_plus"
    atomic_json(manifest_path, manifest)
    estimates = pd.read_parquet(first / "estimates.parquet")
    estimates["primary_scenario"] = "net"
    aggregates = pd.read_parquet(first / "aggregates.parquet")
    for asset in FIXED_INCOME_OUTPUTS:
        if asset not in estimates:
            estimates[asset] = 0.0
        if asset not in aggregates:
            aggregates[asset] = None
    atomic_parquet(first / "estimates.parquet", estimates)
    atomic_parquet(first / "aggregates.parquet", aggregates)
    atomic_parquet(
        first / "scenarios.parquet",
        pd.DataFrame(
            [
                {
                    "fund_code": "F",
                    "master_code": "F",
                    "valuation_date": "2024-08-01",
                    "scenario": "net",
                    "stock_weight": 0.25,
                }
            ]
        ),
    )
    result = db.ingest_run(first, commit=True)
    assert result["scenario_exposure_rows"] == 1
    assert db.reconcile(first)["status"] == "passed"

    with db.connect() as conn:
        conn.execute("DELETE FROM fundpos.fund_scenario_exposure WHERE run_id='legacy-fixed'")
        conn.execute(
            "UPDATE fundpos.group_exposure SET universe_count=NULL WHERE run_id='legacy-fixed'"
        )
    alias = tmp_path / "alias"
    shutil.copytree(first, alias)
    atomic_json(alias / "manifest.json", {**manifest, "run_id": "legacy-alias"})
    with pytest.raises(ProtocolError, match="group_exposure, fund_scenario_exposure"):
        db.ingest_run(alias, commit=True)
    checks = db.reconcile(first)["database_checks"]
    assert checks["fund_scenario_exposure"]["missing_rows"] == 1
    assert checks["group_exposure"]["value_mismatches"] > 0
    assert load(
        db, "SELECT count(*) FROM fundpos.fund_scenario_exposure WHERE run_id='legacy-fixed'"
    ) == [(0,)]


def _prepare_fixed_income_run(
    path,
    db,
    run_id,
    *,
    family="fixed_income_plus",
    day="2024-08-05",
    formal=True,
    products=("F",),
    scenarios_df=None,
    write_scenarios=True,
    primary_scenario="net",
):
    make_run(path, db.settings)
    rows = []
    for product in products:
        row = {
            "fund_code": product,
            "master_code": product,
            "fund_name": f"产品{product}",
            "category": "偏股混合",
            "valuation_date": day,
            "status": "ok" if formal else "degraded",
            "reason": None if formal else "DIAG",
            "aum": 100.0,
            "primary_scenario": primary_scenario,
            **dict.fromkeys(FIXED_INCOME_OUTPUTS, 0.0),
        }
        row["cash"] = 0.8
        row["stock_weight"] = 0.2
        rows.append(row)
    atomic_parquet(path / "estimates.parquet", pd.DataFrame(rows))
    aggregates = pd.read_parquet(path / "aggregates.parquet")
    aggregates["valuation_date"] = day
    for asset in FIXED_INCOME_OUTPUTS:
        if asset not in aggregates:
            aggregates[asset] = None
    if formal:
        aggregates["status"] = "complete"
        aggregates["universe_count"] = len(products)
        aggregates["valid_count"] = len(products)
        aggregates["count_coverage"] = 1.0
        aggregates["aum_coverage"] = 1.0
    atomic_parquet(path / "aggregates.parquet", aggregates)
    manifest_path = path / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf8"))
    manifest.update(
        run_id=run_id,
        model_family=family,
        valuation_date=day,
        information_cutoff=day,
        formal_publication=formal,
        acceptance_id="isolated-fi" if formal else None,
        final_holdout_opened=formal,
        created_at=f"{day}T22:00:00+08:00",
    )
    atomic_json(manifest_path, manifest)
    if write_scenarios:
        if scenarios_df is None:
            scenarios_df = pd.DataFrame(
                [
                    {
                        "fund_code": product,
                        "master_code": product,
                        "valuation_date": day,
                        "scenario": primary_scenario or "net",
                        "stock_weight": 0.2,
                        "cash": 0.8,
                    }
                    for product in products
                ]
            )
        atomic_parquet(path / "scenarios.parquet", scenarios_df)
    return path


def test_revoked_run_never_returns_reused_and_new_run_publishes(database, tmp_path):
    db = database
    r1 = prepare(tmp_path / "r1", db, "rev-r1", day="2024-09-06", formal=True)
    r2 = prepare(tmp_path / "r2", db, "rev-r2", day="2024-09-13", formal=True)
    db.ingest_run(r1, commit=True)
    db.ingest_run(r2, commit=True)
    with db.connect() as conn:
        conn.execute(
            """INSERT INTO fundpos.validation_result
               (validation_id,model_version,phase,scope_version,truth_version,status,metrics,evidence_sha256,final_holdout_opened)
               SELECT 'rev-approved',model_version,'final','test','fixture','passed','{}','test',true
               FROM fundpos.model_registry WHERE model_family='equity'"""
        )

    first = db.publish("rev-r1", "rev-approved", "rev-key")
    assert first["status"] == "published" and first["is_current"] is True

    db.revoke("rev-key", "audit-defect")
    # Single and concurrent repeated publish calls for revoked run must return status='revoked'
    again = db.publish("rev-r1", "rev-approved", "rev-key")
    assert again["status"] == "revoked"
    assert again["is_current"] is False
    assert again.get("revoked_at")
    concurrent_again = concurrent(
        lambda: db.publish("rev-r1", "rev-approved", "rev-key"),
        lambda: db.publish("rev-r1", "rev-approved", "rev-key"),
    )
    assert all(r["status"] == "revoked" and r["is_current"] is False for r in concurrent_again)
    assert load(
        db,
        "SELECT event_type FROM fundpos.publication_event WHERE publication_key='rev-key' ORDER BY event_at, event_id",
    ) == [("published",), ("revoked",)]
    assert load(
        db, "SELECT count(*) FROM fundpos.published_current WHERE publication_key='rev-key'"
    ) == [(0,)]

    # Publishing a new qualified run succeeds cleanly without altering revoked history
    second = db.publish("rev-r2", "rev-approved", "rev-key")
    assert second["status"] == "published" and second["is_current"] is True
    assert load(
        db, "SELECT run_id FROM fundpos.publication WHERE publication_key='rev-key' AND is_current"
    ) == [("rev-r2",)]
    assert load(
        db, "SELECT DISTINCT valuation_date, product_id FROM fundpos.published_current WHERE publication_key='rev-key'"
    ) == [(date(2024, 9, 13), "F")]
    still_revoked = db.publish("rev-r1", "rev-approved", "rev-key")
    assert still_revoked["status"] == "revoked" and still_revoked["is_current"] is False
    assert load(
        db,
        "SELECT event_type FROM fundpos.publication_event WHERE publication_key='rev-key' ORDER BY event_at, event_id",
    ) == [("published",), ("revoked",), ("published",)]


@pytest.mark.parametrize("family", ["fixed_income_plus", "convertible_dominant"])
def test_fixed_income_formal_publication_validates_scenarios_and_db_gate(
    database, tmp_path, family
):
    from fundpos.errors import DataUnavailable

    db = database
    # 1) Missing scenarios.parquet
    missing_file = _prepare_fixed_income_run(
        tmp_path / f"{family}-missing", db, f"{family}-missing", family=family, write_scenarios=False
    )
    with pytest.raises(DataUnavailable, match="scenarios.parquet"):
        db.ingest_run(missing_file, commit=True)

    # 2) Zero-row scenarios.parquet
    empty_file = _prepare_fixed_income_run(
        tmp_path / f"{family}-empty",
        db,
        f"{family}-empty",
        family=family,
        scenarios_df=pd.DataFrame(
            columns=["fund_code", "master_code", "valuation_date", "scenario", "stock_weight"]
        ),
    )
    with pytest.raises(DataUnavailable, match="non-empty"):
        db.ingest_run(empty_file, commit=True)

    # 3) Missing covered product
    missing_prod = _prepare_fixed_income_run(
        tmp_path / f"{family}-miss-prod",
        db,
        f"{family}-miss-prod",
        family=family,
        products=("F1", "F2"),
        scenarios_df=pd.DataFrame(
            [
                {
                    "fund_code": "F1",
                    "master_code": "F1",
                    "valuation_date": "2024-08-05",
                    "scenario": "net",
                    "stock_weight": 0.2,
                }
            ]
        ),
    )
    with pytest.raises(DataUnavailable, match="covered products"):
        db.ingest_run(missing_prod, commit=True)

    # 4) Missing primary scenario
    missing_primary = _prepare_fixed_income_run(
        tmp_path / f"{family}-miss-prim",
        db,
        f"{family}-miss-prim",
        family=family,
        primary_scenario="other",
        scenarios_df=pd.DataFrame(
            [
                {
                    "fund_code": "F",
                    "master_code": "F",
                    "valuation_date": "2024-08-05",
                    "scenario": "net",
                    "stock_weight": 0.2,
                }
            ]
        ),
    )
    with pytest.raises(DataUnavailable, match="primary"):
        db.ingest_run(missing_primary, commit=True)

    # 5) DB-level gate in publish()
    ok_run = _prepare_fixed_income_run(
        tmp_path / f"{family}-ok", db, f"{family}-ok", family=family, products=("F1", "F2")
    )
    db.ingest_run(ok_run, commit=True)
    val_id = f"{family}-approved"
    pub_key = f"{family}-pub"
    with db.connect() as conn:
        conn.execute(
            """INSERT INTO fundpos.validation_result
               (validation_id,model_version,phase,scope_version,truth_version,status,metrics,evidence_sha256,final_holdout_opened)
               SELECT %s,model_version,'final','test','fixture','passed','{}','test',true
               FROM fundpos.model_registry WHERE model_family=%s""",
            (val_id, family),
        )
        conn.execute("UPDATE fundpos.fund_scenario_exposure SET is_primary=false WHERE run_id=%s", (f"{family}-ok",))
    with pytest.raises(ProtocolError, match="primary scenario"):
        db.publish(f"{family}-ok", val_id, pub_key)

    with db.connect() as conn:
        conn.execute("UPDATE fundpos.fund_scenario_exposure SET is_primary=true WHERE run_id=%s", (f"{family}-ok",))
        conn.execute("DELETE FROM fundpos.fund_scenario_exposure WHERE run_id=%s AND product_id='F2'", (f"{family}-ok",))
    with pytest.raises(ProtocolError, match="covered products"):
        db.publish(f"{family}-ok", val_id, pub_key)

    with db.connect() as conn:
        conn.execute("DELETE FROM fundpos.fund_scenario_exposure WHERE run_id=%s", (f"{family}-ok",))
    with pytest.raises(ProtocolError, match="non-empty"):
        db.publish(f"{family}-ok", val_id, pub_key)

    # Restore complete scenarios and confirm publish succeeds
    ok_run2 = _prepare_fixed_income_run(
        tmp_path / f"{family}-ok2",
        db,
        f"{family}-ok2",
        family=family,
        day="2024-08-06",
        products=("F1", "F2"),
    )
    db.ingest_run(ok_run2, commit=True)
    published = db.publish(f"{family}-ok2", val_id, pub_key)
    assert published["status"] == "published" and published["is_current"] is True


def test_revoke_fallback_enforces_scenario_gate_and_handles_concurrency(database, tmp_path):
    db = database
    family = "fixed_income_plus"
    val_id = "fi-fallback-approved"

    # The oldest run loses its scenarios. The other three remain eligible.
    old_bad = _prepare_fixed_income_run(
        tmp_path / "fi-old-bad", db, "fi-old-bad", family=family, day="2024-10-01"
    )
    mid_good = _prepare_fixed_income_run(
        tmp_path / "fi-mid-good", db, "fi-mid-good", family=family, day="2024-10-02"
    )
    new_good = _prepare_fixed_income_run(
        tmp_path / "fi-new-good", db, "fi-new-good", family=family, day="2024-10-03"
    )
    newer_good = _prepare_fixed_income_run(
        tmp_path / "fi-newer-good", db, "fi-newer-good", family=family, day="2024-10-04"
    )
    for p in (old_bad, mid_good, new_good, newer_good):
        db.ingest_run(p, commit=True)

    with db.connect() as conn:
        conn.execute(
            """INSERT INTO fundpos.validation_result
               (validation_id,model_version,phase,scope_version,truth_version,status,metrics,evidence_sha256,final_holdout_opened)
               SELECT %s,model_version,'final','test','fixture','passed','{}','test',true
               FROM fundpos.model_registry WHERE model_family=%s""",
            (val_id, family),
        )

    # Case 1: No qualified old candidate -> revoke leaves key with NO current pointer
    key1 = "fi-fallback-none"
    db.publish("fi-old-bad", val_id, key1)
    with db.connect() as conn:
        conn.execute("DELETE FROM fundpos.fund_scenario_exposure WHERE run_id='fi-old-bad'")
    db.publish("fi-new-good", val_id, key1)
    db.revoke(key1, "bad-new-run")
    assert load(db, "SELECT run_id FROM fundpos.publication WHERE publication_key=%s AND is_current", (key1,)) == []
    assert load(db, "SELECT count(*) FROM fundpos.published_current WHERE publication_key=%s", (key1,)) == [(0,)]
    assert load(
        db,
        "SELECT event_type, run_id FROM fundpos.publication_event WHERE publication_key=%s ORDER BY event_at, event_id",
        (key1,),
    ) == [("published", "fi-old-bad"), ("published", "fi-new-good"), ("revoked", "fi-new-good")]

    # Case 2: Qualified old candidate behind unqualified old candidate -> skips bad, activates good
    key2 = "fi-fallback-skip"
    db.publish("fi-mid-good", val_id, key2)
    db.publish("fi-new-good", val_id, key2)
    with db.connect() as conn:
        # Insert an intermediate published row pointing to fi-old-bad (which has 0 scenarios)
        conn.execute("UPDATE fundpos.publication SET is_current=false WHERE publication_key=%s AND is_current", (key2,))
        conn.execute(
            """INSERT INTO fundpos.publication (publication_key, run_id, validation_id, published_at, is_current)
               VALUES (%s, 'fi-old-bad', %s, clock_timestamp(), false)""",
            (key2, val_id),
        )
        conn.execute(
            """INSERT INTO fundpos.publication (publication_key, run_id, validation_id, published_at, is_current)
               VALUES (%s, 'fi-newer-good', %s, clock_timestamp(), true)""",
            (key2, val_id),
        )
    db.revoke(key2, "revert-newer")
    assert load(
        db, "SELECT run_id FROM fundpos.publication WHERE publication_key=%s AND is_current", (key2,)
    ) == [("fi-new-good",)]

    # Case 3: Concurrent publish & revoke with unqualified historical row
    key3 = "fi-fallback-conc"
    db.publish("fi-mid-good", val_id, key3)
    with db.connect() as conn:
        conn.execute("UPDATE fundpos.publication SET is_current=false WHERE publication_key=%s AND is_current", (key3,))
        conn.execute(
            """INSERT INTO fundpos.publication (publication_key, run_id, validation_id, published_at, is_current)
               VALUES (%s, 'fi-old-bad', %s, clock_timestamp(), false)""",
            (key3, val_id),
        )
        conn.execute(
            """INSERT INTO fundpos.publication (publication_key, run_id, validation_id, published_at, is_current)
               VALUES (%s, 'fi-new-good', %s, clock_timestamp(), true)""",
            (key3, val_id),
        )
    concurrent(
        lambda: db.publish("fi-newer-good", val_id, key3),
        lambda: db.revoke(key3, "concurrent-revoke"),
    )
    # The first lock holder determines what the revoke sees. Check both
    # serialized histories against the audit event and the final pointer.
    events = load(db, """SELECT event_type, run_id FROM fundpos.publication_event
                         WHERE publication_key=%s ORDER BY event_id""", (key3,))
    assert events[0] == ("published", "fi-mid-good")
    if events[1:] == [("published", "fi-newer-good"), ("revoked", "fi-newer-good")]:
        expected, revoked = "fi-new-good", "fi-newer-good"
    else:
        assert events[1:] == [("revoked", "fi-new-good"), ("published", "fi-newer-good")]
        expected, revoked = "fi-newer-good", "fi-new-good"
    assert load(db, """SELECT run_id FROM fundpos.publication
                       WHERE publication_key=%s AND is_current""", (key3,)) == [(expected,)]
    assert load(db, """SELECT run_id FROM fundpos.publication
                       WHERE publication_key=%s AND revoked_at IS NOT NULL""", (key3,)) == [(revoked,)]


def test_run_dates_scenario_assets_and_revoked_key_scope(database, tmp_path):
    from fundpos.errors import DataUnavailable

    db = database
    eq = prepare(tmp_path / "eq", db, "guard-eq", day="2025-02-07", formal=True)
    groups = pd.read_parquet(eq / "aggregates.parquet")
    wrong_day = groups.assign(valuation_date="2025-02-06")
    for invalid in (
        wrong_day,
        groups.assign(valuation_date=None),
        pd.concat([groups, wrong_day], ignore_index=True),
    ):
        atomic_parquet(eq / "aggregates.parquet", invalid)
        with pytest.raises(DataUnavailable, match="Aggregate date"):
            db.ingest_run(eq, commit=True)
    atomic_parquet(eq / "aggregates.parquet", groups)
    db.ingest_run(eq, commit=True)
    other = prepare(tmp_path / "outside", db, "guard-other", day="2025-02-08", formal=True)
    manifest_path = other / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    atomic_json(manifest_path, dict(manifest, scope_version="another-scope"))
    db.ingest_run(other, commit=True)
    fi = _prepare_fixed_income_run(tmp_path / "fi", db, "guard-fi", day="2025-02-10")
    scenarios = pd.read_parquet(fi / "scenarios.parquet")
    for invalid in (
        scenarios.rename(columns={"cash": "comment_number"}),
        scenarios.assign(fund_code="OTHER"),
        scenarios.assign(cash=float("inf")),
        scenarios.assign(cash=0.9),
    ):
        atomic_parquet(fi / "scenarios.parquet", invalid)
        with pytest.raises(DataUnavailable):
            db.ingest_run(fi, commit=True)
    atomic_parquet(fi / "scenarios.parquet", scenarios)
    db.ingest_run(fi, commit=True)
    with db.connect() as conn:
        conn.execute("""INSERT INTO fundpos.validation_result
            (validation_id,model_version,phase,scope_version,truth_version,status,metrics,
             evidence_sha256,final_holdout_opened)
            SELECT run_id,model_version,'final',scope_version,'fixture','passed','{}','test',true
            FROM fundpos.estimation_run WHERE run_id IN ('guard-eq','guard-fi','guard-other')""")

    def bind_first(run_id):
        try:
            return db.publish(run_id, run_id, "first-binding")["status"]
        except ProtocolError as exc:
            assert "family or scope" in str(exc)
            return "rejected"

    attempts = concurrent(lambda: bind_first("guard-eq"), lambda: bind_first("guard-fi"))
    assert sorted(attempts) == ["published", "rejected"]
    assert load(db, """SELECT count(*), count(*) FILTER (WHERE is_current)
                       FROM fundpos.publication WHERE publication_key='first-binding'""") == [(1, 1)]
    db.publish("guard-eq", "guard-eq", "guard-key")
    db.revoke("guard-key", "withdraw")
    with pytest.raises(ProtocolError, match="family or scope"):
        db.publish("guard-fi", "guard-fi", "guard-key")
    with pytest.raises(ProtocolError, match="family or scope"):
        db.publish("guard-other", "guard-other", "guard-key")
    with db.connect() as conn:
        conn.execute("UPDATE fundpos.group_estimate SET category='wrong' WHERE run_id='guard-eq'")
    with pytest.raises(ProtocolError, match="aggregate date"):
        db.publish("guard-eq", "guard-eq", "guard-group")
    with db.connect() as conn:
        conn.execute("""UPDATE fundpos.fund_scenario_exposure SET asset_code='comment_number'
                        WHERE run_id='guard-fi' AND asset_code='cash'""")
    with pytest.raises(ProtocolError, match="scenario"):
        db.publish("guard-fi", "guard-fi", "guard-asset")
    with db.connect() as conn:
        conn.execute("""UPDATE fundpos.fund_scenario_exposure SET asset_code='cash',exposure=0.7
                        WHERE run_id='guard-fi' AND asset_code='comment_number'""")
    with pytest.raises(ProtocolError, match="Inconsistent primary"):
        db.publish("guard-fi", "guard-fi", "guard-asset")
    assert not load(db, "SELECT 1 FROM fundpos.publication WHERE publication_key LIKE %s AND is_current", ("guard-%",))
    # Revalidate an older candidate even if its row count and primary flags still look valid.
    with db.connect() as conn:
        conn.execute("UPDATE fundpos.fund_scenario_exposure SET exposure=0.8 WHERE run_id='guard-fi' AND asset_code='cash'")
    db.publish("guard-fi", "guard-fi", "guard-fallback")
    newer = _prepare_fixed_income_run(tmp_path / "newer", db, "guard-newer", day="2025-02-11")
    db.ingest_run(newer, commit=True)
    db.publish("guard-newer", "guard-fi", "guard-fallback")
    with db.connect() as conn:
        conn.execute("UPDATE fundpos.fund_scenario_exposure SET exposure=0.9 WHERE run_id='guard-fi' AND asset_code='cash'")
    db.revoke("guard-fallback", "invalid previous primary")
    assert not load(db, "SELECT 1 FROM fundpos.publication WHERE publication_key='guard-fallback' AND is_current")
