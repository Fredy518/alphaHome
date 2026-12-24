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
