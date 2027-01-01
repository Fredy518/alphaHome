from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts.database import alphadb_nas_logical_sync as legacy
from scripts.database import alphadb_nas_mirror as mirror
from scripts.database import alphadb_nas_parallel_rebuild as rebuild
from scripts.database import alphadb_transfer_policy as policy


@pytest.mark.parametrize("entry", [legacy.bootstrap, legacy.sync_now])
def test_retired_source_checked_before_state_and_network(monkeypatch, entry):
    monkeypatch.setattr(legacy, "local_database_url", lambda: "local")
    check = Mock(side_effect=policy.TransferBlocked("retired"))
    monkeypatch.setattr(legacy, "check_legacy_source", check)
    state = Mock(side_effect=AssertionError())
    monkeypatch.setattr(legacy, "build_state", state)
    monkeypatch.setattr(legacy, "nas_database_url", state)
    with pytest.raises(policy.TransferBlocked):
        entry(SimpleNamespace())
    check.assert_called_once_with("local")
    state.assert_not_called()


@pytest.mark.parametrize(
    "key",
    ["tokens", "sequences", "changes", "keyparts", "keys", "target_tokens", "digests"],
)
@pytest.mark.parametrize("ns", policy.PRIVATE)
def test_reject_pending_private_relation_before_upload(key, ns):
    with pytest.raises(policy.TransferBlocked):
        mirror.validate_job({key: {ns + ".asset": []}}, {})
    with pytest.raises(policy.TransferBlocked):
        mirror.validate_job({}, {key: {ns + ".asset": []}})


def test_unmarked_or_additional_schema_requires_review():
    q = Mock()
    for row in [
        ("overseas_local", None, "on"),
        ("jkp_personal", policy.MARK, "off"),
        ("new_restricted", policy.MARK, "on"),
    ]:
        q.fetchall.return_value = [row]
        with pytest.raises(policy.TransferBlocked):
            policy.private_schemas(q)
    q.fetchall.return_value = [("overseas_local", policy.MARK, "on")]
    q.fetchone.return_value = (True,)
    with pytest.raises(policy.TransferBlocked):
        policy.private_schemas(q)


@pytest.mark.parametrize(
    "name",
    [
        b"SCHEMA - overseas_local",
        b"TABLE DATA jkp_personal asset",
        b"PUBLICATION - all",
        b"SUBSCRIPTION - old",
    ],
)
def test_archive_rejected_before_target_connection(monkeypatch, name, tmp_path):
    public = b"15; 1259 1 TABLE DATA public ordinary pg\n"
    policy.check_listing(public)
    unsafe = public + b"23; 1259 2 " + name + b" pg\n"
    monkeypatch.setattr(
        rebuild.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout=unsafe)
    )
    monkeypatch.setattr(rebuild, "run_subprocess", Mock(side_effect=AssertionError()))
    with pytest.raises(policy.TransferBlocked):
        rebuild.restore_dump(
            pg_restore_bin="pg_restore",
            dump_dir=tmp_path,
            nas_db_url="never",
            restore_jobs=1,
            verbose=False,
        )
    rebuild.run_subprocess.assert_not_called()
