"""Offline security regressions. Never use local credentials or real replication."""
import ast
import json
import logging
import os
from pathlib import Path
import sys
import tomllib
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pandas as pd
import pytest

from alphahome.common.planning.extended_batch_planner import StockListSource
from alphahome.common.task_system import task_factory
from alphahome.fetchers.sources.tinysoft.tinysoft_api import TinySoftAPI, TinySoftAPIError
from alphahome.fetchers.sources.tinysoft.tinysoft_opi_api import TinySoftOPIAPI
from alphahome.fetchers.sources.tushare.tushare_api import TushareAPI
from alphahome.gui.handlers import storage_settings_handler as storage
from alphahome.pit.issuer_income_evidence import attribution_sql
from alphahome.pit.pit_financial_indicators_manager import PITFinancialIndicatorsManager
from scripts.database import alphadb_nas_logical_sync as sync
from scripts.database import alphadb_nas_parallel_rebuild as rebuild
from scripts.database import alphadb_nas_recover_sync as retired


ROOT = Path(__file__).resolve().parents[2]
SECRET = "test-only-private-value"
DSN = f"postgresql://privateuser:{SECRET}%3A%5C@source.invalid:5432/alpha?sslmode=require"


def test_lock_excludes_affected_pillow():
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    assert "pillow" not in {p["name"].lower() for p in lock["package"]}


@pytest.mark.asyncio
async def test_task_auth_not_logged(monkeypatch, caplog):
    class Task:
        def __init__(self, api_token, tinysoft_config, **kwargs):
            assert api_token == tinysoft_config["password"] == SECRET

    factory = task_factory.UnifiedTaskFactory
    monkeypatch.setattr(factory, "_initialized", True)
    monkeypatch.setattr(factory, "_db_manager", None)
    monkeypatch.setattr(factory, "_task_registry", {"offline": Task})
    monkeypatch.setattr(task_factory, "get_task_config", lambda _: {"token": SECRET})
    monkeypatch.setattr(task_factory, "get_tushare_token", lambda: SECRET)
    monkeypatch.setattr(task_factory, "get_tinysoft_config", lambda: {"password": SECRET})
    caplog.set_level(logging.DEBUG)
    await factory.create_task_instance("offline")
    monkeypatch.setattr(factory, "_initialized", False)
    monkeypatch.setattr(factory, "_create_db_manager", Mock(side_effect=RuntimeError(DSN)))
    with pytest.raises(ConnectionError) as error:
        await factory.initialize(DSN)
    assert SECRET not in caplog.text + str(error.value)


@pytest.mark.asyncio
async def test_stock_source_binds_and_fails_closed():
    with pytest.raises(ValueError):
        StockListSource.create(filters={"not_a_column": 1})
    db = SimpleNamespace(fetch=AsyncMock(return_value=[]))
    value = "O'Reilly"
    assert await StockListSource.create(db, filters={"market": value})() == []
    sql, param = db.fetch.await_args.args
    assert "market = $1" in sql and value not in sql and param == value
    db.fetch.side_effect = RuntimeError(SECRET)
    with pytest.raises(RuntimeError, match="database query failed"):
        await StockListSource.create(db)()
    with pytest.raises(RuntimeError, match="database or API"):
        await StockListSource.create()()
    api = SimpleNamespace(query=AsyncMock(return_value=pd.DataFrame([{"ts_code": "sample"}])))
    assert await StockListSource.create(db, api, {"market": "A"})() == [{"ts_code": "sample"}]
    assert api.query.await_args.kwargs["market"] == "A"


def test_tushare_https_and_nested_redaction():
    api = TushareAPI(token=SECRET)
    session = Mock()
    payload = {"token": SECRET, "params": [{"session_key": SECRET, "Authorization": SECRET}]}
    assert SECRET not in repr(api._redact_payload(payload))
    api._post(session, payload)
    session.post.assert_called_once_with("https://api.tushare.pro", json=payload, allow_redirects=False)
    api.http_url = "http://example.invalid"
    with pytest.raises(ValueError):
        api._post(session, payload)
    assert session.post.call_count == 1 and payload["token"] == SECRET


@pytest.mark.asyncio
async def test_opi_refuses_insecure_transport_and_redacts_errors():
    transport = AsyncMock()
    client = TinySoftOPIAPI(base_url="http://example.invalid", transport=transport)
    with pytest.raises(TinySoftAPIError, match="HTTPS"):
        await client._request_json("/test", {})
    transport.assert_not_called()
    with pytest.raises(TinySoftAPIError) as error:
        client._maybe_raise_payload_error({"code": SECRET, "message": SECRET})
    assert SECRET not in str(error.value)


@pytest.mark.parametrize("api", [TinySoftAPI, TinySoftOPIAPI])
def test_market_query_rejects_unregistered_expressions(api):
    kwargs = dict(stocks=["SH600000"], cycle="1m", fields=["date", "close"],
                  begin_time="20260101", end_time="20260102")
    assert 'datetimetostr(["date"])' in api._build_markettable_panel_tsl(**kwargs)
    for change in (dict(stocks=["x'y"]), dict(cycle="other()"), dict(fields=["other()"]),
                   dict(fields=['["name"] as "other"'])):
        with pytest.raises(ValueError):
            api._build_markettable_panel_tsl(**{**kwargs, **change})


def test_tinysoft_registered_field_compatibility():
    fields = set()
    for path in (ROOT / "alphahome/fetchers/tasks").rglob("tinysoft*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8-sig"))):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Dict):
                if any(getattr(t, "id", "") == "field_mapping" for t in node.targets):
                    fields.update(k.value for k in node.value.keys
                                  if isinstance(k, ast.Constant) and isinstance(k.value, str))
    assert fields
    for field in fields | {"占净值比例(%)"}:
        assert TinySoftAPI._format_infotable_select_field(field)
    clause = '["截止日"]>=20260201 and ["截止日"]<=20260228'
    assert TinySoftAPI._where_part(clause) == " where " + clause
    for bad in ['["截止日"]>=20260230', clause + ";", '["其他"]>=20260201']:
        with pytest.raises(ValueError):
            TinySoftAPI._where_part(bad)


def test_gui_url_roundtrip_and_failure(monkeypatch):
    values = dict(db_host="::1", db_port="5432", db_user="a@b", db_password="密@:/#?%",
                  db_name="a/b")
    widgets = {k: Mock() for k in values}
    for key, value in values.items():
        widgets[key].get.return_value = value
    url = storage.get_settings_from_ui(widgets)["database"]["url"]
    assert values["db_password"] not in url
    storage._populate_db_fields_from_url(widgets, url)
    for key, value in values.items():
        widgets[key].insert.assert_called_once_with(0, value)
    warn = Mock()
    monkeypatch.setattr(storage.messagebox, "showwarning", warn)
    storage._populate_db_fields_from_url(widgets, DSN.replace("5432", "bad"))
    warn.assert_called_once()
    assert SECRET not in str(warn.call_args)
    widgets["db_port"].get.return_value = "65536"
    with pytest.raises(ValueError):
        storage.get_settings_from_ui(widgets)


def test_pit_parameters():
    manager = PITFinancialIndicatorsManager()
    manager.context = MagicMock()
    manager.context.db_manager.execute_sync.return_value = 0
    manager._remove_forecast_indicator_rows()
    stmt, params = manager.context.db_manager.execute_sync.call_args.args
    assert "ANY(%s)" in stmt and params == (list(manager.FORECAST_INDICATOR_SOURCES),)
    with pytest.raises(ValueError):
        manager._generate_create_table_sql("other", manager.table_name)
    with pytest.raises(ValueError):
        attribution_sql("source", "unregistered")


def test_nas_status_and_dry_run_do_not_write_or_disclose(tmp_path, monkeypatch, capsys, caplog):
    path = tmp_path / "state.json"
    monkeypatch.setattr(sync, "STATE_FILE", path)
    original = json.dumps({"replication_password": SECRET, "slot_name": "custom"})
    path.write_text(original, encoding="utf-8")
    for argv in (["status"], ["bootstrap", "--dry-run"], ["sync-now", "--dry-run"]):
        state = sync.build_state(sync.build_parser().parse_args(argv))
        assert state.slot_name == "custom" and path.read_text(encoding="utf-8") == original
    for name, value in dict(fetchval=1, fetchone=None, can_reach=False,
                            resolve_publisher_host="local", missing_primary_key_tables=[],
                            slot_lag_bytes=0).items():
        monkeypatch.setattr(sync, name, Mock(return_value=value))
    sync.print_status(None, None, state, DSN + "&privatequery=1", DSN, publisher_port=5432)
    caplog.set_level(logging.INFO)
    sync.exec_sql(None, SECRET, [SECRET], dry_run=True)
    output = capsys.readouterr().out + repr(state) + caplog.text
    assert "custom" in output
    assert all(x not in output for x in [SECRET, "privateuser", "privatequery", "postgresql://"])


def test_nas_protected_state_roundtrip(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    monkeypatch.setattr(sync, "STATE_FILE", path)
    state = sync.SyncState(replication_password=SECRET)
    sync.save_state(state)
    if os.name == "nt":
        assert SECRET not in path.read_text(encoding="utf-8")
        assert "replication_password_dpapi" in json.loads(path.read_bytes())
    else:
        assert path.stat().st_mode & 0o077 == 0
    assert sync.load_state() == state


@pytest.mark.parametrize("rc", [0, 1])
def test_pg_tools_private_credentials_and_cleanup(monkeypatch, tmp_path, rc):
    files = []
    monkeypatch.setenv("NASPG_URL", DSN)
    monkeypatch.setenv("PGPASSWORD", SECRET)

    def run(cmd, *, check, env=None, **kwargs):
        if "--list" in cmd:
            assert env is None and "--dbname" not in cmd
            return SimpleNamespace(returncode=0, stdout=b"1; 1259 12 TABLE DATA public example owner\n")
        assert env["PGSSLMODE"] == "require" and env["PGDATABASE"] == "alpha"
        assert SECRET not in repr((cmd, env)) and DSN not in cmd
        assert cmd[cmd.index("--dbname") + 1] == "alpha"
        path = Path(env["PGPASSFILE"])
        files.append(path)
        assert path.read_text(encoding="utf-8") == "*:*:*:*:" + SECRET + "\\:\\\\\n"
        return SimpleNamespace(returncode=rc)

    monkeypatch.setattr(rebuild.subprocess, "run", run)
    kwargs = dict(pg_restore_bin="pg_restore", nas_db_url=DSN, dump_dir=tmp_path,
                  restore_jobs=2, verbose=False)
    if rc:
        with pytest.raises(RuntimeError):
            rebuild.restore_dump(**kwargs)
    else:
        rebuild.restore_dump(**kwargs)
    assert files and not files[0].exists()


def test_dump_metadata_and_child_arguments(tmp_path, monkeypatch):
    monkeypatch.setattr(rebuild.sync, "check_legacy_source", Mock(return_value=None))
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        "custom", "0/1", "snapshot", "pgoutput")
    monkeypatch.setattr(rebuild, "open_connection", Mock(return_value=connection))
    def mock_dump(*args, **kwargs):
        (tmp_path / "dump").mkdir(exist_ok=True)
        (tmp_path / "dump" / "toc.dat").write_bytes(b"PGDMP")
    run = Mock(side_effect=mock_dump)
    monkeypatch.setattr(rebuild, "run_subprocess", run)
    rebuild.create_slot_and_dump(local_url=DSN, slot_name="custom", dump_dir=tmp_path / "dump",
                                 dump_jobs=2, compress_level=0, pg_dump_bin="pg_dump", verbose=True)
    assert SECRET not in repr(run.call_args.args)
    meta = rebuild.read_meta(tmp_path / "dump")
    assert "local_url" not in meta and SECRET not in repr(meta)
    assert meta["source_id"] == rebuild.source_id(DSN.replace(SECRET, "changed"))
    rebuild.run_logical_sync(publisher_host="localhost", slot_name="custom",
                             subscription_name="sub1", proxy_port=0,
                             refresh_materialized_views=False, verbose=True)
    for call in run.call_args_list[1:]:
        args = sync.build_parser().parse_args(call.args[0][2:])
        assert args.slot_name == "custom" and args.subscription_name == "sub1" and args.verbose


def test_recovery_and_invalid_names_fail_before_io(monkeypatch):
    connect = Mock(side_effect=AssertionError("must not connect"))
    monkeypatch.setattr(rebuild, "local_database_url", connect)
    monkeypatch.setattr(sys, "argv", ["rebuild", "--slot-name", "wrong name"])
    with pytest.raises(ValueError):
        rebuild.main()
    assert retired.main() != 0
    connect.assert_not_called()


def test_reuse_preflight_and_cleanup_protect_unrelated_files(monkeypatch, tmp_path):
    monkeypatch.setattr(rebuild.sync, "check_legacy_source", Mock(return_value=None))
    drop = Mock(side_effect=AssertionError("must not drop"))
    monkeypatch.setattr(rebuild, "drop_subscription_if_exists", drop)
    monkeypatch.setattr(rebuild, "local_database_url", lambda: DSN)
    monkeypatch.setattr(rebuild, "nas_database_url", lambda: DSN.replace("source", "dest"))
    monkeypatch.setattr(rebuild, "can_reach", lambda *_: True)
    monkeypatch.setattr(rebuild, "resolve_publisher_host", lambda *_: "localhost")
    monkeypatch.setattr(rebuild, "find_pg_binary", lambda name: name)
    monkeypatch.setattr(sys, "argv", ["rebuild", "--reuse-dump", "--dump-dir", str(tmp_path)])
    rebuild.write_meta(tmp_path, {"local_url": DSN, "slot_name": rebuild.DEFAULT_SLOT})
    (tmp_path / "toc.dat").touch()
    with pytest.raises(ValueError):
        rebuild.main()
    drop.assert_not_called()
    unrelated = tmp_path / "keep.txt"
    unrelated.touch()
    with pytest.raises(RuntimeError):
        rebuild.maybe_cleanup_dump(tmp_path, True)
    assert unrelated.exists()


def test_replication_names_and_hba():
    for name in ["invalid name", "x" * 64, "mixedCase", "bad\n"]:
        with pytest.raises(ValueError):
            rebuild.validate_names(name)
    with pytest.raises(ValueError):
        sync.local_replication_hba_lines("127.0.0.1", "bad\nname", "role")
    assert "::1/128" in sync.local_replication_hba_lines("::1", "alpha", "role")[0]
    with pytest.raises(ValueError):
        rebuild.pg_options(DSN + "&host=another.invalid")


@pytest.mark.parametrize(
    "message,expected",
    [
        ('invalid LC_COLLATE locale name: "zh_CN.UTF-8"', True),
        ('invalid LC_CTYPE locale name: "en_US.UTF-8"', True),
        ("invalid locale name: \"nonexistent\"", True),
        ("invalid ICU locale: \"bad\"", True),
        ("could not open collator for locale \"zh_CN\"", True),
        ("new collation (C) is incompatible with the collation of the template database", True),
        ("locale provider icu not supported on this platform", True),
        ('"INVALID_ENCODING_XYZ" is not a valid encoding name', False),
        ("permission denied to create database", False),
        ('database "foo" does not exist', False),
    ],
)
def test_nas_locale_compat_error_classification(message, expected):
    import psycopg2

    assert rebuild.is_locale_compat_error(psycopg2.Error(message)) is expected


def test_build_slot_name_and_dump_verification(tmp_path, monkeypatch):
    base = "a" * 63
    build = rebuild.make_build_slot_name(base)
    assert build != base and len(build) <= 63
    rebuild.validate_names(build)

    dump = tmp_path / "dump"
    dump.mkdir()
    (dump / "toc.dat").touch()
    rebuild.write_meta(
        dump,
        {
            "source_id": rebuild.source_id(DSN),
            "slot_name": "other_slot",
            "consistent_point": "0/1",
        },
    )
    with pytest.raises(ValueError, match="不匹配"):
        rebuild.verify_dump_matches_slot(DSN, dump, "expected_slot")

def test_build_lost_directory_race_cannot_erase_winner(monkeypatch, tmp_path):
    monkeypatch.setattr(rebuild.sync, "check_legacy_source", Mock(return_value=None))
    dest = tmp_path / "shared"
    original_mkdir = type(dest).mkdir
    def concurrent_mkdir(path, *args, **kwargs):
        if path == dest and not path.exists():
            original_mkdir(path)
            (path / "winner").write_bytes(b"keep")
        return original_mkdir(path, *args, **kwargs)
    monkeypatch.setattr(type(dest), "mkdir", concurrent_mkdir)
    conn = MagicMock()
    def lose(*_):
        dest.mkdir(exist_ok=True)
        raise RuntimeError("duplicate slot")
    conn.cursor.return_value.__enter__.return_value.execute.side_effect = lose
    monkeypatch.setattr(rebuild, "open_connection", Mock(return_value=conn))
    with pytest.raises((FileExistsError, RuntimeError)):
        rebuild.create_slot_and_dump(local_url=DSN, slot_name="custom", dump_dir=dest,
                                     dump_jobs=1, compress_level=0, pg_dump_bin="unused", verbose=False)
    assert (dest / "winner").read_bytes() == b"keep"
