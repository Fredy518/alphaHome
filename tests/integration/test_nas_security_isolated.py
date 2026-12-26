"""Opt-in PostgreSQL 17 smoke test. Uses two disposable loopback clusters only."""

import os
import json
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote

import pytest

from scripts.database import alphadb_nas_logical_sync as sync
from scripts.database import alphadb_nas_parallel_rebuild as rebuild


@contextmanager
def temporary_pg(path, monkeypatch):
    path.mkdir()
    data = path / "db"
    password = secrets.token_urlsafe(24) + ":\\@"
    pw = path / "pw"
    with os.fdopen(
        os.open(pw, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="ascii"
    ) as stream:
        stream.write(password + "\n")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {
        key: os.environ[key]
        for key in (
            "PATH",
            "SYSTEMROOT",
            "WINDIR",
            "TEMP",
            "TMP",
            "HOME",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "LANG",
            "LC_ALL",
            "LD_LIBRARY_PATH",
        )
        if key in os.environ
    }

    def run(cmd, *args, script=None):
        result = subprocess.run(
            [shutil.which(cmd), *args],
            cwd=path,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL if script is None else None,
            input=script,
            timeout=60,
        )
        if result.returncode:
            raise RuntimeError(cmd + " failed: " + str(result.returncode))

    run(
        "initdb",
        "-D",
        str(data),
        "-U",
        "test_admin",
        "--pwfile=" + str(pw),
        "-A",
        "scram-sha-256",
        "--no-sync",
        "--locale=C",
        "-E",
        "UTF8",
    )
    pw.unlink()
    # Bootstrap offline, before enabling TCP. All client connections use the test guard.
    run(
        "postgres",
        "--single",
        "-D",
        str(data),
        "template1",
        script=b"CREATE DATABASE alphahome_test_admin;\n",
    )
    assert port != 5432
    run(
        "pg_ctl",
        "-D",
        str(data),
        "-l",
        str(path / "pg.log"),
        "-o",
        f"-h 127.0.0.1 -p {port} -c wal_level=logical",
        "-w",
        "start",
    )
    try:
        admin = f"postgresql://test_admin:{quote(password, safe='')}@127.0.0.1:{port}/alphahome_test_admin"
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", admin)
        with rebuild.connection_scope(admin) as conn, conn.cursor() as cur:
            cur.execute("SHOW data_directory")
            assert Path(cur.fetchone()[0]).resolve() == data.resolve()
            cur.execute("CREATE DATABASE alphahome_test_replica")
        yield admin, rebuild.replace_database_in_url(admin, "alphahome_test_replica")
    finally:
        run("pg_ctl", "-D", str(data), "-m", "fast", "-w", "stop")


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in loopback PostgreSQL test"
)
def test_snapshot_restore_and_replication(monkeypatch):
    for executable in ("initdb", "postgres", "pg_ctl", "pg_dump", "pg_restore"):
        assert shutil.which(executable), f"{executable} is required"
    with (
        tempfile.TemporaryDirectory(prefix="alphahome-test-") as folder,
        temporary_pg(Path(folder) / "src", monkeypatch) as (_, src),
        temporary_pg(Path(folder) / "dst", monkeypatch) as (da, dst),
    ):
        target_cluster = rebuild.cluster_id(da)
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        assert rebuild.cluster_id(src) != target_cluster
        with rebuild.connection_scope(src) as conn, conn.cursor() as cur:
            cur.execute("create table sample(id int primary key, note text)")
            cur.execute("insert into sample values(1,%s)", ("O'Reilly",))
        dump = Path(folder) / "dump"
        meta = rebuild.create_slot_and_dump(
            local_url=src,
            dump_dir=dump,
            slot_name="stage2_slot",
            dump_jobs=2,
            compress_level=0,
            pg_dump_bin=shutil.which("pg_dump"),
            verbose=False,
        )
        assert "postgresql" not in (dump / rebuild.META_FILE).read_text()
        rebuild.ensure_reuse_slot_exists(src, "stage2_slot", meta["consistent_point"])
        with pytest.raises(RuntimeError, match="不一致"):
            rebuild.ensure_reuse_slot_exists(src, "stage2_slot", "0/1")

        settings = rebuild.get_database_settings(src)
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
        rebuild.recreate_nas_database(da, "alphahome_test_replica", settings)
        rebuild.restore_dump(
            pg_restore_bin=shutil.which("pg_restore"),
            nas_db_url=dst,
            dump_dir=dump,
            restore_jobs=2,
            verbose=False,
        )
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
            cur.execute("select * from sample")
            assert cur.fetchall() == [(1, "O'Reilly")]
        state = sync.SyncState(
            publication_name="stage2_pub",
            subscription_name="stage2_sub",
            slot_name="stage2_slot",
            replication_user="test_admin",
            replication_password=rebuild.pg_options(src)["password"],
        )
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        with rebuild.connection_scope(src) as conn:
            sync.ensure_publication(conn, state.publication_name, dry_run=False)
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with rebuild.connection_scope(dst) as conn:
            sync.ensure_subscription(
                conn,
                state=state,
                publication_conninfo=sync.make_publisher_conninfo(
                    "127.0.0.1", src, state
                ),
                publication_name=state.publication_name,
                dry_run=False,
            )
            sync.enable_subscription(conn, state.subscription_name, dry_run=False)
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        with rebuild.connection_scope(src) as conn, conn.cursor() as cur:
            cur.execute("insert into sample values (2,'delta')")
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
            for i in range(30):
                cur.execute("select * from sample order by id")
                if cur.fetchall() == [(1, "O'Reilly"), (2, "delta")]:
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("replication timeout")
        rebuild.drop_subscription_if_exists(dst, state.subscription_name)
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        rebuild.ensure_slot_absent(src, state.slot_name)
        rebuild.maybe_cleanup_dump(dump, True)
        assert not dump.exists()


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in loopback PostgreSQL test"
)
def test_recreate_nas_database_probes_before_drop_and_handles_locale_fallback(
    monkeypatch,
):
    import psycopg2

    with (
        tempfile.TemporaryDirectory(prefix="alphahome-probe-") as folder,
        temporary_pg(Path(folder) / "dst", monkeypatch) as (da, dst),
    ):
        def seed_sentinel():
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
            with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
                cur.execute("CREATE TABLE IF NOT EXISTS public.sentinel(val text)")
                cur.execute("TRUNCATE public.sentinel")
                cur.execute("INSERT INTO public.sentinel VALUES ('preserve-me')")

        def read_sentinel():
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
            with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
                cur.execute("SELECT to_regclass('public.sentinel')")
                if cur.fetchone()[0] is None:
                    return None
                cur.execute("SELECT val FROM public.sentinel")
                return cur.fetchall()

        def probe_dbs_left():
            monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
            with rebuild.connection_scope(da) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT datname FROM pg_database WHERE datname LIKE 'alphahome_rebuild_probe_%'"
                )
                return cur.fetchall()

        # 1) Non-locale DB-creation error (invalid encoding) preserves target DB intact
        seed_sentinel()
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
        with pytest.raises(psycopg2.Error):
            rebuild.recreate_nas_database(
                da,
                "alphahome_test_replica",
                {
                    "encoding": "INVALID_ENCODING_XYZ",
                    "datcollate": "C",
                    "datctype": "C",
                    "datlocprovider": "c",
                    "datlocale": None,
                },
            )
        assert read_sentinel() == [("preserve-me",)]
        assert probe_dbs_left() == []

        # 2) Incompatible locale error where fallback is disabled preserves target DB intact
        seed_sentinel()
        with monkeypatch.context() as mp:
            mp.setattr(rebuild, "is_locale_compat_error", lambda _exc: False)
            mp.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
            with pytest.raises(psycopg2.Error):
                rebuild.recreate_nas_database(
                    da,
                    "alphahome_test_replica",
                    {
                        "encoding": "UTF8",
                        "datcollate": "nonexistent_locale_zz_ZZ.UTF-8",
                        "datctype": "nonexistent_locale_zz_ZZ.UTF-8",
                        "datlocprovider": "c",
                        "datlocale": None,
                    },
                )
        assert read_sentinel() == [("preserve-me",)]
        assert probe_dbs_left() == []

        # 3) Incompatible locale falls back cleanly and recreates fresh target DB
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
        rebuild.recreate_nas_database(
            da,
            "alphahome_test_replica",
            {
                "encoding": "UTF8",
                "datcollate": "nonexistent_locale_zz_ZZ.UTF-8",
                "datctype": "nonexistent_locale_zz_ZZ.UTF-8",
                "datlocprovider": "c",
                "datlocale": None,
            },
        )
        assert read_sentinel() is None
        assert probe_dbs_left() == []


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in loopback PostgreSQL test"
)
def test_main_probe_failure_preserves_target_subscription_and_slot(monkeypatch):
    import sys
    import psycopg2

    with (
        tempfile.TemporaryDirectory(prefix="alphahome-main-probe-") as folder,
        temporary_pg(Path(folder) / "src", monkeypatch) as (_, src),
        temporary_pg(Path(folder) / "dst", monkeypatch) as (da, dst),
    ):
        dump_dir = Path(folder) / "should_not_exist_dump"
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        src_db = rebuild.pg_options(src)["dbname"]
        with rebuild.connection_scope(src) as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE public.keep_src(id int primary key, val text)")
            cur.execute("INSERT INTO public.keep_src VALUES (1, 'src-ok')")
            cur.execute(
                "SELECT pg_create_logical_replication_slot('precheck_slot', 'pgoutput')"
            )
        state = sync.SyncState(
            publication_name="precheck_pub",
            subscription_name="precheck_sub",
            slot_name="precheck_slot",
            replication_user="test_admin",
            replication_password=rebuild.pg_options(src)["password"],
        )
        with rebuild.connection_scope(src) as conn:
            sync.ensure_publication(conn, state.publication_name, dry_run=False)

        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE public.keep_src(id int primary key, val text)")
            cur.execute("INSERT INTO public.keep_src VALUES (1, 'keep-me')")
        with rebuild.connection_scope(dst) as conn:
            sync.ensure_subscription(
                conn,
                state=state,
                publication_conninfo=sync.make_publisher_conninfo("127.0.0.1", src, state),
                publication_name=state.publication_name,
                dry_run=False,
            )
            sync.enable_subscription(conn, state.subscription_name, dry_run=False)

        monkeypatch.setattr(rebuild, "local_database_url", lambda: src)
        monkeypatch.setattr(rebuild, "nas_database_url", lambda: dst)
        monkeypatch.setattr(
            rebuild,
            "get_database_settings",
            lambda _dsn: {
                "encoding": "INVALID_ENCODING_XYZ",
                "datcollate": "C",
                "datctype": "C",
                "datlocprovider": "c",
                "datlocale": None,
            },
        )
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "rebuild",
                "--publisher-host",
                "127.0.0.1",
                "--slot-name",
                "precheck_slot",
                "--subscription-name",
                "precheck_sub",
                "--dump-dir",
                str(dump_dir),
            ],
        )

        # Allow db_safety guard across both disposable loopback clusters for main()
        import db_safety

        allowed = {
            db_safety.test_target(src),
            db_safety.test_target(dst),
            db_safety.test_target(da),
            (db_safety.test_target(dst)[0], db_safety.test_target(dst)[1], "postgres"),
        }
        orig_connect = psycopg2.connect

        def multi_guard(dsn="", **kwargs):
            from psycopg2.extensions import parse_dsn

            params = parse_dsn(dsn or "")
            params.update(
                {k: v for k, v in kwargs.items() if k in {"host", "port", "dbname", "database"}}
            )
            actual = (
                params.get("host"),
                int(params.get("port", 0)),
                params.get("database", params.get("dbname")),
            )
            assert actual in allowed, f"unexpected target {actual}"
            if actual[2] == "postgres":
                orig_assert = db_safety.assert_connection_allowed
                db_safety.assert_connection_allowed = lambda *_a, **_kw: None
                try:
                    return orig_connect(dsn, **kwargs)
                finally:
                    db_safety.assert_connection_allowed = orig_assert
            target_url = src if actual == db_safety.test_target(src) else (dst if actual == db_safety.test_target(dst) else da)
            prev = os.environ.get("ALPHAHOME_TEST_DATABASE_URL")
            os.environ["ALPHAHOME_TEST_DATABASE_URL"] = target_url
            try:
                return orig_connect(dsn, **kwargs)
            finally:
                if prev is None:
                    os.environ.pop("ALPHAHOME_TEST_DATABASE_URL", None)
                else:
                    os.environ["ALPHAHOME_TEST_DATABASE_URL"] = prev

        # Wait for initial sync so live replication is active
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
            for _ in range(30):
                cur.execute("SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'")
                if cur.fetchone()[0] == 0:
                    break
                time.sleep(0.2)

        # Spy on destructive helpers to assert main() never invokes them when probe fails
        monkeypatch.setattr(
            rebuild,
            "drop_subscription_if_exists",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not drop subscription")),
        )
        monkeypatch.setattr(
            rebuild,
            "ensure_slot_absent",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not drop slot")),
        )
        monkeypatch.setattr(
            rebuild,
            "create_slot_and_dump",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not create slot or dump")),
        )
        monkeypatch.setattr(
            rebuild,
            "recreate_nas_database",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not recreate target db")),
        )

        monkeypatch.setattr(psycopg2, "connect", multi_guard)
        with pytest.raises(psycopg2.Error) as caught:
            rebuild.main()
        assert caught.value.pgcode in {"42704", "22023"}
        assert "INVALID_ENCODING_XYZ" in str(caught.value)

        # Verify: dump dir absent, target data intact, subscription/slot identity & binding intact, 0 probe DBs
        assert not dump_dir.exists()
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with orig_connect(dst) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT val FROM public.keep_src WHERE id=1")
                assert cur.fetchall() == [("keep-me",)]
                cur.execute(
                    "SELECT subname, subslotname, subenabled FROM pg_subscription WHERE subname='precheck_sub'"
                )
                assert cur.fetchall() == [("precheck_sub", "precheck_slot", True)]
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
        with orig_connect(da) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT datname FROM pg_database WHERE datname LIKE 'alphahome_rebuild_probe_%'"
                )
                assert cur.fetchall() == []
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        with orig_connect(src) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slot_name, plugin, database, wal_status FROM pg_replication_slots WHERE slot_name='precheck_slot'"
                )
                slot_row = cur.fetchone()
                assert slot_row[:3] == ("precheck_slot", "pgoutput", src_db)
                assert slot_row[3] != "lost"
                # Insert a NEW record after probe failure and verify live replication still works
                cur.execute("INSERT INTO public.keep_src VALUES (2, 'after-probe-fail')")

        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with orig_connect(dst) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                for _ in range(30):
                    cur.execute("SELECT id, val FROM public.keep_src ORDER BY id")
                    rows = cur.fetchall()
                    if rows == [(1, "keep-me"), (2, "after-probe-fail")]:
                        break
                    time.sleep(0.2)
                else:
                    raise AssertionError(f"replication stopped after probe failure: {rows}")


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in loopback PostgreSQL test"
)
def test_main_probe_ok_export_failure_preserves_live_replication_and_cleans_build_slot(
    monkeypatch,
):
    import sys
    import psycopg2

    with (
        tempfile.TemporaryDirectory(prefix="alphahome-export-fail-") as folder,
        temporary_pg(Path(folder) / "src", monkeypatch) as (_, src),
        temporary_pg(Path(folder) / "dst", monkeypatch) as (da, dst),
    ):
        dump_dir = Path(folder) / "partial_dump"
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        src_db = rebuild.pg_options(src)["dbname"]
        with rebuild.connection_scope(src) as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE public.keep_src(id int primary key, val text)")
            cur.execute("INSERT INTO public.keep_src VALUES (1, 'src-ok')")
            cur.execute(
                "SELECT pg_create_logical_replication_slot('export_slot', 'pgoutput')"
            )
        state = sync.SyncState(
            publication_name="export_pub",
            subscription_name="export_sub",
            slot_name="export_slot",
            replication_user="test_admin",
            replication_password=rebuild.pg_options(src)["password"],
        )
        with rebuild.connection_scope(src) as conn:
            sync.ensure_publication(conn, state.publication_name, dry_run=False)

        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with rebuild.connection_scope(dst) as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE public.keep_src(id int primary key, val text)")
            cur.execute("INSERT INTO public.keep_src VALUES (1, 'keep-me')")
        with rebuild.connection_scope(dst) as conn:
            sync.ensure_subscription(
                conn,
                state=state,
                publication_conninfo=sync.make_publisher_conninfo("127.0.0.1", src, state),
                publication_name=state.publication_name,
                dry_run=False,
            )
            sync.enable_subscription(conn, state.subscription_name, dry_run=False)
            with conn.cursor() as cur:
                for _ in range(30):
                    cur.execute("SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'")
                    if cur.fetchone()[0] == 0:
                        break
                    time.sleep(0.2)

        monkeypatch.setattr(rebuild, "local_database_url", lambda: src)
        monkeypatch.setattr(rebuild, "nas_database_url", lambda: dst)
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "rebuild",
                "--publisher-host",
                "127.0.0.1",
                "--slot-name",
                "export_slot",
                "--subscription-name",
                "export_sub",
                "--dump-dir",
                str(dump_dir),
            ],
        )

        import db_safety

        allowed = {
            db_safety.test_target(src),
            db_safety.test_target(dst),
            db_safety.test_target(da),
            (db_safety.test_target(dst)[0], db_safety.test_target(dst)[1], "postgres"),
        }
        orig_connect = psycopg2.connect

        def multi_guard(dsn="", **kwargs):
            from psycopg2.extensions import parse_dsn

            params = parse_dsn(dsn or "")
            params.update(
                {k: v for k, v in kwargs.items() if k in {"host", "port", "dbname", "database"}}
            )
            actual = (
                params.get("host"),
                int(params.get("port", 0)),
                params.get("database", params.get("dbname")),
            )
            assert actual in allowed, f"unexpected target {actual}"
            if actual[2] == "postgres":
                orig_assert = db_safety.assert_connection_allowed
                db_safety.assert_connection_allowed = lambda *_a, **_kw: None
                try:
                    return orig_connect(dsn, **kwargs)
                finally:
                    db_safety.assert_connection_allowed = orig_assert
            target_url = src if actual == db_safety.test_target(src) else (dst if actual == db_safety.test_target(dst) else da)
            prev = os.environ.get("ALPHAHOME_TEST_DATABASE_URL")
            os.environ["ALPHAHOME_TEST_DATABASE_URL"] = target_url
            try:
                return orig_connect(dsn, **kwargs)
            finally:
                if prev is None:
                    os.environ.pop("ALPHAHOME_TEST_DATABASE_URL", None)
                else:
                    os.environ["ALPHAHOME_TEST_DATABASE_URL"] = prev

        # Fail pg_dump AFTER the independent build slot was created on src
        def failing_dump(cmd, *, label, dsn=None):
            dump_dir.mkdir(parents=True, exist_ok=True)
            (dump_dir / "partial.dat").write_bytes(b"incomplete")
            raise RuntimeError("injected pg_dump failure")

        monkeypatch.setattr(rebuild, "run_subprocess", failing_dump)
        monkeypatch.setattr(
            rebuild,
            "drop_subscription_if_exists",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not drop subscription")),
        )
        monkeypatch.setattr(
            rebuild,
            "recreate_nas_database",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not recreate target db")),
        )
        monkeypatch.setattr(psycopg2, "connect", multi_guard)

        with pytest.raises(RuntimeError, match="injected pg_dump failure"):
            rebuild.main()

        # Partial dump and temporary build slot cleaned up; old slot & subscription intact
        assert not dump_dir.exists()
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", da)
        with orig_connect(da) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT datname FROM pg_database WHERE datname LIKE 'alphahome_rebuild_probe_%'"
                )
                assert cur.fetchall() == []
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", src)
        with orig_connect(src) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slot_name, plugin, database, wal_status FROM pg_replication_slots ORDER BY slot_name"
                )
                slots = cur.fetchall()
                assert len(slots) == 1
                assert slots[0][:3] == ("export_slot", "pgoutput", src_db)
                assert slots[0][3] != "lost"
                cur.execute("INSERT INTO public.keep_src VALUES (2, 'after-dump-fail')")

        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", dst)
        with orig_connect(dst) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT subname, subslotname, subenabled FROM pg_subscription WHERE subname='export_sub'"
                )
                assert cur.fetchall() == [("export_sub", "export_slot", True)]
                for _ in range(30):
                    cur.execute("SELECT id, val FROM public.keep_src ORDER BY id")
                    rows = cur.fetchall()
                    if rows == [(1, "keep-me"), (2, "after-dump-fail")]:
                        break
                    time.sleep(0.2)
                else:
                    raise AssertionError(f"replication stopped after dump failure: {rows}")

@pytest.mark.skipif(os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in loopback PostgreSQL")
def test_rebuild_main_staged_cutover_reuse_and_ownership(monkeypatch):
    """Real dumps, restores, subscriptions and WAL on two disposable clusters."""
    import sys
    import psycopg2
    import db_safety
    from psycopg2.extensions import parse_dsn

    with (
        tempfile.TemporaryDirectory(prefix="alphahome-cutover-") as folder,
        temporary_pg(Path(folder) / "src", monkeypatch) as (_, src),
        temporary_pg(Path(folder) / "dst", monkeypatch) as (admin, dst),
    ):
        source, target = db_safety.test_target(src), db_safety.test_target(dst)
        original_connect = psycopg2.connect
        def local_connect(dsn, **kw):
            p = parse_dsn(dsn)
            key = (p["host"], int(p["port"]), p["dbname"])
            assert not kw and not p.get("hostaddr") and not p.get("service")
            assert key == source or (key[:2] == target[:2] and (
                key[2] in ("postgres", target[2]) or key[2].startswith("alphahome_rebuild_")
            ))
            # The regular per-test guard supports a single database. Keep its
            # connection function and allow only the two pinned cluster ports.
            with monkeypatch.context() as guard:
                guard.setattr(db_safety, "assert_connection_allowed", lambda *a, **k: None)
                return original_connect(dsn)
        monkeypatch.setattr(psycopg2, "connect", local_connect)
        monkeypatch.setattr(rebuild, "local_database_url", lambda: src)
        monkeypatch.setattr(rebuild, "nas_database_url", lambda: dst)
        monkeypatch.setattr(sync, "STATE_FILE", Path(folder) / "isolated-state.json")
        def query(url, stmt):
            with rebuild.connection_scope(url) as conn, conn.cursor() as cur:
                cur.execute(stmt)
                return cur.fetchall() if cur.description else []

        def slots():
            return {row[0] for row in query(src, "SELECT slot_name FROM pg_replication_slots")}

        def subscription():
            return query(dst, "SELECT oid,subslotname,subenabled FROM pg_subscription "
                              "WHERE subdbid=(SELECT oid FROM pg_database WHERE datname=current_database())")

        def wait_for_row(url, number):
            for _ in range(100):
                if query(url, f"SELECT id FROM sample WHERE id={number}"):
                    return
                time.sleep(.1)
            pytest.fail("new source row was not replicated")

        def invoke(dump, *extra):
            monkeypatch.setattr(sys, "argv", ["rebuild", "--publisher-host", "127.0.0.1",
                "--dump-dir", str(dump), "--dump-jobs", "2", "--restore-jobs", "2", *extra])
            return rebuild.main()

        query(src, "CREATE TABLE sample(id int primary key)")
        query(src, "INSERT INTO sample VALUES (1)")
        query(dst, "CREATE TABLE sample(id int primary key)")
        query(dst, "INSERT INTO sample VALUES (1), (1000)")
        state = sync.SyncState(
            replication_user="test_admin", replication_password=rebuild.pg_options(src)["password"]
        )
        with rebuild.connection_scope(src) as conn:
            sync.ensure_publication(conn, state.publication_name, dry_run=False)
        query(src, "SELECT pg_create_logical_replication_slot('alphadb_nas_slot','pgoutput')")
        def local_sync(*, slot_name, subscription_name, nas_url, **kwargs):
            state.slot_name = slot_name
            if "state_path" in kwargs:
                kwargs["state_path"].write_text(json.dumps({
                    "slot_name": slot_name, "subscription_name": subscription_name,
                }), encoding="utf-8")
            with rebuild.connection_scope(nas_url) as conn:
                sync.ensure_subscription(
                    conn, state=state, publication_conninfo=sync.make_publisher_conninfo(
                        "127.0.0.1", src, state),
                    publication_name=state.publication_name, dry_run=False,
                )
                sync.enable_subscription(conn, subscription_name, dry_run=False)
                n = query(src, "INSERT INTO sample SELECT max(id)+1 FROM sample RETURNING id")[0][0]
                wait_for_row(nas_url, n)
                if nas_url != dst:
                    sync.disable_subscription(conn, subscription_name, dry_run=False)

        local_sync(slot_name=state.slot_name, subscription_name=state.subscription_name, nas_url=dst)
        real_logical_sync = rebuild.run_logical_sync
        monkeypatch.setattr(rebuild, "run_logical_sync", local_sync)
        old_sub = subscription()
        original = query(dst, "SELECT * FROM sample ORDER BY 1")
        bad = Path(folder) / "reuse"
        rebuild.create_slot_and_dump(local_url=src, dump_dir=bad, slot_name="reuse_slot",
                                     dump_jobs=2, compress_level=0, pg_dump_bin=shutil.which("pg_dump"),
                                     verbose=False)
        part = next(f for f in bad.glob("*.dat") if f.name != "toc.dat")
        payload = part.read_bytes()
        part.unlink()
        for contents in (None, b"X" * len(payload)):
            if contents:
                part.write_bytes(contents)
            with pytest.raises((ValueError, RuntimeError), match="完整|校验"):
                invoke(bad, "--reuse-dump", "--slot-name", "reuse_slot")
            assert subscription() == old_sub
            assert query(dst, "SELECT * FROM sample ORDER BY 1") == original
        part.write_bytes(payload)
        with monkeypatch.context() as mp:
            def fail_restore(**kw):
                assert kw["nas_db_url"] != dst
                raise RuntimeError("injected restore failure")
            mp.setattr(rebuild, "restore_dump", fail_restore)
            with pytest.raises(RuntimeError, match="injected restore failure"):
                invoke(bad, "--reuse-dump", "--slot-name", "reuse_slot")
        assert subscription() == old_sub and slots() == {"alphadb_nas_slot", "reuse_slot"}
        query(src, "INSERT INTO sample VALUES (3)")
        wait_for_row(dst, 3)
        assert invoke(bad, "--reuse-dump", "--slot-name", "reuse_slot") == 0
        assert slots() == {"reuse_slot"}
        assert subscription()[0][1:] == ("reuse_slot", True)
        before = subscription()
        previous_state = sync.STATE_FILE.read_bytes()
        original_rename = rebuild.rename_database
        with monkeypatch.context() as mp:
            def fail_second_rename(cur, name, dest):
                if name.startswith("alphahome_rebuild_stage_"):
                    raise RuntimeError("injected second rename failure")
                original_rename(cur, name, dest)
            mp.setattr(rebuild, "rename_database", fail_second_rename)
            with pytest.raises(RuntimeError, match="injected second rename failure"):
                invoke(Path(folder) / "switch-fail")
        assert subscription() == before and slots() == {"reuse_slot"}
        assert sync.STATE_FILE.read_bytes() == previous_state
        n = query(src, "INSERT INTO sample SELECT max(id)+1 FROM sample RETURNING id")[0][0]
        wait_for_row(dst, n)
        query(src, "SELECT pg_create_logical_replication_slot('unrelated','pgoutput')")
        with pytest.raises(RuntimeError, match="归属|绑定"):
            invoke(Path(folder) / "foreign", "--slot-name", "unrelated")
        assert slots() == {"reuse_slot", "unrelated"}
        query(dst, "CREATE TABLE extra(id int primary key)")
        query(dst, "INSERT INTO extra VALUES (99)")
        original_restore = rebuild.restore_dump
        def reject_late_write(**kwargs):
            original_restore(**kwargs)
            with pytest.raises(psycopg2.OperationalError):
                query(dst, "INSERT INTO extra VALUES (100)")
            with pytest.raises(psycopg2.OperationalError):
                query(dst, "UPDATE extra SET id=101 WHERE id=99")

        def abort_after_clone(**kwargs):
            with pytest.raises(psycopg2.OperationalError):
                query(dst, "DELETE FROM extra")
            raise RuntimeError("simulated post-clone failure")

        with monkeypatch.context() as mp:
            mp.setattr(rebuild, "restore_dump", abort_after_clone)
            with pytest.raises(RuntimeError, match="post-clone"):
                invoke(Path(folder) / "abort-clone", "--preserve-nas-extra-objects")
        assert subscription()[0][2] is True
        assert query(dst, "SELECT id FROM extra") == [(99,)]
        query(dst, "UPDATE extra SET id=99 WHERE id=99")
        for n in range(3):
            with monkeypatch.context() as mp:
                mp.setattr(rebuild, "restore_dump", reject_late_write)
                assert invoke(Path(folder) / f"run{n}", "--preserve-nas-extra-objects") == 0
            assert query(dst, "SELECT id FROM extra") == [(99,)]
            assert query(dst, "SELECT id FROM sample ORDER BY id") == query(src, "SELECT id FROM sample ORDER BY id")
            assert slots() == {subscription()[0][1], "unrelated"}
            assert subscription()[0][2] is True
            assert json.loads(sync.STATE_FILE.read_text())["slot_name"] == subscription()[0][1]
        # Exercise both deployment entry points in process. The test role and
        # its protected state live on these disposable clusters only.
        sync.save_state(state)
        run_process = rebuild.run_subprocess
        steps = []
        def dispatch(cmd, *, label, dsn=None, child_env=None):
            if dsn is not None:
                return run_process(cmd, label=label, dsn=dsn)
            url = child_env["NASPG_URL"]
            path = Path(child_env["ALPHAHOME_REBUILD_STATE"])
            assert path.is_relative_to(Path(folder))
            assert rebuild.pg_options(url)["dbname"].startswith("alphahome_rebuild_stage_")
            assert rebuild.port_from_url(url) == target[1]
            with monkeypatch.context() as mp:
                mp.setattr(sync, "local_database_url", lambda: src)
                mp.setattr(sync, "nas_database_url", lambda: url)
                mp.setattr(sync, "STATE_FILE", path)
                mp.setattr(sync, "REBUILD_STATE", str(path))
                mp.setattr(sync, "MIN_MAX_REPLICATION_SLOTS", 10)
                mp.setattr(sync, "MIN_MAX_WAL_SENDERS", 10)
                opts = sync.build_parser().parse_args(cmd[2:])
                if opts.handler == sync.sync_now:
                    opts.wait_seconds = 60
                    query(src, "INSERT INTO sample SELECT max(id)+1 FROM sample")
                assert opts.handler(opts) == 0
                steps.append(opts.handler.__name__)
        monkeypatch.setattr(rebuild, "run_subprocess", dispatch)
        monkeypatch.setattr(rebuild, "run_logical_sync", real_logical_sync)
        assert invoke(Path(folder) / "deploy", "--cleanup-dump") == 0
        assert steps == ["bootstrap", "sync_now"]
        assert not (Path(folder) / "deploy").exists()
        assert sync.load_state().slot_name == subscription()[0][1]
        assert slots() == {subscription()[0][1], "unrelated"}
        n = query(src, "INSERT INTO sample SELECT max(id)+1 FROM sample RETURNING id")[0][0]
        wait_for_row(dst, n)
        assert query(dst, "SELECT * FROM sample ORDER BY id") == query(src, "SELECT * FROM sample ORDER BY id")
        assert query(dst, "SELECT datname FROM pg_database WHERE datname LIKE 'alphahome_rebuild_%'") == []

        # A failed read-back after the rename must not destroy either database
        # or drop the old recovery slot. Trigger only after promotion.
        before_oid, before_slot, _ = subscription()[0]
        read_binding = rebuild.binding

        def fail_live_check(cur, name, *args):
            actual = read_binding(cur, name, *args)
            if name == target[2] and actual and actual.oid != before_oid:
                return None
            return actual

        with monkeypatch.context() as mp:
            mp.setattr(rebuild, "binding", fail_live_check)
            mp.setattr(rebuild, "run_logical_sync", local_sync)
            with pytest.raises(RuntimeError, match="切换后核验失败"):
                invoke(Path(folder) / "check-failed", "--preserve-nas-extra-objects")
        live_oid, live_slot, enabled = subscription()[0]
        assert live_oid != before_oid and enabled and live_slot != before_slot
        assert slots() == {live_slot, before_slot, "unrelated"}
        assert query(dst, """
            SELECT s.oid, s.subslotname, s.subenabled, d.datallowconn
              FROM pg_database d JOIN pg_subscription s ON d.oid = s.subdbid
             WHERE d.datname LIKE 'alphahome_rebuild_old_%'
        """) == [(before_oid, before_slot, False, False)]
