"""Opt-in PostgreSQL 17 smoke test. Uses two disposable loopback clusters only."""

import os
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
