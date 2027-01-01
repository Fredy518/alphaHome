"""Temporary loopback cluster containing artificial, non-sensitive rows only."""

import os
from pathlib import Path

import psycopg2
import pytest
from psycopg2.extensions import parse_dsn
from test_nas_security_isolated import temporary_pg

from scripts.database import alphadb_mirror_maintenance as maintenance
from scripts.database import alphadb_nas_logical_sync as legacy
from scripts.database import alphadb_transfer_policy as policy

pytestmark = pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in isolated PostgreSQL test"
)


def test_private_publications_and_archives(tmp_path, monkeypatch):
    with temporary_pg(tmp_path / "dbtest", monkeypatch) as (source, target):
        dsn = parse_dsn(source)
        with legacy.connection_scope(source) as src, src.cursor() as q:
            q.execute(
                "CREATE SCHEMA ah_mirror; CREATE TABLE public.allowed(i int); INSERT INTO public.allowed VALUES(7)"
            )
            for ns in policy.PRIVATE:
                q.execute(
                    f"CREATE SCHEMA {ns}; COMMENT ON SCHEMA {ns} IS 'alphahome:laptop-only:v1'"
                )
                for t in ("asset", "edition", "member", "item", "segment"):
                    q.execute(
                        f"CREATE TABLE {ns}.{t}(id int primary key); INSERT INTO {ns}.{t} VALUES (1)"
                    )
            q.execute(
                (
                    Path(legacy.__file__).with_name("guard_private_publications.sql")
                ).read_text("utf8")
            )
            q.execute("CREATE PUBLICATION ok FOR TABLE public.allowed")
            for stmt in (
                "CREATE PUBLICATION bad FOR ALL TABLES",
                "CREATE PUBLICATION bad FOR TABLE jkp_personal.asset",
                "CREATE PUBLICATION bad FOR TABLES IN SCHEMA overseas_local",
                "ALTER PUBLICATION ok ADD TABLES IN SCHEMA jkp_personal",
                "ALTER PUBLICATION ok ADD TABLE overseas_local.item",
            ):
                with pytest.raises(
                    psycopg2.errors.InsufficientPrivilege, match="AlphaHome"
                ):
                    q.execute(stmt)
            q.execute("DROP PUBLICATION ok")
            with pytest.raises(policy.TransferBlocked):
                legacy.check_legacy_source(source)
            q.execute("BEGIN READ ONLY")
            q.execute("SET LOCAL alphahome.mirror_source='on'")
            schemas = policy.private_schemas(q)
            assert set(schemas) == set(policy.PRIVATE)
            q.execute("select pg_export_snapshot()")
            snap = q.fetchone()[0]
            env = {
                k: v
                for k, v in os.environ.items()
                if not k.upper().startswith("PG") and k != "NASPG_URL"
            }
            env.update(
                PGHOST=dsn["host"],
                PGPORT=dsn["port"],
                PGDATABASE=dsn["dbname"],
                PGUSER=dsn["user"],
                PGPASSWORD=dsn["password"],
            )
            shared = tmp_path / "shared"
            maintenance.run_pg(
                [
                    "pg_dump",
                    "-w",
                    "-Fd",
                    *policy.SHARED_DUMP,
                    "--snapshot=" + snap,
                    "-f",
                    str(shared),
                ],
                env,
            )
            toc = maintenance.run_pg(["pg_restore", "--list", str(shared)])
            policy.check_listing(toc)
            assert b" TABLE DATA public allowed " in toc
            digest = maintenance.backup_private(tmp_path, "trial", schemas, snap, env)
            private = tmp_path / "local_only" / "trial" / "local-only.dump"
            assert maintenance.sha_file(private) == digest
            with pytest.raises(policy.TransferBlocked):
                policy.check_listing(
                    maintenance.run_pg(["pg_restore", "--list", str(private)])
                )
            q.execute("rollback")
            env["PGDATABASE"] = parse_dsn(target)["dbname"]
            maintenance.run_pg(
                [
                    "pg_restore",
                    "-w",
                    "--exit-on-error",
                    "-d",
                    env["PGDATABASE"],
                    str(shared),
                ],
                env,
            )
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", target)
        with legacy.connection_scope(target) as dst, dst.cursor() as q:
            q.execute(
                "select i,to_regnamespace('overseas_local'),to_regnamespace('jkp_personal') from public.allowed"
            )
            assert q.fetchall() == [(7, None, None)]
            with pytest.raises(
                psycopg2.errors.InsufficientPrivilege, match="AlphaHome"
            ):
                q.execute("CREATE PUBLICATION bad FOR ALL TABLES")
