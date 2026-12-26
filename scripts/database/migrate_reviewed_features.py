"""Preview and transactionally upgrade reviewed non-financial materialized views.

The normal refresh path only reports drift. Run this module explicitly to change
installed definitions. Fund fact views also have a dedicated extension entrypoint.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re

import psycopg2

from alphahome.common.config_manager import get_database_url
from alphahome.features import FeatureRegistry
from alphahome.features.storage.definition_drift import definition_drift

REVIEWED = (
    "etf_flow_daily",
    "stock_analyst_coverage",
    "index_features_daily",
    "macro_liquidity_monthly",
    "macro_rate_daily",
    "futures_features_daily",
)


@dataclass(frozen=True)
class Change:
    target: str
    action: str
    forward: str
    restore: str
    baseline: str


def statements(parts):
    return ";\n".join(s.strip().rstrip(";") for s in parts if s.strip()) + ";\n"


def lock_pipeline(connection):
    if connection.autocommit:
        raise ValueError("A migration transaction is required")
    with connection.cursor() as q:
        q.execute("SET LOCAL lock_timeout='10s'")
        q.execute(
            "SELECT pg_advisory_xact_lock(hashtext('alphahome.features'),hashtext('pipeline'))"
        )


def plan_view(connection, recipe, *, create_missing=False):
    """Preserve ordinary views by rebinding their SELECTs, never DROP CASCADE."""
    target = recipe.full_name
    if not re.fullmatch(r"features\.mv_[a-z0-9_]+", target) or not getattr(
        recipe, "required_definition_marker", None
    ):
        raise ValueError(f"Expected a versioned, reviewed MV, got {target}")
    ddl = recipe.get_create_sql().strip().rstrip(";")
    indexes = recipe.get_post_create_sqls()
    with connection.cursor() as q:
        q.execute(
            """
            SELECT c.relkind, pg_get_viewdef(c.oid, false), c.relispopulated,
                   c.relowner=current_user::regrole, c.reloptions IS NULL AND c.reltablespace=0,
                   obj_description(c.oid,'pg_class'), c.relacl::text,
                   EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid=c.oid AND
                          (a.attacl IS NOT NULL OR col_description(c.oid,a.attnum) IS NOT NULL))
              FROM pg_class c WHERE c.oid=to_regclass(%s)
        """,
            (target,),
        )
        old = q.fetchone()
        if old is None:
            if not create_missing:
                raise ValueError(f"Missing {target}. Create it through Features first.")
            return Change(
                target,
                "create",
                statements([ddl, *indexes, f"REFRESH MATERIALIZED VIEW {target}"]),
                "",
                "absent",
            )
        kind, definition, populated, owned, standard, comment, acl, column_metadata = (
            old
        )
        if kind != "m":
            raise ValueError(f"{target} must be a materialized view")
        baseline = sha256(repr(old).encode()).hexdigest()
        if not definition_drift(recipe, definition, comment):
            return Change(target, "current", "", "", baseline)
        if not owned or not standard or column_metadata:
            raise ValueError(
                f"{target} requires its owner and standard storage/column metadata"
            )
        q.execute(
            """
            SELECT DISTINCT v.oid::regclass::text AS name, v.relkind,
                   v.reloptions, pg_get_viewdef(v.oid,false), r.rulename
            FROM pg_depend d JOIN pg_rewrite r ON d.objid=r.oid
            JOIN pg_class v ON v.oid=r.ev_class
            WHERE d.classid='pg_rewrite'::regclass AND d.refclassid='pg_class'::regclass
              AND d.refobjid=to_regclass(%s) AND v.oid<>d.refobjid
            ORDER BY name
        """,
            (target,),
        )
        rebind = []
        for name, relkind, options, query, rule in q.fetchall():
            if relkind != "v" or options or rule != "_RETURN":
                raise ValueError(
                    f"Unsupported dependent {name} on {target}. No objects changed."
                )
            rebind.append(f"CREATE OR REPLACE VIEW {name} AS {query}")
        q.execute(
            """
            SELECT pg_get_indexdef(indexrelid),obj_description(indexrelid,'pg_class'),
                   indisclustered,indisvalid FROM pg_index
            WHERE indrelid=to_regclass(%s) ORDER BY indexrelid
        """,
            (target,),
        )
        originals = []
        for index_sql, index_comment, clustered, valid in q.fetchall():
            if index_comment or clustered or not valid:
                raise ValueError(f"Custom or invalid index on {target}")
            originals.append(index_sql)
        q.execute(
            """
            SELECT CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END,
                   a.privilege_type, a.is_grantable, a.grantor=c.relowner
            FROM pg_class c CROSS JOIN LATERAL aclexplode(c.relacl) a
            WHERE c.oid=to_regclass(%s) AND a.grantee<>c.relowner
            ORDER BY 1,2
        """,
            (target,),
        )
        grants = []
        for grantee, privilege, grantable, owner_grant in q.fetchall():
            if not owner_grant:
                raise ValueError(
                    f"Delegated grants on {target} require a separate migration"
                )
            grants.append(
                f"GRANT {privilege} ON {target} TO {grantee}"
                + (" WITH GRANT OPTION" if grantable else "")
            )
        metadata = []
        if comment is not None:
            metadata.append(
                q.mogrify(
                    f"COMMENT ON MATERIALIZED VIEW {target} IS %s", (comment,)
                ).decode("utf8")
            )
        # A new object may inherit different default grants. Clear non-owner
        # grants before restoring the explicit ACL captured in this plan.
        reset = f"""DO $acl$ DECLARE who text; BEGIN
            FOR who IN SELECT DISTINCT CASE WHEN a.grantee=0 THEN 'PUBLIC'
                ELSE quote_ident(pg_get_userbyid(a.grantee)) END
                FROM pg_class c CROSS JOIN LATERAL aclexplode(c.relacl) a
                WHERE c.oid='{target}'::regclass AND a.grantee<>c.relowner
            LOOP EXECUTE 'REVOKE ALL ON {target} FROM ' || who; END LOOP;
        END $acl$"""
    backup = target.split(".")[1] + "_prior"
    if len(backup) > 63:
        raise ValueError("Migration name too long")

    def swap(create, indexes_to_apply, refresh):
        return statements(
            [
                f"ALTER MATERIALIZED VIEW {target} RENAME TO {backup}",
                create,
                reset,
                *grants,
                *metadata,
                *rebind,
                f"DROP MATERIALIZED VIEW features.{backup} RESTRICT",
                *indexes_to_apply,
                f"REFRESH MATERIALIZED VIEW {target}" if refresh else "",
            ]
        )

    previous = f"CREATE MATERIALIZED VIEW {target} AS {definition.strip().rstrip(';')} WITH NO DATA"
    return Change(
        target,
        "replace",
        swap(ddl, originals + indexes, "WITH NO DATA" in ddl.upper()),
        swap(previous, originals, populated),
        baseline,
    )


def plan_hash(changes, supplemental_sql=""):
    payload = json.dumps([vars(c) for c in changes], sort_keys=True, ensure_ascii=False)
    return sha256((payload + "\n" + supplemental_sql).encode()).hexdigest()


def save_restore(directory, changes):
    sql = "".join(c.restore for c in reversed(changes))
    if sql:
        path = directory / f"restore_definitions_{plan_hash(changes)[:16]}.sql"
        path.write_text(
            "BEGIN;\nSET LOCAL lock_timeout='10s';\n"
            "SELECT pg_advisory_xact_lock(hashtext('alphahome.features'),hashtext('pipeline'));\n"
            + sql
            + "COMMIT;\n",
            encoding="utf-8",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--recipe", action="append", choices=REVIEWED)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--expected-plan-hash")
    args = parser.parse_args()
    if args.execute and not args.expected_plan_hash:
        parser.error("--execute requires --expected-plan-hash")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    catalog = {c.name: c for c in FeatureRegistry.discover()}
    connection = psycopg2.connect(get_database_url())
    try:
        if not args.execute:
            connection.set_session(readonly=True)
        with connection:
            if args.execute:
                lock_pipeline(connection)
            changes = [
                plan_view(connection, catalog[name]())
                for name in dict.fromkeys(args.recipe or REVIEWED)
            ]
            digest = plan_hash(changes)
            summary = {
                "plan_hash": digest,
                "actions": {c.target: c.action for c in changes},
            }
            if args.execute and args.expected_plan_hash != digest:
                raise RuntimeError("Migration plan changed")
            save_restore(args.output_dir, changes)
            if args.execute:
                with connection.cursor() as cursor:
                    for change in changes:
                        if change.forward:
                            cursor.execute(change.forward)
                    for name in dict.fromkeys(args.recipe or REVIEWED):
                        if plan_view(connection, catalog[name]()).action != "current":
                            raise RuntimeError(
                                f"Definition not current after migration: {name}"
                            )
            else:
                (args.output_dir / "reviewed_features.sql").write_text(
                    "".join(c.forward for c in changes), encoding="utf-8"
                )
        print(json.dumps({**summary, "executed": args.execute}))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
