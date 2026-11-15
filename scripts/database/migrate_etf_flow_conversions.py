"""Install the conversion-aware ETF flow definition on an existing AlphaDB."""

import argparse

import psycopg2

from alphahome.common.config_manager import get_database_url
from alphahome.features.recipes.mv.market.etf_flow_daily import ETFFlowDailyMV


def migrate(connection, *, check=False):
    """Replace the standard MV atomically. PostgreSQL RESTRICT protects dependents."""
    recipe = ETFFlowDailyMV()
    target = recipe.full_name
    ddl = recipe.get_create_sql()
    if connection.autocommit:
        raise ValueError("A transaction is required for the ETF flow migration")
    with connection.cursor() as cursor:
        cursor.execute("SET LOCAL lock_timeout = '30s'")
        if not check:
            for lock in ("pipeline", target):
                cursor.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('alphahome.features'), hashtext(%s))",
                    (lock,),
                )
        cursor.execute(
            """
            SELECT pg_get_viewdef(c.oid, true), c.relowner=current_user::regrole, c.relacl IS NULL,
                   c.reloptions IS NULL AND c.reltablespace=0, obj_description(c.oid,'pg_class'),
                   EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid=c.oid AND
                           (a.attacl IS NOT NULL OR col_description(c.oid, a.attnum) IS NOT NULL))
            FROM pg_class c WHERE c.oid=to_regclass(%s) AND c.relkind='m'
        """,
            (target,),
        )
        installed = cursor.fetchone()
        if installed is None:
            raise ValueError(
                f"Expected an existing {target}; new databases use normal feature creation"
            )
        # Let this server canonicalize both queries, including implicit casts.
        select = (
            ddl.strip()
            .removeprefix(f"CREATE MATERIALIZED VIEW {target} AS")
            .removesuffix("WITH NO DATA")
            .strip()
        )
        cursor.execute("CREATE TEMP VIEW etf_flow_definition_check AS " + select)
        cursor.execute("SELECT pg_get_viewdef('pg_temp.etf_flow_definition_check'::regclass, true)")
        expected = cursor.fetchone()[0]
        cursor.execute("DROP VIEW pg_temp.etf_flow_definition_check")
        if expected == installed[0]:
            return "current"
        if check:
            return "migration_required"
        _, owned, default_acl, default_storage, comment, column_metadata = installed
        if (
            not (owned and default_acl and default_storage)
            or comment is not None
            or column_metadata
        ):
            raise ValueError(
                "Preserve customized owner, privileges, storage or comments in a site-specific migration"
            )
        cursor.execute(
            "SELECT pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid=to_regclass(%s)",
            (target,),
        )
        indexes = [r[0] for r in cursor.fetchall()]
        cursor.execute(f"DROP MATERIALIZED VIEW {target} RESTRICT")
        cursor.execute(ddl)
        for index in indexes or recipe.get_post_create_sqls():
            cursor.execute(index)
        cursor.execute(f"REFRESH MATERIALIZED VIEW {target}")
        return "migrated"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Compare definitions without changing the production view",
    )
    args = parser.parse_args()
    connection = psycopg2.connect(get_database_url())
    try:
        with connection:
            status = migrate(connection, check=args.check)
        print(status)
        raise SystemExit(1 if status == "migration_required" else 0)
    finally:
        connection.close()
