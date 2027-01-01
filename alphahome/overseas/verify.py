"""Independent read-back over all committed payloads. No external calls."""

from contextlib import closing
from .warehouse import connect, signature, SCHEMAS, check
from .sources import now, save


def verify(root, *, check_jst=False):
    result = {"at": now(), "families": {}}
    with closing(connect()) as db, db.cursor() as q:
        q.execute("set transaction isolation level repeatable read")
        q.execute(
            "set local statement_timeout='900s'; set local max_parallel_workers_per_gather=1"
        )
        result["shared_scope"] = signature(q)
        for ns in SCHEMAS:
            q.execute(f"""select family,count(distinct product),count(*),sum(rows)::bigint,
                        sum(rows*fields)::bigint,sum(nulls)::bigint from {ns}.inventory
                        group by family order by family""")
            for family, products, blocks, rows, cells, nulls in q:
                result["families"][family] = dict(
                    products=products,
                    blocks=blocks,
                    rows=rows,
                    cells=cells,
                    nulls=nulls,
                )
            q.execute(
                f"select count(*),bool_and(sha=encode(sha256(content),'hex')) from {ns}.asset"
            )
            n, ok = q.fetchone()
            check(ok and n, "source digest error")
            q.execute(
                """select sum(pg_total_relation_size(oid))::bigint from pg_class
                         where relnamespace=%s::regnamespace and relkind='r'""",
                (ns,),
            )
            result[ns] = dict(assets=n, bytes=q.fetchone()[0])
            for table, layout in [
                ("point", "numeric"),
                ("item", "records"),
                ("spec", "grid"),
            ]:
                test = "false"
                if layout == "numeric":
                    test = """(array_ndims(vals)<>1 OR cardinality(vals)<>s.nfields
                         OR 'NaN'::float8=any(vals) OR 'Infinity'::float8=any(vals)
                         OR '-Infinity'::float8=any(vals))"""
                if layout == "grid":
                    test = "(cardinality(codes)<>19 OR portfolio_id<=0)"
                q.execute(
                    f"""select count(*),coalesce(sum(w.n),0)::bigint,count(*) filter(
                  where w.n is distinct from s.nrows or w.bad) from {ns}.segment s left join (
                     select x.segment_id,count(*) n,bool_or({test}) bad
                     from {ns}.{table} x join {ns}.segment s using(segment_id) group by x.segment_id
                  ) w using(segment_id) where s.layout=%s""",
                    (layout,),
                )
                a, b, fail = q.fetchone()
                check(fail == 0, ns + " " + table + " failed physical checks")
                result[ns][table] = dict(segments=a, rows=b)
            q.execute(f"""select count(*) from (
              select m.edition_id,m.section,p.period_end from {ns}.member m
              join {ns}.point p using(segment_id) group by 1,2,3 having count(*)>1) z""")
            check(q.fetchone()[0] == 0, "duplicate matrix keys")

        def query(key, text):
            q.execute(text)
            result[key] = q.fetchall()
            return result[key]

        counts = query(
            "fred",
            """select frequency,min(vintage),max(vintage),count(*),count(distinct vintage)
            from overseas_local.fred_current group by 1 order by 1""",
        )
        check(
            len(counts) == 2 and all(n == m and n >= 103 for _, _, _, n, m in counts),
            "FRED coverage",
        )
        query(
            "fred_current",
            """select dataset,max(vintage),min(period_end),max(period_end),
            count(distinct series_id),count(*) from overseas_local.macro_latest group by 1 order by 1""",
        )
        query(
            "official_extensions",
            """select measure,count(*),sum(rows)::bigint,sum(nulls)::bigint
             from overseas_local.inventory where family='french' group by 1 order by 1""",
        )
        q.execute("""select count(*) from overseas_local.panels p where family='french'
              and (-99.99::float8=any(vals) or -999::float8=any(vals))""")
        check(q.fetchone()[0] == 0, "French sentinel leaked")
        query(
            "emerging",
            """select code,min(period_end) filter(where source_value is not null),
            count(*)filter(where source_value is null) from overseas_local.series where family='french'
            and product='factors_ff_emerging_5_monthly' and frequency='M' group by 1 order by 1""",
        )
        q.execute(
            """select count(*) from overseas_local.section where 'rp_div'=any(labels)"""
        )
        check(q.fetchone()[0] == 0, "forward label leaked")
        query(
            "holdings",
            """select basket,count(*),count(distinct (symbol,issuer,exchange,location,currency))
            from overseas_local.index_holdings group by 1 order by 1""",
        )
        check(
            len(result["holdings"]) == 20
            and all(x == y for _, x, y in result["holdings"]),
            "holdings",
        )
        query(
            "cost_of_capital",
            """select region,min(year),max(year),count(*),count(distinct (year,industry))
             from overseas_local.capital_cost group by 1 order by 1""",
        )
        check(
            len(result["cost_of_capital"]) == 8
            and all(x == y for *_, x, y in result["cost_of_capital"]),
            "wacc",
        )
        query(
            "signals",
            "select category,count(*) from overseas_local.osap_signals group by 1 order by 1",
        )
        query(
            "matched_portfolios",
            """select id,sorting_variable,count(*),min(period_label),max(period_label)
             from overseas_local.portfolio_returns_costs group by 1,2 order by 1""",
        )
        q.execute("""select count(*),count(distinct portfolio_id),count(distinct sorting_variable)
             from overseas_local.portfolio_grid""")
        n, m, v = q.fetchone()
        check(n == m and v >= 179, "grid")
        result["grid"] = [n, m, v]
        q.execute(
            """select count(*) from overseas_local.records where family='library' and product in ('returns','costs')"""
        )
        check(
            sum(r[2] for r in result["matched_portfolios"]) * 2 == q.fetchone()[0]
            and len(result["matched_portfolios"]) == 6,
            "id/month mismatch",
        )
        query(
            "jkp_industry",
            """select classification,count(distinct region),count(*),min(period_label),max(period_label)
             from jkp_personal.industry_monthly group by 1 order by 1""",
        )
        query(
            "jkp_factors",
            """select region,count(distinct factor),count(*),min(period_label),max(period_label)
             from jkp_personal.factor_monthly group by 1 order by 1""",
        )
        check(
            len(result["jkp_factors"]) == 8
            and max(row[1] for row in result["jkp_industry"]) >= 78,
            "JKP coverage",
        )
        query(
            "legacy",
            "select count(*),sum(nrows)::bigint,count(*)filter(where not key_protected),sum(null_periods)::bigint from overseas_local.legacy_current",
        )
        query(
            "exceptions",
            "select family,product,section,exclusions,quarantine from overseas_local.quality_notes where exclusions is not null or quarantine is not null and quarantine<>'[]'::jsonb",
        )
        q.execute("""select count(*) from pg_roles r cross join pg_namespace n where n.nspname='jkp_personal'
            and r.rolcanlogin and not r.rolsuper and not pg_has_role(r.oid,n.nspowner,'member')
            and has_schema_privilege(r.oid,n.oid,'usage')""")
        check(q.fetchone()[0] == 0, "JKP reader")
        query(
            "spy_sample",
            "select count(*),count(distinct payload->>'ts') from overseas_local.records where family='teaching'",
        )
        check(result["spy_sample"] == [(100801, 100801)], "SPY keys")
        from .registry import GROUPS

        check(set(result["families"]) - {"jst"} == set(GROUPS) - {"jst"}, "missing family")
        if check_jst:
            from . import jst

            result["jst"] = jst.verify(q)
    result.update(ended=now(), status="passed")
    save(root / "acceptance.json", result)
    return result
