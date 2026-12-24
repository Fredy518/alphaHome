"""Preview / commit / fresh read-back. No Wind calls. Compare all legacy rows."""

from validate import validated, stable_save, ARCHIVE, SQL, PLAN
from fetch import (
    D,
    get_database_url,
    sha,
    check,
    read,
    now,
    sys,
    datetime,
    json,
    loadplan,
    sessions,
    NH,
    save,
)
from alphahome.fetchers.sources.wind.shared_archive import LOCK
from psycopg2 import connect
from psycopg2.extras import execute_values
from contextlib import closing

R0 = """((profile in ('global_value_ext','global_value_jp') and obs_date between '2010-01-01' and '2020-12-31')
       or (profile='bond_risk' and obs_date between '2010-01-01' and '2013-12-31'))"""
R1 = "(code='NH0200.NHF' and obs_date between '2010-01-01' and '2013-12-31')"
RM = """((profile='global_value' and code in ('NDX.GI','N225.GI','HSCEI.HI','HSTECH.HI') and obs_date between '2010-01-01' and '2020-12-31')
       or (profile in ('bond_risk','nanhua') and obs_date between '2010-01-01' and '2013-12-31'))"""
AREAS = ["wind.monthly_history", "wind.p0_coverage"]


def run(mode, signature=""):
    check(mode in ["preview", "commit", "verify"], mode)
    verify = mode == "verify"
    manifest, p0, nh = validated()
    fp = manifest["archive"]
    check(sha(sessions()) == sha(loadplan(PLAN)["cal"]), "calendar drift")

    def q(sql, args=()):
        cur.execute(sql, args)
        return cur.fetchall()

    def single(sql, args=()):
        return q(sql, args)[0][0]

    def views():
        return {
            v: single("select pg_get_viewdef(%s::regclass,true)", (v,)) for v in AREAS
        }

    def counts():
        return [
            single("select count(*) from wind." + name)
            for name in [
                "p0_observation",
                "p1_observation",
                "shared_archive",
                "p0_request",
                "shared_review",
            ]
        ]

    def legacy():
        queries = {
            "existing_p0": f"select * from wind.p0_observation where not {R0} order by profile,obs_date,code,field",
            "existing_p1": f"select * from wind.p1_observation where not {R1} order by code,obs_date",
            "monthly": f"select * from wind.monthly_history where not {RM} order by profile,month_end,code,field",
            "coverage": f"select * from wind.p0_coverage where not {R0} order by profile,obs_date",
            "p0_def": "select * from wind.p0_definition order by 1,2,3",
            "p1_def": "select * from wind.p1_definition order by 1",
            "requests": "select * from wind.p0_request order by 1,2",
            "archives": "select * from wind.shared_archive where sha256<>'"
            + fp
            + "' order by 1",
        }
        return {k: sha(q(v)) for k, v in queries.items()}

    def compare():
        expected = {
            (c, d, f): (g, v, u, s, datetime.fromisoformat(t))
            for g, d, c, f, v, u, s, t in p0
        }
        raw = q(
            f"""select code,obs_date::text,field,profile,value,unit,source,observed_at from rawdata.p0_observation where {R0}"""
        )
        check(
            len(raw) == 1352 and {x[:3]: x[3:] for x in raw} == expected, "p0 readback"
        )
        expected = {
            (c, d, f): ("global_value" if g.startswith("global_") else g, v, u, s, t)
            for (c, d, f), (g, v, u, s, t) in expected.items()
        }
        p1 = q(
            f"select obs_date::text,value,source,observed_at,archive_sha256 from rawdata.p1_observation where {R1} order by obs_date"
        )
        check(
            p1
            == [
                (
                    z["date"],
                    z["value"],
                    "WSS",
                    datetime.fromisoformat(z["observed_at"]),
                    fp,
                )
                for z in nh
            ],
            "p1 readback",
        )
        for d, v, s, t, _ in p1:
            expected[NH, d, "close"] = ("nanhua", v, "点", s, t)
        check(
            q(
                "select archive_file,source_rows,added_p0,added_p1,review_rows,workbooks,codes from wind.shared_archive where sha256=%s",
                (fp,),
            )
            == [(ARCHIVE.name, 48, 0, 48, 0, read(ARCHIVE)["receipts"], [NH])],
            "archive",
        )
        current = q(
            f"""select code,obs_date::text,field,profile,value,unit,source,observed_at from wind.monthly_history where {RM}"""
        )
        check(
            len(current) == len(expected) == 1400
            and {x[:3]: x[3:] for x in current} == expected,
            "monthly readback",
        )
        cov = q("""select profile,count(*),count(distinct month_end),count(*)-count(distinct (month_end,code,field))
                from wind.monthly_history group by 1 order by 1""")
        check(
            {g: (n, m, dups) for g, n, m, dups in cov}
            == {
                "bond_risk": (812, 203, 0),
                "global_value": (3230, 203, 0),
                "nanhua": (203, 203, 0),
                "ftm": (12640, 71, 0),
            },
            cov,
        )
        gaps = q(
            f"""select profile,obs_date::text,expected_values,actual_values from wind.p0_coverage where {R0} and not complete order by 1,2"""
        )
        check(
            len(gaps) == 16
            and sum(
                1
                for g, d, e, a in gaps
                if (g == "global_value_ext" and d < "2011-04-01" and (e, a) == (6, 3))
            )
            == 15
            and ("global_value_jp", "2010-01-29", 3, 2) in gaps,
            gaps,
        )
        check(
            single(
                f"select count(*) from wind.p0_coverage where {R0} and actual_values=timed_values"
            )
            == 312,
            "coverage",
        )
        return cov, gaps

    with closing(connect(get_database_url())) as db:
        db.set_session(isolation_level="REPEATABLE READ", readonly=verify)
        with db.cursor() as cur:
            cur.execute(
                "set local statement_timeout='45s'; set local lock_timeout='5s'; set local time zone 'Asia/Shanghai'"
            )
            check(
                q("select current_database(),pg_is_in_recovery()")
                == [("alphadb", False)],
                "target",
            )
            if not verify:
                cur.execute(LOCK)
                cur.execute("""lock table wind.p0_observation,wind.p1_observation,wind.p0_definition,
                    wind.p0_request,wind.shared_archive in share row exclusive mode""")
            old = legacy()
            before = counts()
            current_views = views()
            if verify:
                packet = read(D / "commit.json")
                base = read(D / "baseline.json")
                check(
                    old == base["legacy"]
                    and before == packet["after"]
                    and sha(current_views) == packet["view_hash"],
                    "post commit drift",
                )
            else:
                check(
                    before[:2] == [22997, 5022]
                    and not single(
                        f"select count(*) from wind.p0_observation where {R0}"
                    )
                    and not single(
                        f"select count(*) from wind.p1_observation where {R1}"
                    ),
                    "duplicate keys",
                )
                base = dict(legacy=old, views=current_views, counts=before)
                stable_save(D / "baseline.json", base)
            token = sha([manifest, base])
            if mode == "commit":
                check(
                    token == signature == read(D / "preview.json")["signature"]
                    and not (D / "commit.json").exists(),
                    "input drift",
                )
            if verify:
                check(token == packet["signature"], "verify input")
            if not verify:
                defs = {
                    (g, c, f): (u, a)
                    for g, c, f, u, a in q(
                        "select profile,code,field,unit,api from wind.p0_definition"
                    )
                }
                check(
                    all(defs[g, c, f] == (u, s) for g, d, c, f, v, u, s, t in p0),
                    "units",
                )
                check(
                    q("select field,unit from wind.p1_definition where code=%s", (NH,))
                    == [("close", "点")],
                    "NH unit",
                )
                cur.execute(SQL.read_text(encoding="utf8"))
                execute_values(
                    cur,
                    """insert into wind.p0_observation (profile,obs_date,code,field,value,unit,source,observed_at) values %s""",
                    p0,
                    page_size=240,
                )
                cur.execute(
                    """insert into wind.shared_archive (sha256,archive_file,requested_end,observed_at,workbooks,codes,source_rows,added_p0,added_p1,review_rows)
                  values (%s,%s,%s,%s,%s::jsonb,%s,48,0,48,0)""",
                    (
                        fp,
                        ARCHIVE.name,
                        nh[-1]["date"],
                        max(x["observed_at"] for x in nh),
                        json.dumps(read(ARCHIVE)["receipts"]),
                        [NH],
                    ),
                )
                execute_values(
                    cur,
                    """insert into wind.p1_observation(code,obs_date,value,source,observed_at,archive_sha256) values %s""",
                    [
                        (NH, x["date"], x["value"], "WSS", x["observed_at"], fp)
                        for x in nh
                    ],
                )
                cur.execute("set constraints all immediate")
            after = counts()
            check(
                after
                == [
                    a + b
                    for a, b in zip(base["counts"], [1352, 48, 1, 0, 0], strict=True)
                ],
                after,
            )
            coverage, gaps = compare()
            check(legacy() == old, "legacy changed")
            result = dict(
                mode=mode,
                signature=token,
                scope=manifest["counts"],
                before=before,
                after=after,
                legacy=old,
                view_hash=sha(views()),
                coverage=coverage,
                gaps=gaps,
                at=now(),
            )
            if mode == "commit":
                check(
                    result["view_hash"] == read(D / "preview.json")["view_hash"],
                    "different views",
                )
                db.commit()
            else:
                db.rollback()
            path = D / (mode + ".json")
            if not path.exists():
                save(path, result)
            else:
                check(read(path)["signature"] == token, "mismatch")
            print(mode, token, before, after, coverage)


if __name__ == "__main__":
    run(*sys.argv[1:])
