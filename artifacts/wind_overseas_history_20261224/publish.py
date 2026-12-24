"""Verify before writing. Preview runs the full migration in a rolled-back transaction."""

from collect import (
    CODES,
    UNITS,
    D,
    ROOT,
    sys,
    check,
    sha,
    read,
    save,
    now,
    closing,
    connect,
    get_database_url,
    defaultdict,
    datetime,
    reusable,
    calendar,
    valid,
    group,
)
import csv
import json
import io
from datetime import date, timezone
import psycopg2.extras
from alphahome.fetchers.tasks.macro.wind_p0_observation import BUDGET, check_definition

SQL = ROOT / "scripts/production/migrations/20261224_wind_global_valuation.sql"
DIGEST = "849cc0575b1ea7521fe9e43da674f74b624b7cdca59ef4727d930d5d0ebc2184"


def dataset():
    plan = read(D / "plan.json")
    check(sha(plan) == DIGEST, "plan")
    keys = calendar()
    check(keys == list(map(tuple, plan["targets"])), "dates")
    vals = reusable()
    check(sha(list(vals.items())) == plan["seed"], "cache")
    check({p.stem for p in D.glob("*.sent")} == set(plan["batches"]), "requests")
    for yr, b in plan["batches"].items():
        receipt = read(D / (yr + ".json"))
        sent = read(D / (yr + ".sent"))
        check(
            sent["keys"] == b
            and sent["plan"] == DIGEST
            and receipt["hash"] == sha(receipt["rows"]),
            yr,
        )
        check(
            datetime.fromisoformat(receipt["observed_at"])
            >= datetime.fromisoformat(sent["at"]),
            yr,
        )
        valid(b, receipt["rows"])
        for k, r in zip(b, receipt["rows"], strict=True):
            check(tuple(k) not in vals, k)
            vals[tuple(k)] = [r["value"], receipt["observed_at"]]
    check(set(vals) == set(keys) and len(vals) == 852, "keys")
    stats = {}
    out = []
    series = defaultdict(list)
    for k in keys:
        c, d, f = k
        x, ts = vals[k]
        t = datetime.fromisoformat(ts)
        check(t.tzinfo is not None and t.date() > date.fromisoformat(d), k)
        out.append((group(c), date.fromisoformat(d), c, f, x, UNITS[f], "WSS", t))
        series[c, f].append((d, x))
    for (c, f), s in series.items():
        check(
            len(set(d[:7] for d, x in s)) == len(s) == 71
            and len(set(x for d, x in s)) > 35,
            (c, f),
        )
        moves = [(v / p - 1, d) for (_, p), (d, v) in zip(s, s[1:])]
        stats[c + "/" + f] = dict(
            min=min(x for _, x in s),
            max=max(x for _, x in s),
            distinct=len(set(x for _, x in s)),
            max_change=max(moves, key=lambda t: abs(t[0])),
            flat=sum(m[0] == 0 for m in moves),
        )
    return out, stats


def normalize(rows):
    return sorted(
        (p, d.isoformat(), c, f, float(v), u, a, t.astimezone(timezone.utc).isoformat())
        for p, d, c, f, v, u, a, t in rows
    )


def run(mode, expected=""):
    rows, stats = dataset()
    if mode == "check":
        print(
            json.dumps(
                {
                    k: [
                        round(s["min"], 3),
                        round(s["max"], 3),
                        s["distinct"],
                        s["flat"],
                        round(s["max_change"][0], 2),
                        s["max_change"][1],
                    ]
                    for k, s in stats.items()
                }
            )
        )
        return
    migration = SQL.read_text(encoding="utf-8-sig")
    legacy = """SELECT profile,month_end,obs_date,code,field,value,unit,observed_at,source
    FROM wind.monthly_history WHERE code NOT IN ('NDX.GI','HSTECH.HI','HSCEI.HI','N225.GI') ORDER BY 1,2,4,5"""

    def allrows(q, args=()):
        cur.execute(q, args)
        return cur.fetchall()

    def scalar(q, args=()):
        return allrows(q, args)[0][0]

    def baseline():
        return dict(
            history=sha(allrows(legacy)),
            raw=sha(
                allrows("""select * from wind.p0_observation
    where profile not in ('global_value_ext','global_value_jp') order by profile,obs_date,code,field""")
            ),
            definitions=sha(
                allrows(
                    "select * from wind.p0_definition where profile not in ('global_value_ext','global_value_jp') order by 1,2,3"
                )
            ),
            requests=sha(allrows("select * from wind.p0_request order by 1,2")),
        )

    with closing(connect(get_database_url())) as db:
        db.set_session(isolation_level="REPEATABLE READ", readonly=(mode == "verify"))
        with db.cursor() as cur:
            cur.execute(
                "SET LOCAL lock_timeout='6s'; SET LOCAL statement_timeout='50s'; SET LOCAL TIME ZONE 'Asia/Shanghai'"
            )
            check(
                allrows("select current_database(), pg_is_in_recovery()")
                == [("alphadb", False)],
                "primary",
            )
            if mode in ["preview", "commit"]:
                check(
                    scalar(
                        "select pg_try_advisory_xact_lock(hashtext('wind.overseas.history.20261224'))"
                    ),
                    "lock",
                )
                cur.execute(
                    "LOCK TABLE wind.p0_observation,wind.p0_definition,wind.p0_request IN SHARE ROW EXCLUSIVE MODE"
                )
                check(
                    scalar(
                        "select count(*) from wind.p0_observation where code=any(%s)",
                        (CODES,),
                    )
                    == 0,
                    "exists",
                )
                check(
                    scalar(
                        "select md5(pg_get_viewdef('wind.monthly_history'::regclass))"
                    )
                    == "a3dedfb7d051de82a5905cd3c55224d5",
                    "view drift",
                )
                state = baseline()
                recovery = dict(
                    view=scalar(
                        "select pg_get_viewdef('wind.monthly_history'::regclass,true)"
                    ),
                    comment=scalar(
                        "select obj_description('wind.monthly_history'::regclass,'pg_class')"
                    ),
                    checks=allrows("""select conrelid::regclass::text,conname,pg_get_constraintdef(oid) from pg_constraint
      where conrelid in ('wind.p0_definition'::regclass,'wind.p0_request'::regclass) and conname in
      ('p0_definition_profile_check','p0_direct_only','p0_request_check1') order by 1,2"""),
                )
                check(len(recovery["checks"]) == 3, "constraints")
                if mode == "preview" and not (D / "baseline.json").exists():
                    save(D / "baseline.json", recovery)
                check(sha(read(D / "baseline.json")) == sha(recovery), "recovery drift")
                binding = sha(
                    dict(
                        state=state,
                        manifest=DIGEST,
                        migration=migration,
                        rows=normalize(rows),
                        recovery=recovery,
                    )
                )
                if mode == "commit":
                    check(
                        expected == binding == read(D / "preview.json")["binding"]
                        and not (D / "commit.json").exists(),
                        "preview drift",
                    )
                cur.execute(migration)
                psycopg2.extras.execute_values(
                    cur,
                    """INSERT INTO wind.p0_observation
      (profile,obs_date,code,field,value,unit,source,observed_at) VALUES %s""",
                    rows,
                    page_size=852,
                )
                check(cur.rowcount == 852, "seed")
            elif mode == "verify":
                state = read(D / "preview.json")["before"]
                binding = read(D / "preview.json")["binding"]
            else:
                raise ValueError(mode)
            check(state == baseline(), "unrelated data changed")
            actual = allrows(
                """select profile,obs_date,code,field,value,unit,source,observed_at from rawdata.p0_observation
      where code=any(%s)""",
                (CODES,),
            )
            check(normalize(actual) == normalize(rows), "raw equality")
            visible = allrows(
                """select profile,month_end,obs_date,code,field,value,unit,source,observed_at from wind.monthly_history
      where code=any(%s) order by month_end,code,field""",
                (CODES,),
            )
            check(
                all(
                    p == "global_value" and m.replace(day=1) == d.replace(day=1)
                    for p, m, d, *_ in visible
                ),
                "view dates",
            )
            check(
                normalize(
                    [
                        (group(c), d, c, f, v, u, a, t)
                        for p, m, d, c, f, v, u, a, t in visible
                    ]
                )
                == normalize(rows),
                "monthly values",
            )
            counts = allrows("""select profile,count(*),count(*) filter(where complete),sum(actual_values)::int
     from wind.p0_coverage where profile in ('global_value_ext','global_value_jp') group by 1 order by 1""")
            check(
                counts
                == [
                    ("global_value_ext", 71, 71, 639),
                    ("global_value_jp", 71, 71, 213),
                ],
                counts,
            )
            monthly = allrows("""select month_end,count(*),count(distinct(code,field)),count(distinct code) from wind.monthly_history
    where profile='global_value' group by 1 order by 1""")
            check(
                len(monthly) == 203
                and all(
                    n == k == 3 * nc == (18 if m.year >= 2021 else 6)
                    for m, n, k, nc in monthly
                ),
                "monthly count",
            )
            defs = [
                dict(zip(("profile", "code", "field", "unit", "api"), r))
                for r in allrows(
                    "select profile,code,field,unit,api from rawdata.p0_definition"
                )
            ]
            for g in BUDGET:
                check_definition(defs, g, date(2026, 11, 30))
            result = dict(
                at=now(),
                before=state,
                binding=binding,
                raw=len(actual),
                source=sha(normalize(rows)),
                monthly=len(visible),
                coverage=counts,
                overall_months=len(monthly),
                overall_cells=sum(n for m, n, k, nc in monthly),
                stats=stats,
                view_md5=scalar(
                    "select md5(pg_get_viewdef('wind.monthly_history'::regclass))"
                ),
                budget=BUDGET,
            )
            if mode == "commit":
                db.commit()
            else:
                db.rollback()
            if mode == "verify":
                buf = io.StringIO(newline="")
                wr = csv.writer(buf)
                wr.writerow(
                    [
                        "month_end",
                        "obs_date",
                        "code",
                        "field",
                        "value",
                        "unit",
                        "source",
                        "observed_at",
                        "batch",
                    ]
                )
                for p, m, d, c, f, v, u, a, t in visible:
                    wr.writerow(
                        [
                            m,
                            d,
                            c,
                            f,
                            v,
                            u,
                            a,
                            t.isoformat(),
                            "pilot"
                            if d.isoformat() in ("2021-01-29", "2026-11-30")
                            else d.year,
                        ]
                    )
                (D / "四指数入库核验.csv").write_bytes(
                    buf.getvalue().encode("utf-8-sig")
                )
            path = D / (mode + ".json")
            if not path.exists():
                save(path, result)
            print(
                mode,
                {
                    k: result[k]
                    for k in (
                        "binding",
                        "raw",
                        "monthly",
                        "coverage",
                        "overall_cells",
                        "view_md5",
                    )
                },
            )


if __name__ == "__main__":
    run(*sys.argv[1:])
