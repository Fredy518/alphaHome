"""Separate read-only sign-off. Validate all seven series and the index sampling budget."""

from collections import Counter
from datetime import date, datetime
from calendar import monthrange
import csv
import math
from monthly_edb import D, HIST, B, read, sha, ensure, q, fixed, digest
from publish import table
from probe import earlier, get_cells, FIELDS

PROBE = "aa97c5fc5c85f43ca7c8d7a01e9dff7142b5a72f9f0a75f67cc9e04d6672e992"


def month(y, m):
    return date(y, m, monthrange(y, m)[1])


def idx():
    p = read(D / "probe_plan.json")
    ensure(sha(p) == PROBE and p["old"] == earlier(), "evidence")
    logs = [[*r[:4], "blank", r[4], "previous", r[5]] for r in p["old"]]
    for tag, ks in p["batches"].items():
        data = get_cells(D / (tag + ".json"), list(map(tuple, ks)), send=False)
        for r in data:
            ensure(
                not r["error"] and r["status"] == "blank" and r["value"] is None, tag
            )
            logs.append(
                [
                    r["trade_date"],
                    r["ts_code"],
                    r["field"],
                    "WSS",
                    r["status"],
                    r["observed_at"],
                    "new",
                    tag,
                ]
            )
    keys = {tuple(x[:3]) for x in logs}
    ensure(
        len(logs) == len(keys) == 126 and sum(r[6] == "new" for r in logs) == 70,
        "unique",
    )
    table(
        "ftm_samples.csv",
        [
            "trade_date",
            "code",
            "field",
            "api",
            "status",
            "observed_at",
            "origin",
            "batch",
        ],
        sorted(logs),
    )
    latest = q("""select max(cal_date) filter(where is_open=1)::text from rawdata.others_calendar where exchange='SSE'
       and cal_date between '20100101' and '20261130' group by date_trunc('month',cal_date) order by 1""")
    dates = [d for (d,) in latest]
    ensure(dates[:132] == p["dates"] and len(dates) == 203, "calendar")
    index = q("""select trade_date::text,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe
          from rawdata.index_ftm_monthly order by 1,2""")
    actual = {(d, c) for d, c, *rest in index}
    ensure(
        len(index) == len(actual) == 3160
        and len({c for d, c in actual if d == "2021-01-29"}) == 39,
        "index data",
    )
    for d, c, pe, fy, ftm, derived in index:
        ensure(
            all(math.isfinite(x) and x not in (0, -999999) for x in [pe, fy, ftm])
            and pe * fy > 0,
            (d, c),
        )
        if min(pe, fy, ftm) > 0:
            ensure(math.isclose(pe * fy / ftm, derived, rel_tol=1e-10), (d, c))
        else:
            ensure(derived is None, (d, c, "loss"))
    universe = p["universe"]
    expected = {
        (d, c)
        for d in dates[132:]
        for c, _, _, launch, *rest in universe
        if d >= launch
    }
    ensure(expected == actual, "eligible index gap")
    potential = {
        (d, c, f)
        for d in dates[:132]
        for c, _, _, launch, *rest in universe
        if d >= launch
        for f in FIELDS
    }
    ensure(len(potential) == 13056 and keys <= potential, "scope")
    horizon = {(d, c) for d, c, f in keys}
    cutoff = {c for d, c, f in keys if d == "2020-12-31" and f == "west_netprofit_ftm"}
    ensure(
        cutoff == {c for c, _, _, launch, *rest in universe if launch < "2021"},
        "2020 sample",
    )

    def budget(test):
        eligible = {k for k in potential if test(k)}
        tested = {k for k in keys if test(k)}
        blind = {k[:2] for k in tested}
        nold = sum(r[6] == "previous" and test(r) for r in logs)
        return [
            len(eligible) // 3,
            len(eligible),
            nold,
            len(tested) - nold,
            len(eligible) - len(tested),
            len(blind),
            len(eligible) - len(blind) * 3,
        ]

    cols = [
        "eligible_index_months",
        "gross_cells",
        "prior_blanks",
        "new_blanks",
        "untested_cells",
        "incomplete_index_months",
        "cells_if_skip_incomplete_triples",
    ]
    bycode = []
    for c, name, g, start, first, last, count in universe:
        out = budget(lambda k: k[1] == c)
        early = [d for d, z in horizon if z == c]
        evidence = [f for d, z, f in keys if z == c and d == "2020-12-31"]
        bycode.append(
            [
                c,
                name,
                g,
                start,
                first,
                last,
                count,
                "未发布"
                if c not in cutoff
                else "三项实测为空"
                if len(evidence) == 3
                else "FTM实测为空",
                min(early, default=""),
                *out,
            ]
        )
    table(
        "ftm_47.csv",
        [
            "ts_code",
            "name",
            "category",
            "published_on",
            "first_in_db",
            "last_in_db",
            "months_in_db",
            "dec_2020",
            "earliest_probe",
            *cols,
        ],
        bycode,
    )
    year = [[y, *budget(lambda k: k[0].startswith(str(y)))] for y in range(2010, 2021)]
    table("ftm_years.csv", ["year", *cols], year + [["total", *budget(lambda k: True)]])
    return dict(
        eligible_at_end_2020=len(cutoff),
        not_launched=47 - len(cutoff),
        dec20_all_three=sum(
            len([f for f in FIELDS if ("2020-12-31", c, f) in keys]) == 3
            for c in cutoff
        ),
        samples=Counter(k[2] for k in keys),
        prior=56,
        new=70,
        blank=len(keys),
        sample_months=len(horizon),
        first_actual=min(d for d, c in actual),
        history=len(index),
        raw_existing=3 * len(index),
        stored_positive_pe=sum(r[-1] is not None for r in index),
        budget=dict(zip(cols, budget(lambda k: True))),
        recent=year[-1],
    )


def macro():
    facts = q(
        """select code,obs_date,value,source,observed_at from rawdata.p0_observation where profile='macro_month' and obs_date>='2010-01-01'
      union all select code,obs_date,value,source,observed_at from rawdata.p1_observation where code=any(%s) and obs_date>='2010-01-01' order by 2,1""",
        (B,),
    )
    seen = {(c, d): v for c, d, v, *_ in facts}
    ensure(len(facts) == len(seen) == 1200, "macro total")
    with (D / "macro_added.csv").open(encoding="utf-8-sig") as stream:
        added = {
            (r["code"], date.fromisoformat(r["obs_date"])): (
                float(r["value"]),
                r["source"],
                datetime.fromisoformat(r["observed_at"]),
            )
            for r in csv.DictReader(stream)
        }
    ensure(len(added) == 170 and len(set(seen) - set(added)) == 1030, "macro before")
    for c, d, v, s, t in facts:
        ensure(math.isfinite(v) and v != -999999 and s, (c, d))
        if (c, d) in added:
            ensure(added[c, d] == (v, s, t), (c, d))
    review = set(
        q("select code,obs_date from wind.shared_review where reason='ambiguous_zero'")
    )
    ensure(
        review
        == {("M6179495", month(y, m)) for y, m in [(2017, 1), (2017, 2), (2018, 1)]},
        "vintage",
    )
    grid = [
        month(y, m)
        for y in range(2010, 2027)
        for m in range(1, 13)
        if (y, m) <= (2026, 11)
    ]
    monthly = []
    for d in grid:
        for c in HIST:
            usable = True
            if c in B:
                usable = (
                    d.month in (2, 5, 8, 11) if d.year == 2010 else d.month > 1
                ) and d <= month(2026, 10)
            if c.startswith("M6179"):
                usable = d.year >= 2017 and (c, d) not in review
            ensure(((c, d) in seen) == usable, (c, d, "unexpected gap"))
        monthly.append([d, *[seen.get((c, d)) for c in HIST]])
    ensure(seen["M0000561", month(2016, 3)] == 0, "real zero")
    ensure(
        q("select count(*) from wind.p0_macro_vintages") == [(116,)]
        and q("select count(*) from wind.p0_macro_comparable") == [(84,)],
        "vintage count",
    )
    definitions = q(
        "select code,title,frequency,first_date,last_date,n,timed,review_rows from wind.shared_coverage where frequency='月' order by 1"
    )
    table("monthly_7.csv", ["obs_date", *HIST], monthly)
    table(
        "macro_series.csv",
        [
            "code",
            "title",
            "frequency",
            "first_ever",
            "latest",
            "database_values",
            "timed",
            "review",
            "since_2010",
            "added",
        ],
        [
            [*r, sum(c == r[0] for c, d in seen), sum(c == r[0] for c, d in added)]
            for r in definitions
        ],
    )
    table(
        "monthly_long.csv",
        ["code", "obs_date", "value", "source", "observed_at", "this_batch"],
        [(*r, int(r[:2] in added)) for r in facts],
    )
    return dict(
        since_2010=len(seen),
        added=len(added),
        reused=len(seen) - len(added),
        excluded=22,
        held=3,
        calendar=len(grid),
        missing_times=sum(r[-1] is None for r in facts),
    )


if __name__ == "__main__":
    m = macro()
    f = idx()
    files = {p.name: digest(p) for p in D.glob("*.csv")}
    fixed(D / "audit.json", dict(macro=m, ftm=f, files=files))
    print(m, f)
