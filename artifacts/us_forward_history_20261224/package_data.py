"""QA and portable research package; independent of any live database."""

from assemble import D, R, check, read, export
import csv
import hashlib
import json
import sqlite3
import zipfile
from contextlib import closing
from collections import Counter
from datetime import date, timedelta


def rows(name):
    with (R / name).open(encoding="utf-8-sig") as fp:
        return list(csv.DictReader(fp))


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def build():
    a = read(R / "audit.json")
    panel = rows("2010起_两指数分来源对照.csv")
    cn = rows("境内47指数_2010至2020发布日期与预算.csv")
    f = rows("FactSet_周报实测.csv")
    m = rows("FactSet_分月.csv")
    n = rows("纳指100_月度候选.csv")
    u = rows("美国指数_同日核验.csv")
    s = rows("标普500_美联储月末.csv")
    check(len(set(x["month"] for x in panel)) == len(panel) == 203, "panel")
    check(
        all(
            r["month"] == r["us_close_date"][:7]
            and float(r["SPX_close"]) > 0
            and float(r["NDX_close"]) > 0
            for r in panel
        ),
        "prices",
    )
    check(
        len(cn) == 47 and sum(int(x["raw_points_if_supported"]) for x in cn) == 13056,
        "cn",
    )
    check(
        all(
            max(v["report_date"] for v in f if v["month"] == r["month"])
            == r["report_date"]
            for r in m
        ),
        "factset",
    )
    check(
        all(
            round(float(x["spx_close"]) / float(x["fed_2026_11_forward_pe"]), 6)
            == float(x["implied_eps"])
            for x in s
        ),
        "fed eps",
    )
    check(
        all(
            not x["eps_if_month_end"]
            or round(float(x["reference_close"]) / float(x["forward_pe"]), 6)
            == float(x["eps_if_month_end"])
            for x in n
        ),
        "ndx scenario",
    )
    check(
        all((x["price_matched"] == "True") == bool(x["eps_implied"]) for x in u),
        "quarantine",
    )
    check(len([x for x in u if x["price_matched"] != "True"]) == 6, "quarantine count")
    check(len(f) == a["total_reports"], "weekly")
    check(
        sum(not x["NDX_research_pe"] for x in panel) == 75
        and sum(not x["SPX_fed_2026_11_pe"] for x in panel) == 2,
        "missing",
    )
    start = date(2021, 1, 1)
    end = date(2026, 12, 18)
    found = {x["report_date"] for x in f}
    audit = []
    for i in range(0, (end - start).days + 1, 7):
        day = (start + timedelta(days=i)).isoformat()
        requests = [read(p) for p in (D / "fs").glob(day + "*.json")]
        state = (
            "verified"
            if day in found
            else "other_or_unreadable_format"
            if any(v.get("http") == 200 for v in requests)
            else "not_retrieved"
            if requests
            else "not_tested"
        )
        audit.append(dict(friday=day, state=state))
    export("FactSet_周五覆盖检查.csv", audit)
    database = R / "美国指数前瞻研究.sqlite"
    with closing(sqlite3.connect(":memory:")) as mem:
        for key, data, pk, num in [
            (
                "monthly_comparison",
                panel,
                "month",
                "SPX_close SPX_fed_2026_11_pe SPX_fed_implied_eps SPX_factset_report_pe NDX_close NDX_research_pe NDX_eps_if_month_end",
            ),
            (
                "spx_fed",
                s,
                "month",
                "spx_close fed_2026_11_forward_pe implied_eps fed_2025_11_forward_pe pe_change_between_editions_pct",
            ),
            ("spx_factset_reports", f, "report_date", "pe_ntm reused"),
            ("spx_factset_by_month", m, "month", "pe_ntm reused days_before_end"),
            (
                "ndx_reference_only",
                n,
                "month",
                "forward_pe reference_close eps_if_month_end",
            ),
            (
                "spot_checks",
                u,
                "provider,code,as_of",
                "pe_ntm report_price db_close eps_reported eps_implied",
            ),
            ("friday_coverage", audit, "friday", ""),
            (
                "cn_scope",
                cn,
                "code",
                "eligible_months raw_points_if_supported prior_blank_sample_keys",
            ),
        ]:
            cols = list(data[0])
            fields = [k + " " + ("real" if k in num.split() else "text") for k in cols]
            mem.execute(
                "create table "
                + key
                + " ("
                + ",".join(fields)
                + ",PRIMARY KEY("
                + pk
                + "))"
            )
            mem.executemany(
                "insert into " + key + " values(" + ",".join("?" for _ in cols) + ")",
                [[r[k] or None for k in cols] for r in data],
            )
            check(
                mem.execute("select count(*) from " + key).fetchone()[0] == len(data),
                key,
            )
        mem.commit()
        with closing(sqlite3.connect(database)) as target:
            mem.backup(target)
    with closing(
        sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)
    ) as db:
        check(db.execute("pragma integrity_check").fetchone()[0] == "ok", "sqlite")
        check(
            db.execute(
                "select count(*),count(SPX_fed_implied_eps),count(SPX_factset_report_pe),count(NDX_research_pe),count(NDX_eps_if_month_end) from monthly_comparison"
            ).fetchone()
            == (203, 201, 120, 128, 127),
            "coverage",
        )
        print("coverage", dict(Counter(x["state"] for x in audit)), "reports", len(f))
    summary = dict(
        fridays=dict(Counter(x["state"] for x in audit)),
        total=len(audit),
        files={
            p.name: digest(p) for p in R.iterdir() if p.suffix in (".csv", ".sqlite")
        },
    )
    (R / "verification.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf8"
    )


def bundle():
    final = D / "美国指数前瞻估值与2010扩展核验.zip"
    with zipfile.ZipFile(final, "w", zipfile.ZIP_DEFLATED) as z:
        for p in sorted(R.iterdir()):
            if p.is_file():
                z.write(p, p.name)
    with zipfile.ZipFile(final) as z:
        check(z.testzip() is None, "zip")


if __name__ == "__main__":
    build()
    bundle()
