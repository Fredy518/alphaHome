"""Research only. Reconcile public index NTM reports to AlphaDB; never write estimates."""

from deploy import D, read, closing, get_database_url, psycopg2, check
import csv
from datetime import date
import json
from collections import Counter


def main():
    src = read(D / "us_sources.json")
    dates = [r["as_of"] for r in src]
    with closing(psycopg2.connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(
                """SELECT 'NDX',date::text,value FROM rawdata.global_reference_indices
    WHERE series_id='^NDX' AND date BETWEEN %s::date-7 AND %s::date
    UNION ALL SELECT 'SPX',trade_date::text,close::float8 FROM rawdata.index_global
    WHERE ts_code='SPX' AND trade_date BETWEEN %s::date-7 AND %s::date""",
                (min(dates), max(dates)) * 2,
            )
            prices = {(c, d): v for c, d, v in cur.fetchall()}
    seen = set()
    rows = []
    for r in sorted(src, key=lambda a: (a["as_of"], a["benchmark"])):
        c, d, pe = r["benchmark"], r["as_of"], r["pe_ntm"]
        published = "eps_ntm" in r
        method = "FactSet" if published else "Nasdaq"
        check((method, c, d) not in seen and pe > 0, "duplicate or invalid PE")
        seen.add((method, c, d))
        if published:
            check(r["publication_date"] >= d, "publication")
        db_close = prices[c, d]
        close_ok = abs(db_close - r["display_close"]) <= (
            0.0051 if published else 0.5001
        )
        if published:
            check(
                abs(db_close / r["eps_ntm"] - pe) <= 0.0501,
                "PE inconsistent with published EPS",
            )
        estimate = db_close / pe if close_ok else None
        matches = []
        if not close_ok:
            matches = [
                day
                for (sym, day), px in prices.items()
                if sym == c
                and abs(px - r["display_close"]) <= 0.5001
                and 0 < (date.fromisoformat(d) - date.fromisoformat(day)).days <= 7
            ]
        half = 0.05 if published else 0.005
        rows.append(
            dict(
                source=method,
                benchmark=c,
                as_of=d,
                publication_date=r.get("publication_date", ""),
                report_close=r["display_close"],
                db_close=round(db_close, 5),
                pe_ntm=pe,
                eps_ntm_source=r.get("eps_ntm", ""),
                eps_ntm_implied=round(estimate, 5) if estimate else "",
                lower_from_pe_precision=round(db_close / (pe + half), 5)
                if estimate
                else "",
                upper_from_pe_precision=round(db_close / (pe - half), 5)
                if estimate
                else "",
                abs_error_pct=round(abs(estimate / r["eps_ntm"] - 1) * 100, 5)
                if estimate and published
                else "",
                check="matched" if close_ok else "quarantine",
                possible_price_date="|".join(matches),
                source_url=r["source_url"],
            )
        )
    for m in [r for r in read(D / "factset_reports.json")]:
        rows.append(
            dict(
                source="FactSet Earnings Insight",
                benchmark="SPX",
                check="report_date_only",
                **m,
            )
        )
    with (D / "美股前瞻估值实测.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    results = dict(
        rows=len(rows),
        statuses=dict(Counter(r["check"] for r in rows)),
        paired_nasdaq=len(
            {
                r["as_of"]
                for r in rows
                if r["source"] == "Nasdaq"
                and r["check"] == "matched"
                and sum(
                    t["source"] == "Nasdaq"
                    and t["check"] == "matched"
                    and t["as_of"] == r["as_of"]
                    for t in rows
                )
                == 2
            }
        ),
        factset_max_error_pct=max(
            x["abs_error_pct"] for x in rows if x.get("eps_ntm_source")
        ),
        quarantined=[
            (x["benchmark"], x["as_of"], x["possible_price_date"])
            for x in rows
            if x["check"] == "quarantine"
        ],
    )
    for r in rows:
        if r.get("eps_ntm_source") or r.get("as_of") == "2026-12-15":
            print(
                {
                    k: r[k]
                    for k in [
                        "benchmark",
                        "as_of",
                        "db_close",
                        "pe_ntm",
                        "eps_ntm_source",
                        "eps_ntm_implied",
                        "abs_error_pct",
                    ]
                }
            )
    print(results)
    (D / "us_check.json").write_text(json.dumps(results, indent=2), encoding="utf8")


if __name__ == "__main__":
    main()
