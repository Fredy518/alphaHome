"""Temporary, single-host writer until the desktop world_close handover.

Run from the AlphaHome root. Without --apply the transaction is rolled back.
"""

from __future__ import annotations

import argparse
import gzip
import math
import os
import sys
from contextlib import closing
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from alphahome.fetchers.sources.yahoo.etf_quality import (
    FIRST_TRADE,
    TOL,
    check_frame,
    latest_close,
    sessions,
    verified_series,
)
from alphahome.governance.local import (
    canonical,
    fingerprint,
    local_target,
    now,
    read,
    save,
)
from alphahome.governance.nav import identity

COLUMNS = [
    "series_id",
    "date",
    "value",
    "adjusted_close",
    "distribution",
    "capital_gain",
    "split_ratio",
]
SOURCE = "yahoo.global_etf_returns"
CODES = list(FIRST_TRADE)


def read_scope(q):
    q.execute(
        f"SELECT {','.join(COLUMNS)},update_time FROM {SOURCE} "
        "WHERE series_id=ANY(%s) ORDER BY series_id,date",
        (CODES,),
    )
    return q.fetchall()


def changes(before, rows):
    """Return only new bars or distribution rebases. Quarantine other revisions."""
    old = {r[:2]: r[2:7] for r in before}
    new = {r[:2]: r[2:] for r in rows}
    if (
        len(new) != len(rows)
        or old.keys() - new.keys()
        or {k[0] for k in new} != set(CODES)
    ):
        raise ValueError("duplicate, missing or out-of-scope keys")
    rebase = set()
    for key, prev in old.items():
        cur = new[key]
        if prev[0] != cur[0] or prev[2:] != cur[2:]:
            raise ValueError(f"review historical close/action {key}")
        if not math.isclose(prev[1], cur[1], rel_tol=TOL):
            rebase.add(key[0])
    for s in rebase:
        last = max(d for code, d in old if code == s)
        if not any(
            code == s and d > last and any(v[2:]) for (code, d), v in new.items()
        ):
            raise ValueError(f"unexplained adjustment change {s}")
    return [r for r in rows if r[:2] not in old or r[0] in rebase], sorted(rebase)


def massive(q, rows):
    lookup = {r[:2]: r[2] for r in rows}
    q.execute(
        "SELECT ticker,trade_date,close FROM massive.stock_us_daily "
        "WHERE ticker=ANY(%s) AND trade_date<=%s ORDER BY 1,2",
        (CODES, max(d for _, d in lookup)),
    )
    observed = q.fetchall()
    result = {}
    for s in CODES:
        matches = [
            (d, abs(lookup[s, d] - float(px)))
            for code, d, px in observed
            if code == s and (s, d) in lookup
        ]
        if len(matches) < 500 or any(
            not math.isfinite(e) or e > 0.010001 for _, e in matches
        ):
            raise ValueError(f"Massive overlap review {s}")
        result[s] = {
            "n": len(matches),
            "first": matches[0][0],
            "last": matches[-1][0],
            "max_diff_usd": max(e for _, e in matches),
        }
    return result


def store(q, rows, folder, report):
    q.execute("SET LOCAL lock_timeout='4s'")
    q.execute("SET LOCAL statement_timeout='60s'")
    q.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s))", (SOURCE,))
    if not q.fetchone()[0]:
        raise RuntimeError("another ETF run")
    q.execute(f"LOCK TABLE {SOURCE} IN SHARE ROW EXCLUSIVE MODE")
    before = read_scope(q)
    report.update(before=fingerprint(before), before_rows=len(before))
    with gzip.open(folder / "before.json.gz", "wt", encoding="utf8") as f:
        f.write(canonical(before))
    delta, rebase = changes(before, rows)
    report.update(rebased=rebase, inserted=len(rows) - len(before), writes=len(delta))
    if delta:
        execute_values(
            q,
            f"""INSERT INTO {SOURCE} AS prior ({",".join(COLUMNS)}) VALUES %s
                ON CONFLICT (series_id,date) DO UPDATE
                SET adjusted_close=EXCLUDED.adjusted_close,update_time=CURRENT_TIMESTAMP
                WHERE prior.adjusted_close IS DISTINCT FROM EXCLUDED.adjusted_close""",
            delta,
            page_size=1000,
        )
    actual = read_scope(q)
    if len(actual) != len(rows):
        raise ValueError("row count")
    expected = {r[:2]: r[2:] for r in rows}
    for r in actual:
        v = expected[r[:2]]
        if r[2] != v[0] or r[4:7] != v[2:] or not math.isclose(r[3], v[1], rel_tol=TOL):
            raise ValueError("stored values differ")
    df = pd.DataFrame([r[:7] for r in actual], columns=COLUMNS)
    for key in COLUMNS[2:]:
        df[key] = df[key].astype(float)
    for s in CODES:
        check_frame(s, df[df.series_id == s], sessions(FIRST_TRADE[s], report["as_of"]))
    report.update(after=fingerprint(actual), after_rows=len(actual))
    q.execute(
        """SELECT count(*) FROM rawdata.global_etf_returns a
              JOIN features.global_allocation_levels b
                ON b.asset_id='ETF:'||a.series_id AND b.date=a.date
              WHERE a.series_id=ANY(%s) AND b.level=a.adjusted_close AND b.currency='USD'""",
        (CODES,),
    )
    if q.fetchone()[0] != len(rows):
        raise ValueError("research view mismatch")


def run(root, apply=False, force=False):
    stamp = now()
    folder = root / "runs" / stamp.strftime("%Y%m%d-%H%M%S-%f")
    folder.mkdir(parents=True, exist_ok=False)
    receipt = folder / "receipt.json"
    report = {"started": stamp, "status": "running", "series": {}, "apply": apply}
    save(receipt, report)
    try:
        cfg = read(root / "target.json")
        if (
            os.environ.get("COMPUTERNAME", "").upper() != "R9000X"
            or cfg["symbols"] != CODES
        ):
            raise RuntimeError("host or scope mismatch")
        day = latest_close(stamp)
        report["as_of"] = day
        last = root / "accepted.json"
        with closing(
            psycopg2.connect(
                **local_target(),
                application_name="alphahome_etf_close",
                connect_timeout=10,
            )
        ) as db:
            with db, db.cursor() as q:
                if identity(q) != cfg["target"]:
                    raise RuntimeError("wrong cluster")
                if apply and not force and last.exists():
                    ok = read(last)
                    if ok["as_of"] == day.isoformat() and ok["after"] == fingerprint(
                        read_scope(q)
                    ):
                        report.update(
                            status="already_accepted",
                            prior=ok["started"],
                            after=ok["after"],
                        )
                        return report
            rows = []
            for s in CODES:
                frame, info = verified_series(s, day)
                report["series"][s] = info
                rows.extend(
                    tuple(None if pd.isna(x) else x for x in row)
                    for row in frame[COLUMNS].itertuples(index=False, name=None)
                )
            with gzip.open(folder / "source.json.gz", "wt", encoding="utf8") as f:
                f.write(canonical(rows))
            report.update(source=fingerprint(rows))
            with db.cursor() as q:
                if identity(q) != cfg["target"]:
                    raise RuntimeError("wrong cluster")
                report["massive"] = massive(q, rows)
                store(q, rows, folder, report)
                save(receipt, dict(report, status="prepared"))
            if apply:
                db.commit()
                report["status"] = "accepted"
                save(last, report)
            else:
                db.rollback()
                report["status"] = "rehearsed"
            return report
    except Exception as exc:
        report.update(
            status="failed",
            error=type(exc).__name__,
            reason=str(exc)[:160]
            if isinstance(exc, ValueError)
            else "check source or target",
        )
        raise
    finally:
        report["ended"] = now()
        save(receipt, report)
        save(root / "latest.json", report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Recheck the source even when already accepted",
    )
    args = parser.parse_args()
    try:
        print(run(args.root, args.apply, args.force)["status"])
    except Exception as exc:  # noqa: BLE001 - scheduled CLI never prints connection details
        print(type(exc).__name__, file=sys.stderr)
        sys.exit(1)
