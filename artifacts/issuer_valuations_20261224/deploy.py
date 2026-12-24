"""Transactional seed deployment. A committed version is only read back, never reloaded."""

import sys
import csv
import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path
from contextlib import closing
import psycopg2
import psycopg2.extras

D = Path(__file__).resolve().parent
P = D.parent / "wind_overseas_history_20261224"
ROOT = D.parents[1]
sys.path.insert(0, str(ROOT))
from alphahome.fetchers.sources.issuer_valuation import (
    normalize,
    SOURCES,
    COLUMNS,
)
from alphahome.common.config_manager import get_database_url

SQL = ROOT / "scripts/production/migrations/20261224_issuer_valuation_monthly.sql"


def read(p):
    return json.loads(p.read_text(encoding="utf-8-sig"))


def now():
    return datetime.now(timezone.utc).isoformat()


def sha(x):
    return hashlib.sha256(
        json.dumps(
            x, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
        ).encode()
    ).hexdigest()


def check(c, msg):
    if not c:
        raise ValueError(str(msg))


def saved(p, a):
    with p.open("x", encoding="utf8") as fp:
        json.dump(a, fp, ensure_ascii=False, sort_keys=True, default=str, indent=1)


def seed():
    public = P / "public"
    parser = read(D / "parser_check.json")
    check(
        set(parser) == set(SOURCES)
        and all(r["identical_fields"] for r in parser.values()),
        "parser",
    )
    rows = [read(p) for p in sorted(public.glob("stoxx_*.json"))] + [
        read(p) for p in sorted(public.glob("MSCI*.json"))
    ]
    check(len(rows) == 42 and len(set(r["sha256"] for r in rows)) == 42, "source count")
    check(
        set(read(public / "stoxx_current.json")["links"])
        == set(
            r["url"] for r in rows if r["name"].startswith("STOXX") and "links" not in r
        ),
        "archive",
    )
    names = {v[0]: k for k, v in SOURCES.items()}
    with (P / "指数公司估值样本.csv").open(encoding="utf-8-sig") as fp:
        orig = {v["sha256"]: v for v in csv.DictReader(fp)}
    check(len(orig) == 42, "csv")
    batch = []
    for r in rows:
        old = orig[r["sha256"]]
        check(
            all(str(r.get(k) if r.get(k) != None else "") == v for k, v in old.items()),
            r["url"],
        )
        a = normalize(names[r["name"]], r)
        batch.append(tuple(a[k] for k in COLUMNS))
    check(len(set((b[1], b[3]) for b in batch)) == 42, "keys")
    for sid in SOURCES:
        months = sorted(b[3].year * 12 + b[3].month for b in batch if b[1] == sid)
        end = 2026 * 12 + 11
        check(months == list(range(end - (38 if sid == "SXXP" else 0), end + 1)), sid)
    check(sum(x is not None for b in batch for x in b[5:11]) == 246, "metric count")
    return sorted(batch)


def run(mode, expected=""):
    batch = seed()
    migration = SQL.read_text(encoding="utf8")
    with closing(psycopg2.connect(get_database_url())) as db, db.cursor() as cur:
        db.set_session(readonly=(mode == "verify"), isolation_level="REPEATABLE READ")
        cur.execute(
            "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='35s'; SET LOCAL TIME ZONE 'UTC'"
        )

        def rows(q, args=()):
            cur.execute(q, args)
            return cur.fetchall()

        check(
            rows("select current_database(),pg_is_in_recovery()")
            == [("alphadb", False)],
            "target",
        )

        def wind():
            return sha(
                rows(
                    "select * from wind.monthly_history where profile='global_value' order by month_end,code,field"
                )
            )

        if mode in ("preview", "commit"):
            check(
                rows(
                    "select pg_try_advisory_xact_lock(hashtext('issuer.valuation.20261224'))"
                )[0][0],
                "busy",
            )
            before = rows("""select to_regnamespace('issuer')::text,to_regclass('issuer.global_index_valuation_monthly')::text,
    to_regclass('rawdata.global_index_valuation_monthly')::text,to_regclass('issuer.valuation_attempt')::text""")[
                0
            ]
            check(before == (None, None, None, None), "existing schema or relation")
            base = dict(objects=before, wind_hash=wind())
            digest = sha([base, migration, batch])
            if mode == "commit":
                check(
                    expected == digest == read(D / "preview.json")["binding"], "drift"
                )
            cur.execute(migration)
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO issuer.global_index_valuation_monthly ("
                + ",".join(COLUMNS)
                + ") VALUES %s",
                batch,
            )
            check(cur.rowcount == 42, "seed length")
        elif mode == "verify":
            info = read(D / "preview.json")
            base = info["baseline"]
            digest = sha([base, migration, batch])
            check(digest == info["binding"], "artifact drift")
        else:
            raise ValueError(mode)
        for schema in ["issuer", "rawdata"]:
            actual = rows(
                "select "
                + ",".join(COLUMNS)
                + f" from {schema}.global_index_valuation_monthly order by 1,2,3,4"
            )
            check(batch == actual, schema + " mismatch")
        check(wind() == base["wind_hash"], "wind drift")
        details = rows("""select series_id,min(as_of),max(as_of),count(*),count(distinct month_end),
      count(pe)+count(pe_fwd)+count(pb)+count(dividend_pct)+count(pe_ex_negative)+count(pe_fwd_ex_negative)
      from rawdata.global_index_valuation_monthly group by 1 order by 1""")
        check(
            rows("select count(*) from issuer.valuation_attempt") == [(0,)],
            "unexpected attempts",
        )
        obj = dict(
            mode=mode,
            at=now(),
            baseline=base,
            binding=digest,
            rows=len(batch),
            summary=details,
            metrics=sum(x[-1] for x in details),
            wind_calls=0,
            exact_readback=True,
        )
        if mode == "commit":
            db.commit()
        else:
            db.rollback()
        path = D / (mode + ".json")
        if not path.exists():
            saved(path, obj)
        if mode == "verify":
            with (D / "官方估值入库回读.csv").open(
                "w", encoding="utf-8-sig", newline=""
            ) as fp:
                w = csv.writer(fp)
                w.writerow(COLUMNS)
                w.writerows(actual)
        print(mode, digest, len(batch), obj["metrics"])


if __name__ == "__main__":
    run(*sys.argv[1:])
