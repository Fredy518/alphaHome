"""Small monthly EDB history extension with immutable requests. No replay."""

import sys
import json
import hashlib
import math
from datetime import date, datetime
from contextlib import closing
from pathlib import Path
from calendar import monthrange
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
from psycopg2 import connect
from openpyxl import load_workbook

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
sys.path.insert(0, str(ROOT))
from alphahome.common.config_manager import get_database_url  # noqa: E402
from alphahome.fetchers.sources.wind import shared_archive as shared  # noqa: E402
from alphahome.fetchers.sources.wind.wind_excel import _bridge, _edb  # noqa: E402

A = ["G0002323", "G0002324"]
B = ["M0000557", "M0000561"]
C = A + B
HIST = sorted(shared.MONTHLY)
SH = ZoneInfo("Asia/Shanghai")


def now():
    return datetime.now(SH).isoformat()


def ensure(ok, msg):
    if not ok:
        raise ValueError(str(msg))


def sha(v):
    return hashlib.sha256(
        json.dumps(
            v, sort_keys=True, ensure_ascii=False, default=str, allow_nan=False
        ).encode()
    ).hexdigest()


def digest(f):
    return hashlib.sha256(f.read_bytes()).hexdigest()


def read(f):
    return json.loads(f.read_text(encoding="utf-8-sig"))


def save(f, v):
    with f.open("x", encoding="utf8") as out:
        json.dump(v, out, ensure_ascii=False, indent=1, default=str, allow_nan=False)


def fixed(f, v):
    if not f.exists():
        save(f, v)
    ensure(sha(v) == sha(read(f)), f)


def q(sql, args=()):
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()


def dates():
    return [
        date(y, m, monthrange(y, m)[1]).isoformat()
        for y in range(2010, 2014)
        for m in range(1, 13)
    ]


def definitions():
    rows = q("""select code,title,'月',coalesce(unit,'') from wind.p0_definition where profile='macro_month' and api='EDB'
           union all select code,title,frequency,coalesce(unit,'') from wind.p1_definition where frequency='月' and api='EDB'""")
    ensure(sorted(r[0] for r in rows) == HIST, "definitions")
    return {r[0]: list(r[1:]) for r in rows}


def live_check():
    ensure(
        q("select current_database(),pg_is_in_recovery()") == [("alphadb", False)],
        "primary",
    )
    ensure(
        not shared.pending_files(
            shared.directory(),
            dict(q("select archive_file,sha256 from wind.shared_archive")),
        ),
        "check shared",
    )
    ensure(
        not q(
            """select code from wind.p0_observation where code=any(%s) and obs_date between '20100101' and '20131231'
         union all select code from wind.p1_observation where code=any(%s) and obs_date between '20100101' and '20131231'
         union all select code from wind.shared_review where code=any(%s) and obs_date between '20100101' and '20131231'""",
            (A, B, C),
        ),
        "existing values",
    )


def plan():
    live_check()
    before = q(
        "select code,first_date,last_date,n,timed,review_rows from wind.shared_coverage where frequency='月' order by 1"
    )
    archive = {}
    for p in shared.directory().parent.parent.rglob("*原频率.json"):
        content = read(p)
        for c, s in content.get("series", {}).items():
            if c not in HIST:
                continue
            vals = [v["period_end"] for v in s["observations"]]
            if c in C:
                ensure(
                    not set(vals).intersection(dates()), ("existing archive", p.name, c)
                )
            archive.setdefault(c, []).append(
                [p.name, s.get("source_range"), min(vals), max(vals), digest(p)]
            )
    ensure(
        all(
            any(a[1] and a[1][0] == "2017-01" for a in archive[c])
            for c in ["M6179492", "M6179495"]
        ),
        "TSF start",
    )
    ensure(
        any(c == "M0001622" and str(start) <= "2010-01-31" for c, start, *_ in before),
        "fiscal deposits",
    )
    return dict(
        defs=definitions(),
        archive=archive,
        before=before,
        codes=C,
        frequency="M",
        cap=192,
        batches={
            "q1": dates()[:3],
            "remainder2010": dates()[3:12],
            "y2011": dates()[12:24],
            "y2012": dates()[24:36],
            "y2013": dates()[36:],
        },
    )


def grid(label, token):
    p = read(D / "edb_plan.json")
    marker = read(D / (label + ".edb.sent"))
    log = read(D / (label + ".edb.json"))
    f = D / log["file"]
    days = p["batches"][label]
    ensure(
        marker["plan"] == token == sha(p)
        and marker["codes"] == C
        and marker["dates"] == days
        and log["sha"] == digest(f)
        and marker["at"] < log["at"],
        label,
    )
    with closing(load_workbook(f, read_only=True, data_only=True)) as book:
        sh = book.active
        rows = list(sh.values)
        ensure([v[0].date().isoformat() for v in rows[9:]] == days, (label, len(rows)))
        for i, c in enumerate(C, 1):
            ensure(
                [rows[2][i], rows[3][i], rows[4][i] or ""] == p["defs"][c]
                and rows[5][i] == c,
                (c, rows[2][i], rows[3][i], rows[4][i]),
            )
        _edb.read_edb_sheet(
            sh, C, days[0].replace("-", ""), days[-1].replace("-", ""), "M"
        )
    return rows, log


def submit(label, token):
    p = read(D / "edb_plan.json")
    ensure(
        sha(p) == token
        and p["codes"] == C
        and p["cap"] == 192
        and p["frequency"] == "M",
        "plan",
    )
    days = p["batches"][label]
    ensure([d for ds in p["batches"].values() for d in ds] == dates(), "dates")
    out = D / ("WindEDB_2010_2013_" + label + ".xlsx")
    if (D / (label + ".edb.sent")).exists():
        return grid(label, token)
    live_check()
    past = [d for f in D.glob("*.edb.sent") for d in read(f)["dates"]]
    ensure(
        not out.exists() and not set(past) & set(days) and len(past + days) * 4 <= 192,
        "duplicate",
    )
    with TemporaryDirectory(prefix="wind-excel-") as tmp:
        folder = Path(tmp)
        save(folder / "request.json", dict(kind="edb", codes=C, timeout=110))
        _edb._request_book(
            folder / "request.xlsx",
            C,
            days[0][:7].replace("-", "") + "01",
            days[-1].replace("-", ""),
            "M",
        )
        save(D / (label + ".edb.sent"), dict(plan=token, at=now(), codes=C, dates=days))
        _bridge._run(folder, 110)
        with out.open("xb") as f:
            f.write((folder / "response.xlsx").read_bytes())
        save(D / (label + ".edb.json"), dict(file=out.name, at=now(), sha=digest(out)))
    return grid(label, token)


def assess(rows):
    for r in rows[9:]:
        for c, v in zip(C, r[1:], strict=True):
            if c in B and v in (None, -999999, 0):
                continue
            ensure(
                type(v) in (int, float)
                and math.isfinite(v)
                and (15 < v < 90 if c in A else -100 < v < 350),
                (r[0], c, v),
            )
    ensure(
        all(
            len({row[i] for row in rows[9:]} - {0, None, -999999}) >= 2 for i in [1, 2]
        ),
        "static ISM",
    )


if __name__ == "__main__":
    if sys.argv[1] == "plan":
        p = plan()
        save(D / "edb_plan.json", p)
        print(sha(p), p["defs"], {k: len(v) for k, v in p["archive"].items()})
    elif sys.argv[1] == "pilot":
        rows, _ = submit("q1", sys.argv[2])
        print(rows[6:])
        assess(rows)
    elif sys.argv[1] == "bulk":
        token = sys.argv[2]
        pilot, log = grid("q1", token)
        assess(pilot)
        ensure(log["sha"] == sys.argv[3], "pilot")
        for name in list(read(D / "edb_plan.json")["batches"])[1:]:
            rows, _ = submit(name, token)
            assess(rows)
            print(
                name,
                len(rows) - 9,
                [
                    (r[0].date().isoformat(), c, v)
                    for r in rows[9:]
                    for c, v in zip(C, r[1:])
                    if v in (0, None, -999999)
                ],
                flush=True,
            )
