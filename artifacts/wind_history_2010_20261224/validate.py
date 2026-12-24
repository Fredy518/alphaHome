"""Offline validation of final evidence, no provider or database writes."""

from collections import defaultdict
from fetch import (
    D,
    ROOT,
    read,
    sha,
    save,
    digest,
    check,
    profile,
    fields,
    UNITS_ALL,
    ALL,
    NH,
    audit,
    previous,
    loadplan,
    datetime,
    targets,
    acceptable,
    fx,
)
from bulk import PILOTS, eligible
import csv
import hashlib
import io

PLAN = "243da81a0018d018eface18e42cc85c48ac96cdad4eb7de1dfa6669251ad0e7b"
APPROVED = "2e5a156101895ba8e9f8b53c71ed04112a08edbc11d48312d0b9148d153199cc"
ARCHIVE = D / "WindWSS_NH0200_2010_2013.json"
SQL = ROOT / "scripts/production/migrations/20261224_wind_history_2010.sql"


def stable_save(p, item):
    if not p.exists():
        save(p, item)
    check(sha(read(p)) == sha(item), str(p))


def sheet(p, header, rows):
    stream = io.StringIO(newline="")
    w = csv.writer(stream)
    w.writerow(header)
    w.writerows(rows)
    contents = stream.getvalue().encode("utf-8-sig")
    if not p.exists():
        with p.open("xb") as out:
            out.write(contents)
    check(contents == p.read_bytes(), p)


def validated():
    p = loadplan(PLAN)
    cfg = read(D / "approved.json")
    check(sha(cfg) == APPROVED and cfg["plan"] == PLAN, "frozen")
    scope = set(map(tuple, p["keys"]))
    wanted = {k for k in scope if eligible(k)}
    skip = set(map(tuple, cfg["skip"]))
    sent = previous(PLAN)
    check(len(sent) == 1419 and scope - sent == skip and len(wanted) == 1400, "scope")
    good = {}
    blanks = set()
    proofs = {}
    stats = {}
    names = sorted(
        PILOTS + list(cfg["batches"]), key=lambda part: read(D / (part + ".sent"))["at"]
    )
    check(set(names) == {p.stem for p in D.glob("*.sent")}, "batch names")
    end = None
    log = []
    for name in names:
        marker = read(D / (name + ".sent"))
        rec = read(D / (name + ".json"))
        check(name in PILOTS or marker["keys"] == cfg["batches"][name], name)
        check(end is None or marker["at"] >= end, "parallel requests")
        end = rec["observed_at"]
        f = digest(D / (name + ".json"))
        if name in PILOTS:
            check(cfg["checked"][name] == f, "pilot")
        proofs[name + ".json"] = f
        proofs[name + ".sent"] = digest(D / (name + ".sent"))
        ok, bad = audit(name, PLAN)
        check(all(x == ["blank", None, ""] for x in bad.values()), "unexpected status")
        good.update(ok)
        blanks.update(bad)
        log.append((name, marker["at"], end, len(ok) + len(bad), len(ok), len(bad), f))
    check(
        set(good) == wanted and blanks == sent - wanted and len(blanks) == 19, "missing"
    )
    sheet(
        D / "batches.csv",
        ["batch", "start", "end", "submitted", "valid", "blank", "receipt_sha256"],
        log,
    )
    keys = targets(p["cal"])
    sheet(
        D / "gaps.csv",
        ["code", "obs_date", "field", "reason", "requested"],
        [
            (
                c,
                d,
                f,
                "WSS_blank" if k in blanks else "before_verified_start_unrequested",
                int(k in blanks),
            )
            for k in keys
            if k not in good
            for c, d, f in [k]
        ],
    )
    groups = defaultdict(list)
    nh = []
    p0 = []
    raw = []
    for k in keys:
        if k not in good:
            continue
        c, d, f = k
        v, t, src = good[k]
        dt = datetime.fromisoformat(t)
        check(dt.tzinfo and t[:10] > d and acceptable(k, v), k)
        groups[c, f].append((d, v))
        if c == NH:
            nh.append(
                dict(
                    code=c,
                    date=d,
                    field=f,
                    value=v,
                    observed_at=t,
                    source=src + ".json",
                )
            )
        else:
            p0.append((profile(c), d, c, f, v, UNITS_ALL[f], "WSS", t))
        raw.append((profile(c), d, c, f, v, UNITS_ALL[f], t, src, fx(k)))
    check((len(p0), len(nh)) == (1352, 48), "rows")
    for (c, f), vals in groups.items():
        ds = [d for d, v in vals]
        vs = [v for d, v in vals]
        ordinals = [int(d[:4]) * 12 + int(d[5:7]) for d in ds]
        check(ordinals == list(range(min(ordinals), max(ordinals) + 1)), (c, f, "gap"))
        check(len(set(vs)) > len(vs) // 2, (c, f, "flat"))
        changes = [(d, v / prev - 1) for (_, prev), (d, v) in zip(vals, vals[1:])]
        stats[c + "/" + f] = dict(
            n=len(ds),
            first=ds[0],
            last=ds[-1],
            low=min(vs),
            high=max(vs),
            distinct=len(set(vs)),
            max_move=max(changes, key=lambda z: abs(z[1])),
        )
    for c in ALL:
        check({k[1] for k in groups if k[0] == c} == set(fields(c)), c)
    for c in ["CBA00101.CS", "CBA00601.CS"]:
        for (d, t), (d2, x) in zip(
            groups[c, "duration"], groups[c, "convexity"], strict=True
        ):
            check(d == d2 and x > t * t, (d, c, t, x))
    sheet(
        D / "added.csv",
        [
            "profile",
            "obs_date",
            "code",
            "field",
            "value",
            "unit",
            "observed_at",
            "batch",
            "verified_formula",
        ],
        [(*x[:-1], "'" + x[-1]) for x in raw],
    )
    stable_save(
        ARCHIVE,
        dict(
            api="WSS",
            field="close",
            frequency="monthly",
            receipts={v["source"]: proofs[v["source"]] for v in nh},
            observations=nh,
        ),
    )
    manifest = dict(
        plan=PLAN,
        selection=APPROVED,
        # The signed-off SQL used LF and a final blank line. Reproduce that
        # exact serialization even on a CRLF checkout of the migration.
        migration=hashlib.sha256(
            (SQL.read_text(encoding="utf8").rstrip("\n") + "\n\n").encode("utf8")
        ).hexdigest(),
        archive=digest(ARCHIVE),
        proofs=proofs,
        data=sha([p0, nh]),
        counts=dict(
            target=len(scope),
            requested=len(sent),
            valid=len(good),
            empty=len(blanks),
            skipped=len(skip),
            p0=len(p0),
            p1=len(nh),
        ),
        stats=stats,
    )
    stable_save(D / "validated.json", manifest)
    return manifest, p0, nh


if __name__ == "__main__":
    m, *_ = validated()
    print(m["counts"])
    for k, s in sorted(m["stats"].items()):
        print(
            k,
            s["n"],
            round(s["low"], 4),
            round(s["high"], 4),
            s["max_move"][0],
            round(s["max_move"][1], 4),
        )
