"""Run only the frozen post-pilot selection. An interrupted claim is never resubmitted."""

from collections import defaultdict
from fetch import (
    D,
    loadplan,
    audit,
    check,
    sys,
    sha,
    save,
    read,
    digest,
    previous,
    submit,
    sessions,
    targets,
    CODES,
)

PILOTS = ["pilot", "test_dates", "test_ndx", "start_ndx"]


def eligible(k):
    c, d, f = k
    return not (
        (c == "NDX.GI" and d < "2011-04-01")
        or (c == "N225.GI" and f == "pe_ttm" and d < "2010-02-01")
    )


def preview(h):
    p = loadplan(h)
    need = set(map(tuple, p["need"]))
    check(sha(sessions()) == sha(p["cal"]), "calendar drift")
    good = {}
    blank = {}
    evidence = {}
    tested = defaultdict(set)
    for name in PILOTS:
        a, b = audit(name, h)
        check(all(z == ["blank", None, ""] for z in b.values()), "error or outlier")
        good.update(a)
        blank.update(b)
        evidence[name] = digest(D / (name + ".json"))
        for (c, d, f), (v, *_) in a.items():
            tested[c, f].add(v)
    check(
        len(good) == 60
        and len(blank) == 19
        and len(tested) == 17
        and min(map(len, tested.values())) >= 2,
        "pilot",
    )
    check(
        all(eligible(k) for k in good) and not any(eligible(k) for k in blank),
        "availability",
    )
    check((set(good) | set(blank)) <= need, "scope")
    batches = defaultdict(list)
    skip = []
    for k in targets(p["cal"]):
        c, d, f = k
        if k not in need or k in good or k in blank:
            continue
        if not eligible(k):
            skip.append(k)
            continue
        name = "y" + d[:4]
        if c not in CODES and d[:4] in ("2012", "2013"):
            name = "cn2012_13"
        batches[name].append(k)
    check(
        len(skip) == 27 and all(k[0] == "NDX.GI" and k[1][:4] == "2010" for k in skip),
        "exclude",
    )
    check(
        sum(map(len, batches.values())) == 1340
        and max(map(len, batches.values())) <= 150,
        "budget",
    )
    return dict(
        batches=batches,
        plan=h,
        checked=evidence,
        skip=skip,
        observations=1400,
        limit=1419,
    )


def run(h, proof):
    data = preview(h)
    check(sha(data) == proof == sha(read(D / "approved.json")), "batch list mismatch")
    for label, b in data["batches"].items():
        if (D / (label + ".sent")).exists():
            check(read(D / (label + ".sent"))["keys"] == list(map(list, b)), label)
            ok, bad = audit(label, h)
        else:
            check(len(previous(h)) + len(b) <= data["limit"], "cap")
            ok, bad = submit(label, b, h)
        check(not bad and len(ok) == len(b), (label, list(bad.items())[:4]))
        groups = defaultdict(list)
        for (c, d, f), (v, *_) in ok.items():
            groups[c, f].append(v)
        check(
            all(len(s) < 4 or len(set(s)) > 1 for s in groups.values()),
            ("static", label),
        )
    print("verified requests", len(previous(h)), flush=True)


if __name__ == "__main__":
    h = sys.argv[2]
    if sys.argv[1] == "plan":
        data = preview(h)
        save(D / "approved.json", data)
        print(sha(data), {k: len(v) for k, v in data["batches"].items()})
    elif sys.argv[1] == "run":
        run(h, sys.argv[3])
