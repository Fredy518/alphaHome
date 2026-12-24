"""Read published Friday issues in the verified filename families, newest first.
The bulletin date is separate from the end of the month and from any index quote date."""

from datetime import timedelta
from reports import F, read, time, get, date, sys, D
from calendar import monthrange

seed = read(D.parent / "issuer_valuations_20261224" / "factset_parser.json")


def months():
    for y in range(2026, 2016, -1):
        for m in range(12, 0, -1):
            if y == 2026 and m == 12:
                continue
            yield date(y, m, monthrange(y, m)[1])


def norm_index(day):
    if day >= date(2020, 7, 1):
        return 0
    if day >= date(2017, 10, 1):
        return 1
    if day >= date(2017, 2, 1):
        return 2
    return 3


def run(n):
    fails = 0
    for end in months():
        last = end - timedelta(days=(end.weekday() - 4) % 7)
        d = last - timedelta(days=7 * n)
        if d.month != end.month:
            continue
        if d.month == 12 and d.day >= 24:
            continue
        k = d.isoformat()[:7]
        if n and any(
            x.get("pe_ntm")
            for x in [read(p) for p in F.glob(k + "*.json")]
            + [v for v in seed if v["publication_date"].startswith(k)]
        ):
            continue
        if any(v["publication_date"] == d.isoformat() for v in seed):
            continue
        idx = norm_index(d)
        if (F / (d.isoformat() + "_" + str(idx) + ".json")).exists():
            continue
        v = get(d, idx)
        print(d, v.get("http"), v.get("pe_ntm"), flush=True)
        fails = 0 if v.get("http") == 200 else fails + 1
        if fails >= 6:
            print("Stop for path review")
            break
        time.sleep(0.45)


if __name__ == "__main__":
    run(int(sys.argv[1]))
