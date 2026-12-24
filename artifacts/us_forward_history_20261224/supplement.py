"""Sample alternative published A editions for stale monthly records first.
Then cover Friday editions 2021-present, excluding known holidays and already read reports."""

from datetime import timedelta
from reports import date, sys, time, read, get, F
from monthly import norm_index, seed, months


def known():
    return {
        r["report_date"]
        for r in (read(p) for p in F.glob("*.json"))
        if r.get("report_date")
    } | {v["publication_date"] for v in seed}


def run(mode):
    dates = known()
    pending = []
    if mode == "month":
        for end in [date(2026, 12, 24), *months()]:
            vals = [v for v in dates if v.startswith(end.isoformat()[:7])]
            if not vals:
                continue
            b = date.fromisoformat(max(vals))
            day = end - timedelta(days=(end.weekday() - 4) % 7)
            while day > b:
                if day.month == 12 and day.day >= 23:
                    day -= timedelta(weeks=1)
                    continue
                if day.year < 2020:
                    break
                idx = norm_index(day)
                main = F / f"{day}_{idx}.json"
                if not main.exists() or read(main).get("http") == 404:
                    pending.append((day, idx, "A" if main.exists() else ""))
                    break
                day -= timedelta(weeks=1)
    else:
        day = date(2026, 12, 18)
        while day >= date(2021, 1, 1):
            if (
                not (
                    day.month == 12 and day.day >= 24 or day.month == 1 and day.day == 1
                )
                and day.isoformat() not in dates
            ):
                pending.append((day, 0, ""))
            day -= timedelta(days=7)
    fails = 0
    for day, i, tag in pending:
        if (F / f"{day}_{i}{tag}.json").exists() or day.isoformat() in dates:
            continue
        r = get(day, i, tag)
        print(day, tag, r.get("http"), r.get("pe_ntm"), flush=True)
        fails = 0 if r.get("http") == 200 else fails + 1
        if fails >= 7:
            break
        time.sleep(0.51)


if __name__ == "__main__":
    run(sys.argv[1])
