"""Read-only acceptance against the archived daily comparison, using exact decimals."""

import csv
from decimal import Decimal as D
from collections import Counter
from pathlib import Path
import psycopg2
from alphahome.common.config_manager import get_database_url


def verify():
    root = Path("artifacts/scope_early")
    with psycopg2.connect(get_database_url()) as db, db.cursor() as c:
        db.set_session(readonly=True)
        c.execute("select * from features.early_daily_units")
        rows = {(r[0], str(r[1])): r[2:] for r in c}
    counts = Counter()
    with (
        (root / "early.csv").open(encoding="utf8") as f,
        (root / "units/checked.csv").open("w", encoding="utf8", newline="") as out,
    ):
        w = csv.writer(out)
        w.writerow(
            [
                "ts_code",
                "trade_date",
                "rule",
                "open",
                "high",
                "low",
                "close",
                "shares",
                "yuan",
                "tiny_shares",
            ]
        )
        for a in csv.reader(f):
            key = tuple(a[:2])
            if key not in rows:
                continue
            rule, n, status, *values = rows.pop(key)
            if status == "review":
                if any(v is not None for v in values):
                    raise ValueError(key)
                counts["review"] += 1
                continue
            o, h, low, p, s, y, t, q, z = map(D, a[2:])
            if status != "normalized" or (
                n < 20 and (rule != "shares_div10" or key[1] != "2000-02-14")
            ):
                raise ValueError(key)
            if rule.startswith("price_div"):
                divisor = D(rule[9:])
                o, h, low, p = [v / divisor for v in (o, h, low, p)]
            elif rule == "amount_div5":
                y /= 5
            elif rule == "shares_mul5":
                s *= 5
            elif rule == "shares_div10":
                s /= 10
            elif rule == "tiny_shares_mul100":
                q *= 100
            else:
                raise ValueError(rule)
            if (
                values != [o, h, low, p, s, y, q]
                or abs(p - t) > D(".005")
                or not all(low - D(".01") <= v <= h + D(".01") for v in (y / s, z / q))
            ):
                raise ValueError(key)
            if abs(q - s) * 100 > (s if rule.startswith("tiny") else q) or abs(
                z - y
            ) * 100 > (y if rule.startswith("tiny") else z):
                raise ValueError(key)
            counts[rule] += 1
            w.writerow([*key, rule, *values])
    if rows or sum(counts.values()) != 10577 or counts["review"] != 5011:
        raise ValueError(counts)
    print(counts)


if __name__ == "__main__":
    verify()
