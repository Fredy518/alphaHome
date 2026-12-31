"""Bounded read-only range checks. Never infer source precision from stored values."""

import re
from collections import defaultdict
from psycopg2 import sql
from .local import save, snapshot, now


def compare_original(original, stored, scale):
    from decimal import Decimal

    a, b = Decimal(str(original)), Decimal(str(stored))
    if not a.is_finite() or not b.is_finite():
        return "invalid"
    if a == b:
        return "exact"
    return (
        "rounding_candidate"
        if abs(a - b) <= Decimal(5).scaleb(-scale - 1)
        else "different"
    )


def audit(fields, out):
    groups = defaultdict(list)
    for r in fields:
        if r["type_status"] in ("smaller_scale", "smaller_integer_capacity"):
            groups[r["target"]].append(r)
    reports = []
    for target, entries in sorted(groups.items()):
        schema, table = target.split(".")
        cols = [sql.Identifier(x["column"]) for x in entries]
        expressions = sql.SQL(",").join(
            sql.SQL(
                "min({0}) filter(where abs({0})<'Infinity'::numeric),"
                "max({0}) filter(where abs({0})<'Infinity'::numeric),"
                "count({0}),count(*) filter(where abs({0})>='Infinity'::numeric)"
            ).format(c)
            for c in cols
        )
        with snapshot(timeout=240) as q:
            q.execute(
                sql.SQL("select count(*),{} from {}").format(
                    expressions, sql.Identifier(schema, table)
                )
            )
            data = q.fetchone()
            for i, entry in enumerate(entries):
                lo, hi, nn, invalid = data[4 * i + 1 : 4 * i + 5]
                p, s = map(int, re.findall(r"\d+", entry["actual_type"]))
                dp, ds = map(int, re.findall(r"\d+", entry["declared_type"]))
                limit = 10 ** (p - s)
                finite = nn > invalid and lo.is_finite() and hi.is_finite()
                maxabs = max(abs(lo), abs(hi)) if finite else None
                reports.append(
                    dict(
                        target=target,
                        column=entry["column"],
                        declared=entry["declared_type"],
                        installed=entry["actual_type"],
                        reason=entry["type_status"],
                        total=data[0],
                        present=nn,
                        nonfinite=invalid,
                        min=str(lo),
                        max=str(hi),
                        integer_limit=limit,
                        exceeds_declared=bool(finite and maxabs >= 10 ** (dp - ds)),
                        fraction_of_limit=float(maxabs / limit) if finite else None,
                        stored_review="no_values"
                        if not nn
                        else "review"
                        if invalid or not finite or maxabs >= limit * 9 // 10
                        else "within_range",
                        original_review="requires_same_version_source"
                        if entry["type_status"] == "smaller_scale"
                        else "capacity_only",
                    )
                )
        save(
            out,
            {
                "at": now(),
                "completed": len(reports),
                "expected": sum(map(len, groups.values())),
                "profiles": reports,
            },
        )
    return reports
