"""Monthly coverage inventory and conservative field-level research selection.

Inventory is not a certification. This module has no database write path.
A decision applies to one object, one business key, one field and one source
value. A subsequent change needs new evidence.
"""

from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from time import monotonic

from psycopg2 import Error, sql

from .local import fingerprint, save


def coverage(assets, registry):
    producers = defaultdict(list)
    for name, task in registry.items():
        producers[task["target"]].append(name)
    objects = []
    for target, asset in sorted(assets.items()):
        tasks = sorted(producers[target])
        category = asset["classification"]
        issues = []
        columns = {c["name"] for c in asset["columns"]}
        unique = [
            set(i["columns"])
            for i in asset["indexes"]
            if i["valid"] and i["unique"] and not i["partial_or_expression"]
        ]
        for name in tasks:
            spec = registry[name]
            keys = set(spec.get("keys") or ())
            clock = spec.get("date")
            if clock and clock not in columns:
                issues.append([name, "missing_clock"])
            if keys - columns:
                issues.append([name, "missing_key_column"])
            elif asset["kind"] in ("r", "p") and keys and keys not in unique:
                issues.append([name, "check_unique_key"])
        if category == "unregistered_review":
            issues.append([target, "review_responsibility"])
        if category == "excluded_infrastructure" or asset["kind"] == "S":
            action = "metadata_only"
        elif issues:
            action = "review"
        elif tasks:
            action = "check_producer_receipts"
        else:
            action = "domain_review"
        objects.append(
            dict(
                target=target,
                category=category,
                signature=asset["signature"],
                action=action,
                tasks=tasks,
                issues=issues,
            )
        )
    return dict(
        objects=objects,
        total=len(objects),
        actions=dict(Counter(o["action"] for o in objects)),
        absent_targets=sorted(producers.keys() - assets.keys()),
        scope="catalog_and_constraints_only",
        production_writes=False,
    )


def export_coverage(root, assets, registry):
    result = coverage(assets, registry)
    save(root / "quality-coverage.json", result)
    return {k: v for k, v in result.items() if k != "objects"}


def _numeric(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        d = Decimal(str(value))
    except (ValueError, InvalidOperation):
        return None
    return d if d.is_finite() else None


def field_decision(target, key, field, raw_value, *, provider, receipts, references):
    """Verify a disputed numeric field for one exact key.

    References must be converted into the source field's units by the caller.
    Repeated reads from a single supplier do not prove external agreement.
    """
    if (
        not target
        or not key
        or any(not k or v is None or not str(v).strip() for k, v in key.items())
        or not field
        or not provider
        or not provider.strip()
    ):
        raise ValueError("missing_field_identity")
    identity = dict(target=target, key=key, field=field)
    raw = _numeric(raw_value)
    reads, sources = set(), set()
    issues = set()
    if raw is None:
        issues.add("invalid_value")
    for row in receipts:
        if not str(row.get("receipt") or "").strip() or row.get("provider") != provider:
            issues.add("unknown_receipt")
        elif any(row.get(k) != v for k, v in identity.items()):
            issues.add("receipt_identity_mismatch")
        elif _numeric(row.get("value")) != raw:
            issues.add("supplier_disagreement")
        else:
            reads.add(str(row["receipt"]).strip())
    if len(reads) < 2:
        issues.add("repeat_required")
    for row in references:
        source = row.get("provider")
        if (
            not source
            or not source.strip()
            or source.strip().casefold() == provider.strip().casefold()
            or not (row.get("evidence") or "").strip()
        ):
            issues.add("reference_not_independent")
        elif any(row.get(k) != v for k, v in identity.items()):
            issues.add("reference_identity_mismatch")
        elif row.get("comparable") is not True or not (row.get("basis") or "").strip():
            issues.add("basis_unresolved")
        elif _numeric(row.get("value")) != raw:
            issues.add("value_conflict")
        else:
            sources.add(source)
    if not sources:
        issues.add("no_matching_reference")
    return dict(
        **identity,
        value_hash=fingerprint([identity, str(raw)]),
        providers=sorted(sources),
        receipts=sorted(reads),
        issues=sorted(issues),
        verified=not issues,
        research_value=str(raw) if not issues else None,
    )


def _sample_one(q, target, asset, fields, seed):
    """Sample physical pages with a monthly seed. Empty sample is inconclusive."""
    pct = min(100, 100 * 1024 / max(asset["estimated_rows"], 1))
    counts = sql.SQL(",").join(
        sql.SQL(
            "count(*) filter (where {}::text in ('NaN','Infinity','-Infinity'))"
        ).format(sql.Identifier(c))
        for c in fields
    )
    q.execute(
        sql.SQL(
            "select count(*),{} from (select {} from {} "
            "tablesample system (%s) repeatable (%s) limit 256) as sampled"
        ).format(
            counts,
            sql.SQL(",").join(map(sql.Identifier, fields)),
            sql.Identifier(*target.split(".", 1)),
        ),
        (pct, seed),
    )
    n, *values = q.fetchone()
    bad = {k: v for k, v in zip(fields, values, strict=True) if v}
    return dict(
        rows=n,
        nonfinite=bad,
        state="review" if bad else "sampled" if n else "empty_sample",
    )


def sample_numeric(q, folder, assets, seed, *, budget_seconds=60):
    """Use the monthly review's read-only session. Emit counts only, no row data."""
    q.execute("show transaction_read_only")
    if q.fetchone() != ("on",):
        raise RuntimeError("readonly_required")
    deadline = monotonic() + budget_seconds
    rows = []
    # Rotate across months so a time budget cannot permanently starve the tail.
    for name in sorted(assets, key=lambda k: fingerprint([seed, k])):
        a = assets[name]
        if (
            a["kind"] not in ("r", "m")
            or a["classification"] == "excluded_infrastructure"
        ):
            continue
        fields = [
            c["name"]
            for c in a["columns"]
            if c["type"].split("(")[0] in {"numeric", "real", "double precision"}
        ]
        if not fields:
            continue
        if monotonic() >= deadline:
            result = dict(state="deferred")
        else:
            q.execute("savepoint quality_probe")
            try:
                result = _sample_one(q, name, a, fields, seed)
            except Error as exc:
                q.execute("rollback to savepoint quality_probe")
                result = dict(state="failed", sqlstate=exc.pgcode)
            finally:
                q.execute("release savepoint quality_probe")
        rows.append(
            dict(
                target=name, fields_checked=fields if "rows" in result else [], **result
            )
        )
    summary = dict(
        scope="sample_only_nonfinite",
        seed=seed,
        limit_per_object=256,
        eligible=len(rows),
        rows=sum(r.get("rows", 0) for r in rows),
        states=dict(Counter(r["state"] for r in rows)),
    )
    save(folder / "quality-sample.json", dict(**summary, objects=rows))
    return summary
