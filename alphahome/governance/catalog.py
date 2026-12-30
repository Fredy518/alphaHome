"""Deterministic dictionary and operations crosswalk built from local evidence."""

from collections import Counter
from pathlib import Path
from .planning import configuration, validate, identifiers, selection
from .local import read, records, save, fingerprint, canonical


def verify_registry(items, registry):
    present = {r["name"]: r for r in items}
    if len(present) != len(items) or set(present) != set(registry):
        raise ValueError("registered_scope_changed")
    for name, t in present.items():
        rule = registry[name]
        if (
            rule["kind"],
            rule["target"],
            rule["date"],
            rule["cadence"],
            "|".join(rule["keys"]),
        ) != (t["kind"], t["target"], t["date_column"], t["gui"], t["declared_key"]):
            raise ValueError("registry_drift:" + name)


def checked_product(d, reg, assets, semantics):
    name = d["table"]
    obj = assets[name]
    physical = {x["name"] for x in obj["columns"]}
    keys = next(
        t["keys"]
        for t in reg.values()
        if t["target"] == name and set(t["keys"]) <= set(d["fields"])
    )
    if not any(
        i["valid"]
        and i["unique"]
        and not i["partial_or_expression"]
        and set(i["columns"]) == set(keys)
        for i in obj["indexes"]
    ):
        raise ValueError("identity_not_unique:" + name)
    if set(d["fields"]) - physical or len(set(d["fields"])) != len(d["fields"]):
        raise ValueError("field_drift:" + name)
    for c in d["fields"]:
        r = semantics.get((name, c)) or {}
        if any(
            str(r.get(k, "")).strip() in ("", "待核")
            for k in ("meaning", "unit", "boundary")
        ):
            raise ValueError(f"semantics_missing:{name}.{c}")
    fields = ", ".join(f'"{identifiers(c)}"' for c in d["fields"])
    clock, predicate = selection(d)
    return keys, f"SELECT {fields} FROM {name} WHERE {clock} = %s{predicate}"


def build(evidence, out):
    from scripts.validation.operating_inventory import write

    cfg, reg = configuration()
    assigned = validate(cfg, reg)
    root = Path(__file__).resolve().parents[2]
    path = Path(evidence)
    inv = path / "inventory"
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    items = records(inv / "tasks.csv")
    verify_registry(items, reg)
    schema = read(path / "assets.json")
    semantics = records(root / "docs/architecture/field-semantics.csv")
    sem = {(x["target"], x["column"]): x for x in semantics}
    if len(sem) != len(semantics):
        raise ValueError("duplicate_semantics")
    evidence_by_name = {x["name"]: x for x in read(path / "fetch_evidence.json")}
    activity = read(path / "activity.json")
    for row in items:
        name = row["name"]
        rule = reg[name]
        ev = evidence_by_name.get(name, {})
        if ev.get("writers"):
            row["registered_windows_writers"] = " | ".join(ev["writers"])
        scope = assigned.get(name)
        policy = cfg["nodes"][scope]["mode"] if scope else "review"
        if not scope and (
            row["gui"] == "manual_only" or name.startswith(("excel_", "wind_"))
        ):
            policy = "on_demand"
        if not scope and row["gui"] == "non_workday":
            policy = "periodic_review"
        if row["gui"] == "manual_only":
            policy = "manual_only"
        row.update(
            plan=scope or "待确认",
            policy=policy,
            proof=ev.get("evidence", "领域回执单列"),
            sources=" | ".join(rule["inputs"]),
            observed=str(ev.get("timestamp") or ""),
            recent=canonical(ev.get("date_ranges") or {}),
            prior=canonical(activity["previous"].get(name, [])),
        )
    objects = []
    declared = {(r["target"], r["column"]): r for r in records(inv / "fields.csv")}
    fields = []
    for name, info in sorted(schema.items()):
        objs = dict(
            target=name,
            role=info["classification"],
            kind=info["kind"],
            owner=" | ".join(info["responsibility"]) or "待核",
            parents=" | ".join(info["parents"]),
            signature=info["signature"],
            columns=str(len(info["columns"])),
            bytes=str(info["bytes"]),
        )
        objects.append(objs)
        keys = set(k for ix in info["indexes"] if ix["primary"] for k in ix["columns"])
        for c in info["columns"]:
            col = c["name"]
            key = (name, col)
            row = dict(
                target=name,
                column=col,
                producers=objs["owner"],
                meaning="",
                unit="",
                boundary="",
                type_status="catalog_only",
                declared_type="",
                actual_type=c["type"],
                in_declared_key=str(col in keys),
                is_time_key="",
                db_comment=c["note"],
                declared_comment="",
                declared="False",
                installed="True",
                db_not_null=str(c["required"]),
            )
            row.update(declared.get(key, {}))
            row.update(sem.get(key, {}))
            fields.append(row)
    products = []
    for key, d in cfg["products"].items():
        keys, query = checked_product(d, reg, schema, sem)
        producers = [k for k, v in reg.items() if v["target"] == d["table"]]
        products.append(
            dict(
                product=key,
                label=d["label"],
                target=d["table"],
                calendar=d["calendar"],
                keys=" | ".join(keys),
                fields=", ".join(d["fields"]),
                producers=" | ".join(producers),
                query=query,
                mode="核对用 SQL，实际发布状态见当日回执",
            )
        )
    summary = read(inv / "summary.json")
    summary.update(
        objects=len(objects),
        fields=len(fields),
        curated_fields=len(sem),
        plans=len(cfg["profiles"]),
        semantic_unmatched=sorted(
            set(sem) - {(r["target"], r["column"]) for r in fields}
        ),
        policies=Counter(r["policy"] for r in items),
    )
    payload = dict(
        summary=summary, tasks=items, objects=objects, fields=fields, products=products
    )
    payload.update(
        {
            k: records(inv / (k + ".csv"))
            for k in ["schedule", "extensions", "rawdata", "reviews"]
        }
    )
    for k, v in payload.items():
        if k != "summary":
            write(out / (k + ".csv"), v)
    save(out / "catalog.json", payload)
    template = (root / "scripts/validation/operating_inventory.html").read_text("utf8")
    data = canonical(payload).replace("<", r"\u003c")
    (out / "index.html").write_text(
        template.replace("/*INVENTORY*/", data), encoding="utf8"
    )
    return dict(
        tasks=len(items),
        objects=len(objects),
        fields=len(fields),
        products=len(products),
        semantic_fields=len(sem),
        known_profiles=len(cfg["profiles"]),
        hash=fingerprint(payload),
    )
