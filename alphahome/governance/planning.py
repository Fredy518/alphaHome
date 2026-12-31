"""One offline resolver, shared by the GUI, CLI and Windows runner.

Scope lists are admission controls, not a license to write. Domain controllers
keep their own transaction, validation and snapshot contracts.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
import re
from .local import fingerprint, read
from ..common.tinysoft_schedule import uses_tinysoft

BASE = Path(__file__).parent
HANDLERS = {
    "fetch",
    "pit",
    "factor",
    "feature",
    "curation",
    "audit",
    "overseas",
    "kenfrench",
}


def configuration():
    return read(BASE / "plans.json"), read(BASE / "registry.json")


def identifiers(identifier):
    if not isinstance(identifier, str) or not re.fullmatch(
        "[a-zA-Z_][a-zA-Z0-9_]*", identifier
    ):
        raise ValueError("unsafe_identifier")
    return identifier


def selection(product):
    """Use one business clock and series filter in examples, scans and cutoffs."""
    column = '"' + identifiers(product["date"]) + '"'
    table = product["table"]
    if table in (
        "tushare.fina_income",
        "tushare.fina_balancesheet",
        "tushare.fina_cashflow",
    ):
        return 'greatest("ann_date","f_ann_date")', ' AND "report_type" = 1'
    if table == "tushare.others_calendar":
        return column, " AND exchange = 'SSE'"
    if table == "kenfrench.us_bill_monthly_return":
        return column, " AND series_id = 'RF_1M'"
    return column, ""


def order(names, children):
    visiting = set()
    result = []

    def walk(k):
        if k in visiting:
            raise ValueError(f"dependency_cycle:{k}")
        if k in result:
            return
        visiting.add(k)
        for child in children(k):
            walk(child)
        visiting.remove(k)
        result.append(k)

    for name in names:
        walk(name)
    return result


def validate(config, registry):
    if config.get("version") != 1 or not registry:
        raise ValueError("definition_version")
    nodes = config["nodes"]
    occupied = {}
    assigned = {}
    for name, node in nodes.items():
        identifiers(name)
        if node["handler"] not in HANDLERS or node["mode"] not in (
            "candidate",
            "read_only",
            "specialist",
        ):
            raise ValueError("unsupported_handler")
        if node["fee"] != "no_new_cost" or node["policy"] != "explicit_only":
            raise ValueError("fee_or_scope")
        if not 0 < node["timeout_seconds"] <= 14400 or not 0 <= node["retries"] <= 3:
            raise ValueError("unbounded_plan")
        if set(node["requires"]) - nodes.keys():
            raise ValueError("unresolved_node")
        if not node["tasks"] and node["handler"] in (
            "fetch",
            "pit",
            "feature",
            "factor",
            "kenfrench",
        ):
            raise ValueError("empty_scope")
        for task in node["tasks"]:
            spec = registry.get(task)
            if not spec or spec.get("cadence") not in ("daily", "non_workday"):
                raise ValueError(f"not_eligible:{task}")
            kind = "fetch" if node["handler"] == "kenfrench" else node["handler"]
            if spec["kind"] != kind:
                raise ValueError(f"wrong_handler:{task}")
            if task in assigned or spec["target"] in occupied:
                raise ValueError(f"overlapping_scope:{task}")
            assigned[task] = name
            occupied[spec["target"]] = task
    order(nodes, lambda k: nodes[k]["requires"])
    for profile, roots in config["profiles"].items():
        identifiers(profile)
        if not roots or set(roots) - nodes.keys() or len(roots) != len(set(roots)):
            raise ValueError("invalid_profile")
        seen = set()
        for n in order(roots, lambda k: nodes[k]["requires"]):
            for t in nodes[n]["tasks"]:
                if set(registry[t]["requires"]) - seen:
                    raise ValueError(f"missing_or_unordered_dependency:{t}")
                seen.add(t)
    for key, prod in config["products"].items():
        identifiers(key)
        if (
            prod["table"].count(".") != 1
            or not prod["fields"]
            or prod["date"] not in prod["fields"]
            or len(prod["fields"]) != len(set(prod["fields"]))
        ):
            raise ValueError("invalid_product")
        for token in [*prod["table"].split("."), *prod["fields"]]:
            identifiers(token)
        matches = [r for r in registry.values() if r["target"] == prod["table"]]
        if not matches or not any(
            x["keys"] and set(x["keys"]) <= set(prod["fields"]) for x in matches
        ):
            raise ValueError(f"incomplete_identity:{key}")
    return assigned


def resolve(profile: str, cutoff: date, *, origin="cli", settings=None):
    if origin not in {"cli", "gui", "windows"} or type(cutoff) is not date:
        raise ValueError("invalid_request")
    cfg, registry = settings or configuration()
    validate(cfg, registry)
    from .dependencies import DependencyGraph

    graph = DependencyGraph((cfg, registry))
    if profile not in cfg["profiles"]:
        raise ValueError("unknown_or_empty_profile")
    nodes = cfg["nodes"]
    units = []
    for name in order(cfg["profiles"][profile], lambda k: nodes[k]["requires"]):
        spec = nodes[name]
        if name == "financial" and profile in ("evening", "financial"):
            later = [t for t in spec["tasks"] if uses_tinysoft(t)]
            spec = {
                **spec,
                "tasks": [t for t in spec["tasks"] if t not in later],
                "deferred": [
                    dict(task=t, phase="financial_extension", run_date=str(cutoff + timedelta(days=1)),
                         smart_cutoff=str(cutoff)) for t in later
                ],
            }
        units.append(
            dict(
                name=name,
                **spec,
                targets=[registry[t]["target"] for t in spec["tasks"]],
                task_inputs={t: graph.direct[t] for t in spec["tasks"]},
            )
        )
    result = dict(
        version=cfg["version"],
        profile=profile,
        cutoff=cutoff.isoformat(),
        timezone="Asia/Shanghai",
        definition_hash=fingerprint([cfg, registry]),
        dependency_hash=graph.digest,
        units=units,
    )
    return dict(**result, plan_hash=fingerprint(result))


def verify_plan(plan, *, origin="windows"):
    current = resolve(
        plan["profile"], date.fromisoformat(plan["cutoff"]), origin=origin
    )
    if current != plan:
        raise ValueError("plan_drift")
    return current


def previous_session(q, day):
    q.execute(
        """select cal_date,is_open from rawdata.others_calendar
      where exchange='SSE' and cal_date between %s::date-31 and %s::date order by 1 desc""",
        (day, day),
    )
    cursor = day
    opened = None
    for key, flag in q:
        if key != cursor or flag not in (0, 1):
            raise ValueError("calendar_gap")
        if key == day:
            opened = bool(flag)
        elif flag:
            return key, opened
        cursor -= timedelta(days=1)
    raise ValueError("calendar_missing")
