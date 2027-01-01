"""One evidence-backed intake registry for v1.5. No database or scheduler writes.

An obligation is an ordered delivery or validation phase, not a product count.
Keep old entry points and the new owner side by side until handover.
"""

from __future__ import annotations

import ast
from collections import Counter, defaultdict
import csv
from pathlib import Path

from .local import fingerprint, save
from .planning import configuration
from .dependencies import DependencyGraph
from .responsibility import ETF_BRIDGE, assignments, additions
from ..common.tinysoft_schedule import uses_tinysoft

RF_TASK = "kenfrench_us_bill_monthly_return"
OBS_KEYS = ("CLOSE_MARKETS", "FINANCIAL", "SETTLE", "PIT", "PG", "VIEWS")
EXTRA = {
    "macro": "Governance-macro",
    "early": "Governance-early",
    "repair": "Governance-repair",
    "fund": "Fund-Pools-Daily",
    "weekend": "Fund-Pools-Daily",
    "margin": "Tushare-Margin-Funds-Daily",
    "options": "Tushare-Option-Concepts-Daily",
    "scope": "TinySoft-Quality-Daily",
    "us": "KenFrench-P0-Monthly",
    "overseas": "Overseas-Laptop",
}
NON_INTAKE = {
    "Governance-Admission",
    "Governance-heartbeat",
    "Governance-Review",
    "Governance-Window",
    "Governance-report",
    "Governance-settle",
    "NAS-Mirror",
}
DOMAINS = {
    "jst": "macro_history",
    "french": "portfolio",
    "fred": "macro_vintage",
    "q5": "factor",
    "macro": "macro",
    "capital": "capital_cost",
    "members": "holdings",
    "library": "portfolio",
    "teaching": "sample",
    "jkp": "factor",
}
SOURCES = {
    "jst": "JST Macrohistory",
    "french": "Kenneth French",
    "fred": "FRED-MD/QD",
    "q5": "Global Q",
    "jkp": "JKP",
    "library": "Tidy Finance",
    "members": "Index Constituents",
    "capital": "Damodaran",
    "teaching": "fixed sample",
}
MACRO_SOURCE = {
    "liquidity": "Pastor-Stambaugh",
    "sentiment": "Baker-Wurgler",
    "epu_news": "Economic Policy Uncertainty",
    "epu_composite": "Economic Policy Uncertainty",
    "uncertainty": "Ludvigson",
    "mispricing": "Stambaugh-Yuan",
    "signals": "Open Source Asset Pricing",
    "long_short": "Open Source Asset Pricing",
    **{"predictors_" + f: "Goyal-Welch" for f in ("monthly", "quarterly", "annual")},
}


def _rows(path):
    with Path(path).open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def observed_groups(path):
    """Parse only literals from the frozen controller, never import or execute it."""
    groups = {}
    for node in ast.parse(Path(path).read_text(encoding="utf-8-sig")).body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        key = getattr(node.targets[0], "id", None)
        if key not in OBS_KEYS:
            continue
        names = ast.literal_eval(node.value)
        if (
            key in groups
            or not isinstance(names, list)
            or not names
            or not all(isinstance(n, str) and n for n in names)
            or len(set(names)) != len(names)
        ):
            raise ValueError("invalid observed scope: " + key)
        groups[key] = names
    if groups.keys() != set(OBS_KEYS):
        raise ValueError("incomplete observation evidence")
    return groups


def branches(nodes, observed, cadence):
    def tasks(key):
        return nodes[key]["tasks"]

    for name in ("FINANCIAL", "PIT", "PG", "VIEWS"):
        node = dict(
            FINANCIAL="financial",
            PIT="finance_pit",
            PG="weekly",
            VIEWS="financial_views",
        )[name]
        if set(observed[name]) != set(tasks(node)):
            raise ValueError("dependency drift: " + node)
    markets, settle = observed["CLOSE_MARKETS"], observed["SETTLE"]
    if (
        (set(markets) | set(settle)) - set(tasks("options")) != set(tasks("close"))
        or set(markets) & set(tasks("options"))
        or set(settle) & set(tasks("options"))
        != {"tushare_option_factor", "tushare_option_oi_org", "tushare_option_rank_org"}
    ):
        raise ValueError("market scope drift")
    rules = [
        ("close", "session", "fetch", markets),
        ("financial", "daily_revisions", "fetch", tasks("financial")),
        ("settle", "prior_session_only", "recheck", settle),
        ("settle", "prior_session_only", "reconcile", ["tinysoft_scope"]),
        ("macro", "prior_calendar_day", "fetch", tasks("macro")),
        ("early", "session_backfill", "backfill", tasks("fund_early")),
        ("repair", "session_recheck", "recheck", tasks("fund_early")),
        ("early", "missing_quotes", "evidence", ["halt_check"]),
        ("repair", "missing_quotes", "evidence", ["halt_check"]),
        ("fund", "daily", "refresh", tasks("fund_early") + tasks("fund_pool")),
        ("weekend", "weekend_only", "refresh", tasks("fund_weekend")),
        ("margin", "specialist_calendar", "fetch", tasks("margin")),
        ("options", "specialist_calendar", "fetch", tasks("options")),
        ("scope", "on_gap", "backfill", ["tinysoft_scope"]),
        ("us", "daily_probe_wed_full", "atomic_release", [RF_TASK]),
        # The controller lists scope. Only the dependency-checked plan defines order.
        ("pit", "after_financial", "compute", tasks("finance_pit")),
        ("views", "after_pit_changed_or_weekend", "compute", tasks("financial_views")),
        ("weekly", "friday_cutoff", "compute", tasks("weekly")),
    ]
    for group, days in sorted(cadence.items()):
        rules.append(
            ("overseas", f"every_{days}_days", "edition", ["edition." + group])
        )
    return rules


def catalog(evidence, observation):
    """Reconcile real scheduler evidence against a specific code and catalog snapshot."""
    from alphahome.overseas.registry import CADENCE, GROUPS
    from alphahome.fetchers.sources.kenfrench import ALL
    from scripts.validation.operating_inventory import JOBS

    folder = Path(evidence) / "inventory"
    cfg, reg = configuration()
    responsibility = assignments(cfg, reg)
    obs = observed_groups(observation)
    jobs = _rows(folder / "schedule.csv")
    actual = {row["task"]: row for row in jobs}
    if len(actual) != len(jobs):
        raise ValueError("duplicate schedule")
    active = {k for k, row in actual.items() if row["state"] != "Disabled"}
    pair = [k for k in actual if k.startswith("ResearchHub-AlphaDB-Observation-")]
    if len(pair) != 1:
        raise ValueError("one observation baseline required")
    known = {"AlphaHome-" + x for x in set(EXTRA.values()) | NON_INTAKE} | set(pair)
    # Laptop-only subset of the existing yahoo_global_etf_returns obligation.
    # The desktop must take over the whole series list, without a second writer.
    known.add(ETF_BRIDGE)
    known.add("ResearchHub-AlphaDB-ReplicaCheck")
    gaps = ["unclassified:" + k for k in sorted(active - known)]
    if pair[0] not in active:
        gaps.append("inactive:" + pair[0])
    for key in sorted(active):
        typ = "ResearchHub-AlphaDB-Observation-*" if key in pair else key
        if typ not in JOBS or actual[key]["action"] != JOBS[typ][0]:
            gaps.append("action:" + key)
    for name in set(EXTRA.values()):
        if "AlphaHome-" + name not in active:
            gaps.append("inactive:" + name)
    task_data = _rows(folder / "tasks.csv")
    found = {row["name"]: row for row in task_data}
    if len(found) != len(task_data) or set(found) != set(reg):
        raise ValueError("registered task drift")
    datasets = []
    for name, info in sorted(reg.items()):
        row = found[name]
        if row["target"] != info["target"] or row["kind"] != info["kind"]:
            raise ValueError("target drift: " + name)
        if info["kind"] != "fetch":
            continue
        parts = row["source_module"].split(".")
        datasets.append(
            dict(
                id=name,
                domain=parts[3] if len(parts) > 3 else "review",
                provider=info["target"].split(".")[0],
                adapter=row["source_module"],
                target=info["target"],
                keys=info["keys"],
                clock=info["date"],
                cadence=info["cadence"],
                policy="existing_scope",
                management=responsibility[name],
                review=row["review"],
            )
        )
    sections = defaultdict(list)
    for row in _rows(folder / "extensions.csv"):
        sections[row["group"], row["product"]].append(row)
    counts = Counter(k[0] for k in sections)
    if set(counts) != set(GROUPS) or set(CADENCE) != set(GROUPS) - {"teaching"}:
        raise ValueError("edition group drift")
    for k, n in GROUPS.items():
        if counts[k] < n or (counts[k] > n and k not in ("jkp", "fred")):
            raise ValueError("product coverage: " + k)
    for (group, product), rows in sorted(sections.items()):
        if not product or len({r["section"] for r in rows}) != len(rows):
            raise ValueError("duplicate section")
        datasets.append(
            dict(
                id=f"edition.{group}.{product}",
                domain=DOMAINS[group],
                provider=MACRO_SOURCE[product] if group == "macro" else SOURCES[group],
                adapter="native"
                if group in ("fred", "french", "jst")
                else "fixed"
                if group == "teaching"
                else "tidyfinance",
                target=("jkp_personal" if group == "jkp" else "overseas_local")
                + ".edition",
                keys=["family", "product", "edition_id"],
                clock="accepted_at",
                product=product,
                group=group,
                cadence_days=CADENCE.get(group),
                measures=sorted({r["measure"] for r in rows}),
                sections=len(rows),
                policy="personal_noncommercial"
                if group in ("jkp", "jst")
                else "fixed_sample"
                if group == "teaching"
                else "existing_scope",
            )
        )
    special = {
        "tinysoft_scope": "features.tinysoft_daily_scope_input",
        "halt_check": "evidence.halts",
    }
    obligations, seen, owners = [], set(), {}
    for phase, trigger, role, names in branches(cfg["nodes"], obs, CADENCE):
        previous = set()
        for name in names:
            old = "AlphaHome-" + EXTRA[phase] if phase in EXTRA else pair[0]
            if name in reg:
                target = reg[name]["target"]
            elif name in special:
                target = special[name]
            else:
                group = name.removeprefix("edition.")
                if group not in CADENCE:
                    raise ValueError("unknown scope: " + name)
                target = (
                    ("jkp_personal" if group == "jkp" else "overseas_local")
                    + ".edition#"
                    + group
                )
            oid = phase + "/" + name
            if oid in seen or (phase, target) in owners:
                raise ValueError("overlapping producer: " + oid)
            seen.add(oid)
            owners[phase, target] = oid
            dependencies = reg.get(name, {}).get("requires", [])
            if (set(dependencies) & set(names)) - previous:
                raise ValueError("out of order: " + oid)
            previous.add(name)
            if phase == "views" and name == "holdertrade_weekly":
                duty = "after_pit"
            elif phase == "financial" and uses_tinysoft(name):
                duty = "next_morning_previous_close"
            else:
                duty = trigger
            obligations.append(
                dict(
                    id=oid,
                    task=name,
                    phase=phase,
                    trigger=duty,
                    **(
                        {"source_window": "shanghai_morning"}
                        if uses_tinysoft(name)
                        else {}
                    ),
                    role=role,
                    target=target,
                    origin=old,
                    source_enabled=old in active,
                    lock_scope=target.split("#")[0],
                    requires=dependencies,
                    upstream_phases={
                        "pit": ["financial"],
                        "views": ["pit"],
                        "weekly": ["pit"],
                        "settle": ["close"],
                        "scope": ["close"],
                    }.get(phase, []),
                )
            )
    managed = {r["task"] for r in obligations if r["role"] != "compute"}
    proposed = list(additions(responsibility, reg, active=active))
    obligations.extend(proposed)
    graph = DependencyGraph((cfg, reg))
    owners = {
        row["task"]: row["id"]
        for row in obligations
        if row["phase"] in {"financial", "pit", "views", "weekly"}
    }
    for row in obligations:
        if row["role"] == "compute":
            ids = [owners[parent] for parent in graph.close_inputs(row["task"])]
            row["upstream_obligations"] = ids
            # upstream_phases retains the approved schedule order. Only the
            # individual obligations above are required to have succeeded.
    owners_by_target = defaultdict(set)
    for item in obligations:
        owners_by_target[item["target"]].add(item["task"])
    if any(len(names) != 1 for names in owners_by_target.values()):
        raise ValueError("conflicting target writers")
    if len({d["id"] for d in datasets}) != len(datasets):
        raise ValueError("duplicate dataset")
    for entry in datasets:
        key = "edition." + entry["group"] if "group" in entry else entry["id"]
        entry["obligations"] = [o["id"] for o in obligations if o["task"] == key]
    payload = dict(
        version=3,
        ownership_hash=fingerprint(responsibility),
        dependency_hash=graph.digest,
        config_hash=fingerprint([cfg, reg]),
        obligations=obligations,
        jobs=[
            {k: r[k] for k in ("task", "action", "trigger", "mode")}
            | {"enabled": r["task"] in active}
            for r in sorted(jobs, key=lambda t: t["task"])
        ],
        datasets=datasets,
        us_bundle=list(ALL),
        gaps=sorted(gaps),
    )
    return dict(
        **payload,
        baseline=fingerprint(payload),
        summary=dict(
            registered=len(reg),
            factory_fetch=sum(i["kind"] == "fetch" for i in reg.values()),
            managed_factory=len(managed & set(reg)),
            classified=len(responsibility),
            ownership=dict(Counter(row["kind"] for row in responsibility.values())),
            proposed_factory=len(proposed),
            planned_factory=len(managed & set(reg)) + len(proposed),
            scheduled=len(active),
            groups=dict(counts),
            sections=sum(map(len, sections.values())),
            products=len(sections),
            intake=sum(o["role"] != "compute" for o in obligations),
            downstream=sum(o["role"] == "compute" for o in obligations),
            gaps=sorted(gaps),
        ),
    )


def freeze(evidence, observation, out):
    if Path(out).exists():
        raise FileExistsError(out)
    data = catalog(evidence, observation)
    save(out, data)
    return {"baseline": data["baseline"], **data["summary"]}
