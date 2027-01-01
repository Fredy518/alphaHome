"""Explicit collection owners, separate from Windows bindings and write authority."""

from collections import defaultdict
from datetime import time
from pathlib import Path

from ..common.tinysoft_schedule import uses_tinysoft
from .local import fingerprint, read
from .planning import configuration, validate

FILE = Path(__file__).with_name("ownership.json")
SERIES = FILE.with_name("world_series.json")
ETF_BRIDGE = "AlphaHome-ETF-Close-Laptop"
KINDS = {
    "auto",
    "periodic",
    "manual_only",
    "on_demand",
    "conditional",
    "batch",
    "historical",
    "quarantine",
}
CLOCKS = {
    "xnys",
    "ny_midnight",
    "utc_day",
    "previous_day",
    "previous_month",
    "snapshot",
}


def assignments(cfg, reg, groups=None):
    """Reject an omitted, added or double-owned adapter even when the totals agree."""
    groups = groups if groups is not None else read(FILE)
    fetched = {k for k, v in reg.items() if v["kind"] == "fetch"}
    assigned = validate(cfg, reg)
    rows = {
        name: {
            "owner": assigned[name],
            "kind": "existing",
            "reason": "保留原计划与专项验收",
        }
        for name in fetched.intersection(assigned)
    }
    for owner, rule in groups.items():
        kind = rule["kind"]
        if (
            kind not in KINDS
            or not rule["reason"]
            or not rule["tasks"]
            or owner in cfg["nodes"]
        ):
            raise ValueError("invalid_owner:" + owner)
        if kind == "auto" and (
            not owner.startswith("world_")
            or rule["clock"] not in CLOCKS
            or rule["days"] not in (1, 7, 30)
            or not 0 <= rule["lag"] <= 500
            or time.fromisoformat(rule["start"]).strftime("%H:%M") != rule["start"]
        ):
            raise ValueError("invalid_schedule:" + owner)
        for name in rule["tasks"]:
            if name not in fetched or name in rows:
                raise ValueError("duplicate_or_unknown_owner:" + name)
            cadence = reg[name]["cadence"]
            if (
                (cadence == "manual_only") != (kind == "manual_only")
                or (name.startswith(("wind_", "excel_")) != (kind == "on_demand"))
                or (kind == "auto" and (uses_tinysoft(name) or cadence != "daily"))
            ):
                raise ValueError("scope_expansion:" + name)
            rows[name] = dict(
                owner=owner, **{k: v for k, v in rule.items() if k != "tasks"}
            )
    if fetched != rows.keys():
        raise ValueError("missing_owner:" + ",".join(sorted(fetched - rows.keys())))
    targets = defaultdict(set)
    for name, rule in rows.items():
        targets[reg[name]["target"]].add(name)
        if uses_tinysoft(name):
            rule["source_window"] = "shanghai_morning"
    for target, names in targets.items():
        if len(names) > 1:
            if target != "tushare.others_calendar" or names != {
                "tushare_others_tradecal",
                "tushare_others_hktradecal",
            }:
                raise ValueError("unpartitioned_writers:" + target)
            for name in names:
                rows[name]["partition"] = (
                    "HKEX"
                    if name.endswith("hktradecal")
                    else "SSE,SZSE,CFFEX,SHFE,CZCE,DCE,INE"
                )
    return dict(sorted(rows.items()))


def additions(owners, reg, *, active=()):
    series = read(SERIES)
    if set(series) != {
        reg[name]["target"]
        for name, rule in owners.items()
        if rule["kind"] == "auto" and "series_id" in reg[name]["keys"]
    }:
        raise ValueError("missing_series_contract")
    if any(not codes or len(codes) != len(set(codes)) for codes in series.values()):
        raise ValueError("invalid_series_contract")
    for name, rule in owners.items():
        if rule["kind"] != "auto":
            continue
        target = reg[name]["target"]
        bridge = name == "yahoo_global_etf_returns" and ETF_BRIDGE in active
        prior = {}
        if bridge:
            from ..fetchers.sources.yahoo.etf_quality import FIRST_TRADE

            if not set(FIRST_TRADE).issubset(series[target]):
                raise ValueError("missing_active_etfs")
            prior = {"origin_series": sorted(FIRST_TRADE)}
        yield {
            "id": rule["owner"] + "/" + name,
            "task": name,
            "phase": rule["owner"],
            "trigger": f"every_{rule['days']}_days",
            "role": "fetch",
            "target": target,
            "origin": ETF_BRIDGE if bridge else "candidate",
            "source_enabled": bridge,
            **prior,
            "lock_scope": target,
            "requires": reg[name]["requires"],
            "upstream_phases": [],
            "schedule": rule,
            "date_column": reg[name]["date"],
            "series": series.get(target, []),
        }


def check_owners(data):
    cfg, reg = configuration()
    owners = assignments(cfg, reg)
    if data.get("ownership_hash") != fingerprint(owners):
        raise ValueError("ownership_drift")
    active = {j["task"] for j in data["jobs"] if j["enabled"]}
    expected = list(additions(owners, reg, active=active))
    if [
        job for job in data["obligations"] if job["phase"].startswith("world_")
    ] != expected:
        raise ValueError("world_schedule_drift")
    links = defaultdict(list)
    for job in data["obligations"]:
        if job["task"] in owners:
            links[job["task"]].append(job["id"])
    seen = set()
    for dataset in data["datasets"]:
        if "group" in dataset:
            continue
        name = dataset["id"]
        if (
            name not in owners
            or name in seen
            or dataset["management"] != owners[name]
            or dataset["obligations"] != links[name]
            or dataset["target"] != reg[name]["target"]
            or bool(links[name]) != (owners[name]["kind"] in {"existing", "auto"})
        ):
            raise ValueError("owner_binding_drift:" + name)
        seen.add(name)
    if seen != owners.keys():
        raise ValueError("incomplete_ownership")
