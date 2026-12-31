"""Task-level admission for the registered close and daily update.

A phase is an ordering constraint. Only declared inputs, including physical
parents of rawdata views, propagate a known failed task. Never use this to
recover a missing/ambiguous terminal receipt or to certify publication.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime

from ..common.financial_quality import TASKS as COMPARISON_INPUTS
from .local import TZ, fingerprint
from .planning import configuration

# Direct parents checked against pg_rewrite/pg_depend. No wildcard renaming.
_ROUTES = {
    "rawdata." + k: ("tushare." + k,)
    for k in """fina_balancesheet fina_cashflow fina_express fina_forecast fina_income
    fina_indicator fund_basic fund_daily fund_etf_basic fund_etf_index fund_nav
    fund_portfolio fund_share index_cimember index_dailybasic index_factor_pro
    index_swdaily index_swmember index_weight macro_cn_m macro_sf_month others_calendar
    stock_ahcomparison stock_basic stock_code_mapping stock_daily stock_dailybasic
    stock_dcdaily stock_dcindex stock_dividend stock_holdernumber stock_kplconcept
    stock_namechange stock_report_rc stock_sharefloat stock_st stock_toplist""".split()
}
_ROUTES.update(
    {
        "rawdata.fund_overview_em": ("akshare.fund_overview_em",),
        "rawdata.fund_candidate_daily_quote": (
            "rawdata.fund_daily",
            "wind.fund_no_trade_daily",
        ),
        "rawdata.fina_pit_ext": ("tinysoft.fina_pit_ext",),
    }
)
PHASES = {"pit": "finance_pit", "views": "financial_views", "weekly": "weekly"}
KINDS = {
    "pit": "pit",
    "factors": "factor",
    "features": "feature",
    "fund_pool_facts": "feature",
}


def source_tables(table):
    if not table.startswith("rawdata."):
        return {table}
    if table not in _ROUTES:
        raise ValueError("unknown_rawdata_route:" + table)
    return {source for parent in _ROUTES[table] for source in source_tables(parent)}


class DependencyGraph:
    def __init__(self, settings=None):
        config, registry = settings or configuration()
        self.registry = registry
        self.financial = set(config["nodes"]["financial"]["tasks"])
        self.phases = {
            key: config["nodes"][node]["tasks"] for key, node in PHASES.items()
        }
        self.compute = set().union(*self.phases.values())
        producers = defaultdict(set)
        for name, spec in registry.items():
            producers[spec["target"]].add(name)
        self.direct = {}
        for name, spec in registry.items():
            parents = set(spec["requires"])
            for source in spec["inputs"]:
                for table in source_tables(source):
                    parents.update(producers[table])
            if parents - registry.keys():
                raise ValueError("unknown_requirement:" + name)
            self.direct[name] = sorted(parents)
        self.ancestors = {}

        def visit(name, stack):
            if name in stack:
                raise ValueError("dependency_cycle:" + name)
            if name not in self.ancestors:
                parents = set(self.direct[name])
                self.ancestors[name] = parents.union(
                    *(visit(p, stack | {name}) for p in parents)
                )
            return self.ancestors[name]

        for name in registry:
            visit(name, set())
        self.digest = fingerprint(
            [registry, _ROUTES, self.direct, sorted(COMPARISON_INPUTS)]
        )

    def verify_routes(self, assets):
        for alias, expected in _ROUTES.items():
            if sorted(assets.get(alias, {}).get("parents", [])) != sorted(expected):
                raise ValueError("route_drift:" + alias)
        for name, spec in self.registry.items():
            if spec["kind"] == "feature":
                parents = assets.get(spec["target"], {}).get("parents")
                if parents is None or set(parents) - set(spec["inputs"]):
                    raise ValueError("unregistered_feature_input:" + name)
        return len(_ROUTES)

    def verify_contracts(self, pit, factors, recipes):
        """Compare the frozen input graph to the actual registered implementations."""
        found = {"pit": pit, "factor": factors, "feature": {r.name: r for r in recipes}}
        for kind, items in found.items():
            if set(items) != {
                k for k, spec in self.registry.items() if spec["kind"] == kind
            }:
                raise ValueError("contract_scope_drift:" + kind)
            for name, item in items.items():
                reg = self.registry[name]
                if set(item.source_tables) != set(reg["inputs"]):
                    raise ValueError("contract_input_drift:" + name)
                if kind != "feature" and (
                    item.output_table != reg["target"]
                    or set(item.dependencies) != set(reg["requires"])
                    or set(getattr(item, "readiness_dependencies", ()))
                    - set(self.direct[name])
                ):
                    raise ValueError("contract_dependency_drift:" + name)
        return {key: len(items) for key, items in found.items()}

    async def verify_database(self, db):
        """Recheck the database view routes only on the degraded execution path."""
        targets = sorted(
            set(_ROUTES)
            | {s["target"] for s in self.registry.values() if s["kind"] == "feature"}
        )
        rows = await db.fetch(
            """select distinct n.nspname||'.'||c.relname as child,
                   s.nspname||'.'||b.relname as parent
               from pg_class c join pg_namespace n on n.oid=c.relnamespace
               left join pg_rewrite r on c.oid=r.ev_class
               left join pg_depend d on d.objid=r.oid and d.classid='pg_rewrite'::regclass
                 and d.refclassid='pg_class'::regclass and d.refobjid<>c.oid
               left join pg_class b on b.oid=d.refobjid
               left join pg_namespace s on s.oid=b.relnamespace
               where n.nspname||'.'||c.relname = any($1::text[])""",
            targets,
            timeout=15,
        )
        assets = {}
        for row in rows:
            parents = assets.setdefault(row["child"], {"parents": []})["parents"]
            if row["parent"]:
                parents.append(row["parent"])
        self.verify_routes(assets)

    def partition(self, names, failed):
        """Return exact roots even across a policy-skipped intermediary."""
        failed = set(failed)
        if failed - self.registry.keys():
            raise ValueError("unknown_failure")
        blocked = {}
        for name in names:
            affected = failed & (self.ancestors[name] | {name})
            if affected:
                blocked[name] = sorted(affected)
        return [n for n in names if n not in blocked], blocked

    def close_inputs(self, name):
        # Dependencies outside this close retain their own domain readiness
        # checks (industry classifications, calendars, stock master, etc.).
        return sorted(set(self.direct[name]) & (self.financial | self.compute))

    def close_preview(self, receipt, day):
        if type(day) is not date:
            raise ValueError("invalid_business_date")
        failed = receipt_failures(receipt, self.financial)
        if failed is None:
            raise ValueError("unconfirmed_financial_batch")
        end = datetime.fromisoformat(receipt["finished_at"])
        if end.tzinfo is None or end.astimezone(TZ).date() != day:
            raise ValueError("wrong_close_date")
        phases = {}
        for phase, names in self.phases.items():
            ready, blocked = self.partition(names, failed)
            phases[phase] = dict(eligible=ready, blocked=blocked)
        return dict(
            preview_only=True,
            production_writes=False,
            observation_credit=False,
            graph=self.digest,
            receipt=fingerprint(receipt),
            business_date=str(day),
            failed=sorted(failed),
            phases=phases,
            comparison_blockers=sorted(COMPARISON_INPUTS & failed),
            collection_success=receipt["collection_success"],
        )


def receipt_failures(record, selected):
    """None means an unsafe batch, not an empty failure set."""
    if not isinstance(record, dict) or not selected:
        return None
    if (
        record.get("contract_version") != "collection_receipt_v1"
        or record.get("terminal") is not True
        or record.get("dry_run") is not False
        or record.get("error_type")
        or not record.get("run_id")
        or not record.get("started_at")
        or not record.get("finished_at")
        or not record.get("target_fingerprint")
    ):
        return None
    expected = set(selected)
    try:
        start = datetime.fromisoformat(record["started_at"])
        end = datetime.fromisoformat(record["finished_at"])
    except (TypeError, ValueError):
        return None
    if start.tzinfo is None or end.tzinfo is None or start > end:
        return None

    def equals(items):
        return (
            isinstance(items, list)
            and len(items) == len(expected)
            and all(isinstance(i, str) for i in items)
            and set(items) == expected
        )

    outcome = record.get("batch_outcome")
    rows = record.get("results")
    if (
        not isinstance(outcome, dict)
        or not isinstance(rows, list)
        or not equals(record.get("selected_tasks"))
        or not equals(outcome.get("required_tasks"))
        or not all(isinstance(r, dict) for r in rows)
        or not equals([r.get("task_name") for r in rows])
        or outcome.get("optional_failures") != []
        or outcome.get("reason_code")
    ):
        return None
    listed = outcome.get("blocking_tasks")
    if not isinstance(listed, list) or not all(
        isinstance(k, str) and k in expected for k in listed
    ):
        return None
    failed = set(listed)
    if (
        len(listed) != len(failed)
        or record.get("collection_success") is not (not failed)
        or record.get("exit_code") != int(bool(failed))
        or outcome.get("status") != ("failed" if failed else "success")
    ):
        return None
    for row in rows:
        status = row.get("status")
        if status not in (
            "success",
            "expected_no_data",
            "expected_skip",
            "error",
            "failed",
            "partial_success",
            "needs_review",
            "completed_with_warnings",
        ) or row.get("commit_state") not in (None, "committed", "not_committed"):
            return None
        dirty = (
            status not in ("success", "expected_no_data", "expected_skip")
            or status != "success"
            and not row.get("reason")
            or row.get("validation") is False
            or row.get("commit_state") == "not_committed"
            or any(
                row.get(k)
                for k in (
                    "error_present",
                    "error_records",
                    "failed_batches",
                    "skipped_symbol_count",
                    "pending_review_count",
                )
            )
        )
        if dirty and row["task_name"] not in failed:
            return None
    return failed
