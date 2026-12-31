"""Exercise financial admission offline and optionally verify local PostgreSQL lineage.

Only SELECTs are permitted for --check-local. Never submit a downstream task.
The expected matrix is independent of the generated task graph.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
from datetime import date
from itertools import combinations
from pathlib import Path

from alphahome.governance.dependencies import DependencyGraph
from alphahome.governance.handover import index
from alphahome.governance.local import read, save, snapshot

PIT_INDICATORS = {"pit_financial_indicators", "factor_p", "factor_g"}
INCOME = PIT_INDICATORS | {"stock_income_quarterly", "pit_income_quarterly"}
BALANCE = PIT_INDICATORS | {"stock_balance_quarterly", "pit_balance_quarterly"}
EXPECTED = {
    "tushare_fina_income": INCOME,
    "tushare_fina_balancesheet": BALANCE,
    "tushare_fina_express": INCOME | BALANCE,
    "tushare_fina_forecast": INCOME,
    "tushare_fina_cashflow": {"stock_cashflow_quarterly", "pit_cashflow_quarterly"},
    "tushare_stock_holdertrade": {"holdertrade_weekly"},
    "tushare_fina_disclosure": set(),
    "tushare_fina_indicator": set(),
    "tinysoft_stock_fina_pit_ext": set(),
}


class ReadOnlyLineage:
    async def fetch(self, statement, targets, *, timeout):
        with snapshot(timeout=timeout) as q:
            q.execute("show transaction_read_only")
            if q.fetchone() != ("on",):
                raise RuntimeError("readonly_required")
            q.execute(statement.replace("$1", "%s"), (targets,))
            self.size = len(targets)
            return [dict(child=child, parent=parent) for child, parent in q.fetchall()]


def check_matrix(graph):
    if (
        set(EXPECTED) != graph.financial
        or set().union(*EXPECTED.values()) != graph.compute
    ):
        raise ValueError("financial_scope_changed")
    names = sorted(graph.compute)
    cases = []
    for size in range(len(EXPECTED) + 1):
        for failed in combinations(sorted(EXPECTED), size):
            allowed, denied = graph.partition(names, failed)
            required = {
                task: [f for f in failed if task in EXPECTED[f]] for task in names
            }
            if {k: v for k, v in required.items() if v} != denied or allowed != [
                k for k, v in required.items() if not v
            ]:
                raise ValueError("unexpected_admission:" + str(failed))
            cases.append((failed, allowed, denied))
    return cases


def run(baseline, receipt, day, folder, *, check_local):
    from alphahome.gui.services import daily_update_service as daily

    graph = DependencyGraph()
    mapping = index(baseline)
    jobs = [job for job in mapping.values() if job["role"] == "compute"]
    if {row["task"] for row in jobs} != graph.compute or len(jobs) != len(
        graph.compute
    ):
        raise ValueError("downstream_drift")
    replay = graph.close_preview(receipt, day)
    daily.pit_tasks.discover_tasks()
    daily.factor_tasks.discover_tasks()
    contracts = graph.verify_contracts(
        *(
            {
                k: v.contract
                for k, v in daily.UnifiedTaskFactory.get_tasks_by_type(kind).items()
            }
            for kind in ("pit", "factor")
        ),
        daily.FeatureRegistry.discover(),
    )
    count = None
    if check_local:
        from alphahome.common.config_manager import get_database_url
        from alphahome.common.run_models import target_fingerprint

        if target_fingerprint(get_database_url()) != receipt["target_fingerprint"]:
            raise ValueError("target_mismatch")
        reader = ReadOnlyLineage()
        asyncio.run(graph.verify_database(reader))
        count = reader.size
    cases = check_matrix(graph)
    folder.mkdir(parents=True, exist_ok=False)
    with (folder / "scenarios.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "失败采集任务",
                "可继续数",
                "暂停数",
                "可继续任务",
                "暂停任务",
                "与预期一致",
            ]
        )
        for failed, allowed, denied in cases:
            w.writerow(
                [
                    "|".join(failed),
                    len(allowed),
                    len(denied),
                    "|".join(allowed),
                    "|".join(denied),
                    True,
                ]
            )
    with (folder / "edges.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "计算任务",
                "直接来源表",
                "本次收盘的直接前置",
                "收盘范围外的直接前置",
                "可阻断本任务的采集项",
            ]
        )
        for job in jobs:
            name = job["task"]
            other = set(graph.direct[name]) - set(graph.close_inputs(name))
            w.writerow(
                [
                    name,
                    "|".join(graph.registry[name]["inputs"]),
                    "|".join(job["upstream_obligations"]),
                    "|".join(sorted(other)),
                    "|".join(sorted(graph.ancestors[name] & graph.financial)),
                ]
            )
    result = dict(
        scope="replay_only",
        production_writes=False,
        observation_credit=False,
        baseline=baseline["baseline"],
        contracts=contracts,
        checked_db_objects=count,
        cases=len(cases),
        task_decisions=len(cases) * len(jobs),
        mismatches=0,
        replay=replay,
    )
    save(folder / "verification.json", result)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", required=True, type=Path)
    p.add_argument("--receipt", required=True, type=Path)
    p.add_argument("--day", required=True, type=date.fromisoformat)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--check-local", action="store_true")
    args = p.parse_args()
    report = run(
        read(args.baseline),
        read(args.receipt),
        args.day,
        args.out,
        check_local=args.check_local,
    )
    print(
        "Verified",
        report["cases"],
        "scenarios,",
        report["task_decisions"],
        "task decisions. No dispatch.",
    )


if __name__ == "__main__":
    main()
