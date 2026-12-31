"""Opt-in provider probe. Only unauthenticated endpoints, disposable local DB."""

import asyncio
import os
from datetime import timedelta
from pathlib import Path

import pytest

from alphahome.common.task_system import UnifiedTaskFactory as Factory
from alphahome.fetchers.tasks import discover_tasks
from alphahome.governance.collection import cutoff
from alphahome.governance.handover import index
from alphahome.governance.local import now, read, save
from alphahome.governance.world import FactoryAdapter

PROBES = {
    "ecb_global_fx_reference",
    "cboe_global_risk_indices",
    "coinbase_btc_usd_daily",
    "kraken_xbt_usd_daily",
    "msci_global_equity_net_return",
    "bis_global_policy_rates",
    "yahoo_index_sp500_total_return",
    "yahoo_global_etf_returns",
}


async def sample(url, jobs, out):
    discover_tasks()
    await Factory.initialize(db_url=url)
    reports = {}
    try:
        db = Factory.get_db_manager()
        assert (
            await db.fetch_val("select current_database()") == "alphahome_test_replica"
        )
        adapter = FactoryAdapter(Factory, db)
        await db.execute("create schema if not exists rawdata")
        for job in jobs:
            name = job["task"]
            end = cutoff(job["schedule"]["clock"], now())
            schema, table = job["target"].split(".")
            await db.execute(f"create schema if not exists {schema}")
            cols = (
                "series_id text, date date, value double precision, primary key(series_id,date)"
                if job["series"]
                else "date date primary key, open float8, high float8, low float8, close float8, volume float8"
            )
            if name == "yahoo_index_sp500_total_return":
                cols = "date date primary key, value float8"
            if name == "yahoo_global_etf_returns":
                cols += ",adjusted_close float8, distribution float8, split_ratio float8, capital_gain float8"
            await db.execute(
                f"create table {schema}.{table} (update_time timestamp default now(), {cols})"
            )
            await db.execute(
                f"create view rawdata.{table} as select * from {schema}.{table}"
            )
            # Synthetic anchors only. Never count seeds as downloaded values.
            anchor = end - timedelta(days=14)
            if name == "yahoo_global_etf_returns":
                # The normal source compares a stored overlap before deciding
                # whether to rebase. Only use genuine, read-only snapshot rows.
                from datetime import date

                seeds = read(os.environ["AH_INTAKE_ETF_SEED"])
                assert sorted(seeds["values"]) == sorted(job["series"])
                anchor = date.fromisoformat(seeds["day"])
                assert 14 <= (end - anchor).days < 21
                for symbol, (price, adjusted) in seeds["values"].items():
                    await db.execute(
                        f"insert into {schema}.{table} (date,series_id,value,adjusted_close) values ($1,$2,$3,$4)",
                        anchor,
                        symbol,
                        price,
                        adjusted,
                    )
            elif job["series"]:
                await db.execute(
                    f"insert into {schema}.{table} (date,series_id) select $1,unnest($2::text[])",
                    anchor,
                    job["series"],
                )
            else:
                await db.execute(
                    f"insert into {schema}.{table} (date) values ($1)", anchor
                )
            try:
                r = await asyncio.wait_for(adapter(job, end), timeout=220)
                n = await db.fetch_val(
                    f"select count(*) from {schema}.{table} where date>$1", anchor
                )
                reports[name] = dict(**r, after_seed=n, cutoff=end)
            except Exception as exc:  # noqa: BLE001 - collect the remaining isolated results
                reports[name] = {"error": type(exc).__name__, "status": "failed"}
            save(out, reports)
    finally:
        await Factory.shutdown()
    assert set(reports) == {j["task"] for j in jobs}
    assert all(
        r["status"] == "verified" and r["after_seed"] > 0 for r in reports.values()
    ), {k: r["status"] for k, r in reports.items()}


@pytest.mark.skipif(
    not os.environ.get("AH_INTAKE_PUBLIC_PROBE"),
    reason="explicit public endpoint test only",
)
def test_public(tmp_path, monkeypatch):
    from test_nas_security_isolated import temporary_pg

    path = Path(os.environ["AH_INTAKE_PUBLIC_PROBE"])
    assert path.is_absolute() and not path.exists()
    data = read(os.environ["AH_INTAKE_TEST_MANIFEST"])
    chosen = set(os.environ["AH_INTAKE_PUBLIC_TASKS"].split(","))
    if not chosen or not chosen <= PROBES:
        raise ValueError("unknown_probe")
    jobs = [j for j in index(data).values() if j["task"] in chosen]
    assert len(jobs) == len(chosen)
    with temporary_pg(tmp_path / "pg", monkeypatch) as (_, url):
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
        asyncio.run(sample(url, jobs, path))
