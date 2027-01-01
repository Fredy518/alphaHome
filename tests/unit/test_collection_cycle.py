from datetime import date, datetime, timedelta
from unittest.mock import AsyncMock

import pytest

# Shared offline handover fixture (no task scheduler, live API or database).
from test_intake_handover import manifest as inventory_fixture  # noqa: F401

from alphahome.governance import collection as c
from alphahome.governance import collection_task, world
from alphahome.governance import responsibility as resp
from alphahome.governance.local import TZ, fingerprint, read, save
from alphahome.governance.planning import configuration


@pytest.fixture
def manifest(request):
    return request.getfixturevalue("inventory_fixture")


def stamp(hour=17, minute=0):
    return datetime(2026, 12, 31, hour, minute, tzinfo=TZ)


def monday(d):
    return d - timedelta(days=max(0, d.weekday() - 4))


def ok():
    return {"status": "verified", "checked": True, "proof": "fixture"}


def test_coverage(manifest):
    owners = resp.assignments(*configuration())
    assert len(owners) == 237
    assert owners["msci_global_equity_net_return"]["owner"] == "msci_suspended"
    assert not any(j["task"]=="msci_global_equity_net_return" for j in c.index(manifest).values())
    assert len([r for r in owners.values() if r["kind"] == "auto"]) == 39
    assert owners["tushare_others_hktradecal"]["partition"] == "HKEX"
    assert "HKEX" not in owners["tushare_others_tradecal"]["partition"]
    assert owners["fred_macro_ted"]["kind"] == "historical"
    assert owners["akshare_macro_usa_unemployment"]["kind"] == "quarantine"
    assert owners["tinysoft_stock_minute"]["kind"] == "manual_only"
    assert owners["wind_p0_observation"]["kind"] == "on_demand"
    assert (
        sum(len(j["series"]) for j in c.index(manifest).values() if "schedule" in j)
        == 185
    )
    assert manifest["summary"]["planned_factory"] == 91


@pytest.mark.parametrize("drift", ["remove", "duplicate", "unknown", "expand", "clock"])
def test_fail_closed(drift):
    groups = read(resp.FILE)
    if drift == "remove":
        groups["world_us"]["tasks"].pop()
    if drift == "duplicate":
        groups["world_us"]["tasks"].append("tushare_stock_daily")
    if drift == "unknown":
        groups["world_us"]["tasks"].append("new_task")
    if drift == "expand":
        groups["world_us"]["tasks"].append(groups["wind"]["tasks"].pop())
    if drift == "clock":
        groups["world_us"]["clock"] = "today"
    with pytest.raises(ValueError):
        resp.assignments(*configuration(), groups)


def test_tampered_data_cannot_expand_dispatch(manifest):
    job = next(r for r in manifest["obligations"] if "schedule" in r)
    job["series"] = ["different"]
    manifest["baseline"] = fingerprint(
        {k: v for k, v in manifest.items() if k not in ("baseline", "summary")}
    )
    with pytest.raises(ValueError, match="world_schedule"):
        c.index(manifest)


def test_business_clocks(manifest):
    assert c.cutoff("previous_month", stamp()) == date(2026, 11, 30)
    assert c.cutoff("previous_month", stamp() + c.ONE) == date(2026, 12, 31)
    assert c.cutoff("utc_day", stamp(7)) == date(2026, 12, 29)
    assert c.cutoff("utc_day", stamp(8, 10)) == date(2026, 12, 30)
    assert c.cutoff("ny_midnight", stamp(12), monday) == date(2026, 12, 29)
    assert c.cutoff("ny_midnight", stamp(13, 15), monday) == date(2026, 12, 30)
    assert c.cutoff("ny_midnight", stamp(13, 15).replace(month=7), monday) == date(
        2026, 7, 30
    )
    assert c.cutoff("xnys", stamp(6).replace(day=28), monday) == date(2026, 12, 25)
    assert not c.schedule(manifest, stamp(5), session=monday)["due"]
    assert len(c.schedule(manifest, stamp(), session=monday)["due"]) == 39
    with pytest.raises(ValueError):
        c.schedule(manifest, stamp().replace(tzinfo=None))


async def test_missing_calendar_is_local(manifest, tmp_path):
    def denied(day):
        raise ValueError("calendar")

    adapter = AsyncMock(return_value=ok())
    runner = c.Runner(manifest, tmp_path, "test", clock=stamp)
    report = await runner.poll(adapter, session=denied)
    assert len(report["runs"]) == 33 and len(report["issues"]) == 6
    assert not report["ok"]


async def test_cycle_retries_and_version_isolation(manifest, tmp_path):
    ts = stamp()
    runner = c.Runner(manifest, tmp_path, "unit", clock=lambda: ts)
    key = "world_markets/ecb_global_fx_reference"
    calls = []

    async def adapter(job, end):
        calls.append(job["id"])
        return {"status": "failed", "error": "source"} if job["id"] == key else ok()

    first = await runner.poll(adapter, session=monday)
    assert (
        not first["ok"] and len(first["runs"]) == 39 and list(first["issues"]) == [key]
    )
    assert not (await runner.poll(adapter, session=monday))["runs"]
    ts += timedelta(minutes=45)
    assert len((await runner.poll(adapter, session=monday))["runs"]) == 1
    ts += timedelta(minutes=45)
    assert not (await runner.poll(adapter, session=monday))["runs"]
    ts += c.ONE
    report = await runner.poll(AsyncMock(return_value=ok()), session=monday)
    assert report["ok"] and len(report["runs"]) == 37
    assert all(r["mode"] == "replay" for r in report["runs"])
    assert len(list((runner.root / "attempts").glob("*.start.json"))) == 77
    assert (
        len(
            c.schedule(manifest, ts + 7 * c.ONE, runner.history(), session=monday)[
                "due"
            ]
        )
        == 38
    )
    assert (
        len(
            c.schedule(manifest, ts + 31 * c.ONE, runner.history(), session=monday)[
                "due"
            ]
        )
        == 39
    )
    with pytest.raises(ValueError, match="journal_drift"):
        c.Runner(manifest, tmp_path, "other", clock=stamp).history()
    assert not (tmp_path / "production").exists()


async def test_uncertain_commit_never_auto_retried(manifest, tmp_path):
    ts = stamp()
    r = c.Runner(manifest, tmp_path, "unit", clock=lambda: ts)

    async def stub(job, day):
        if job["task"] == "coinbase_btc_usd_daily":
            raise RuntimeError("must-never-log-this-string")
        if job["task"] == "kraken_xbt_usd_daily":
            return {"status": "published"}
        return ok()

    check = await r.poll(stub, session=monday)
    assert sorted(check["issues"].values()) == ["committed_pending", "unknown"]
    ts += c.ONE
    assert len((await r.poll(stub, session=monday))["runs"]) == 35
    path = r.root / "latest.json"
    assert "must-never-log" not in path.read_text("utf8")
    row = read(path)
    row["jobs"].clear()
    save(path, row)
    with pytest.raises(ValueError, match="drift"):
        r.history()


async def test_shared_domestic_edition_journal_and_guard(manifest, tmp_path):
    t = stamp()
    runner = c.Runner(manifest, tmp_path, "demo", clock=lambda: t)
    adapter = AsyncMock(return_value=ok())
    day = t.date()
    core = await runner.phase("financial", day, adapter)
    assert len(core) == 8
    assert len(await runner.phase("us", day, adapter)) == 1
    result = await runner.phase("financial_extension", day, adapter)
    assert result[0]["status"] == "blocked" and adapter.await_count == 9
    t = t.replace(hour=1) + c.ONE
    assert (await runner.phase("financial_extension", day, adapter))[0][
        "business_date"
    ] == str(day)
    ledger = {
        k: {"date": "2026-12-01", "sha": "one", "run": "proof"}
        for k in manifest["summary"]["groups"]
        if k != "teaching"
    }
    assert len(await runner.phase("overseas", t.date(), adapter, ledger=ledger)) == 8
    assert len(runner.history()) == 18
    with pytest.raises(ValueError):
        await runner.phase("world_close", day, adapter)
    with c.exclusive(runner.root), pytest.raises(RuntimeError, match="already_running"):
        await runner.poll(adapter)


def test_partial_and_stale_paths(manifest):
    jobs = c.index(manifest)
    j = jobs["world_close/yahoo_global_etf_returns"]
    day = stamp().date()
    after = {s: (day, 100) for s in j["series"]}
    r = world.assess_result(j, day, {"status": "partial_success", "rows": 4}, {}, after)
    assert r["status"] == "committed_pending"
    assert (
        world.assess_result(
            j, day, {"status": "expected_no_data", "reason": "unspecified"}, {}, after
        )["status"]
        == "failed"
    )
    del after["SPY"]
    after["IWM"] = (day - c.ONE, 100)
    r = world.assess_result(j, day, {"status": "success", "rows": len(after)}, {}, after)
    assert (
        r["status"] == "failed"
        and r["missing"] == ["SPY"]
        and r["stale"][0][0] == "IWM"
    )
    assert (
        world.limit(jobs["world_rates/fred_global_economic_indicators"], "GDPC1") == 210
    )
    assert (
        world.limit(jobs["world_rates/fred_global_economic_indicators"], "DFII5") == 12
    )


def test_preflight_cannot_use_laptop(monkeypatch, tmp_path):
    monkeypatch.setattr(collection_task.socket, "gethostname", lambda: "r9000x")
    with pytest.raises(RuntimeError, match="not_production_site"):
        collection_task.verify(tmp_path, "bad")


async def test_denied_one_source_only(manifest, tmp_path):
    ts = stamp()
    runner = c.Runner(manifest, tmp_path, "demo", clock=lambda: ts)
    key = "world_markets/ecb_global_fx_reference"

    async def adapter(job, day):
        if job["id"] == key:
            return {"status": "blocked", "error": "provider_denied", "http_status": 403}
        return ok()

    report = await runner.poll(adapter, session=monday)
    assert report["issues"] == {key: "blocked"}
    ts += c.ONE
    report = await runner.poll(adapter, session=monday)
    assert report["plan"]["held"][key] == "provider_denied"
    assert len(report["runs"]) == 36
    assert runner.history()[key]["http_status"] == 403


def test_native_receipts_not_relabelled_as_published(manifest):
    from alphahome.governance.collection_status import consolidate

    day = stamp().date()
    groups = manifest["summary"]["groups"]
    ledger = {
        k: {"date": "2026-12-30", "sha": "abc", "run": "prior"}
        for k in groups
        if k != "teaching"
    }
    overseas = {
        "started": stamp().isoformat(),
        "ended": stamp().isoformat(),
        "dry": False,
        "replay": False,
        "run": "today",
        "coverage": {k: {"products": n, "rows": 1} for k, n in groups.items()},
        "results": {},
    }
    us = {
        "policy": "kf_us_p0_v1",
        "release_id": 1,
        "status": "probe_current",
        "started": stamp().isoformat(),
        "finished": stamp().isoformat(),
        "age_days": 61,
        "manifest_sha256": "a" * 64,
    }
    report = consolidate(manifest, day, overseas=overseas, ledger=ledger, us=us)
    assert report["by_state"] == {"not_due": 8, "probe_only": 1}
    assert not report["observation_credit"] and not report["production_writes"]
    ledger["fred"]["date"] = "2026-12-01"
    us["age_days"] = 65
    assert (
        consolidate(manifest, day, overseas=overseas, ledger=ledger, us=us)["by_state"][
            "failed"
        ]
        == 2
    )
    overseas["dry"] = True
    with pytest.raises(ValueError):
        consolidate(manifest, day, overseas=overseas, ledger=ledger)


def test_clean_split_empty_and_suspicious_absence(manifest):
    jobs = c.index(manifest)
    j = jobs["world_us/massive_stock_us_split"]
    date0 = stamp().date()
    after = {"": (date0 - timedelta(days=3), 2)}
    assert (
        world.assess_result(j, date0, {"status": "no_data"}, after, after)["status"]
        == "failed"
    )
    assert (
        world.assess_result(
            j, date0, {"status": "expected_no_data", "reason": "no split"}, after, after
        )["status"]
        == "unchanged"
    )
    assert (
        world.assess_result(
            j,
            date0,
            {"status": "success", "rows": 1, "failed_batches": 1},
            after,
            after,
        )["status"]
        == "committed_pending"
    )


def test_interior_and_thin_days_are_not_latest_watermarks(manifest):
    jobs = c.index(manifest)
    days = [stamp().date() - i * c.ONE for i in (2, 1, 0)]
    job = jobs["world_us/massive_stock_us_daily"]
    assert world.gaps(
        job, days, [("", day, 999 if day == days[1] else 1001) for day in days]
    ) == [("", days[1])]
    job = jobs["world_close/yahoo_global_etf_returns"]
    rows = [
        (s, day, 1)
        for s in job["series"]
        for day in days
        if (s, day) != ("SPY", days[0])
    ]
    assert world.gaps(job, days, rows) == [("SPY", days[0])]
    assert world.window(jobs["world_us/massive_stock_us_split"], days[-1]) is None


def test_retried_parent_invalidates_chain(tmp_path, manifest):
    runner = c.Runner(manifest, tmp_path, "u", clock=stamp)
    # Exercise a three-generation dependency, even if direct dependencies evolve.
    runner.jobs = {
        "a": {},
        "b": {"upstream_obligations": ["a"]},
        "c": {"upstream_obligations": ["b"]},
    }
    history = {
        k: {
            "business_date": "2026-12-31",
            "status": "verified",
            "finished_at": stamp(n).isoformat(),
        }
        for n, k in enumerate("abc", 1)
    }
    assert runner.eligible("c", "2026-12-31", history)
    history["a"]["finished_at"] = stamp(4).isoformat()
    assert not runner.eligible("c", "2026-12-31", history)


async def test_real_access_denial_not_swallowed(monkeypatch):
    from unittest.mock import Mock

    from alphahome.fetchers.tasks.macro import allocation_markets as m

    response = Mock(status_code=403)
    response.raise_for_status.side_effect = m.requests.HTTPError()
    monkeypatch.setattr(m.requests, "get", Mock(return_value=response))
    task = object.__new__(m.MSCIGlobalEquity)
    with pytest.raises(m.requests.HTTPError):
        await task.fetch_batch(
            {"symbol": "892400", "start_date": "20261201", "end_date": "20261230"}
        )
    assert task.access_denied_status == 403
