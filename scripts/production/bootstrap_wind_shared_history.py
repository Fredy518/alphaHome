"""Install verified Wind histories. Preview rolls back. No provider credentials or calls."""

import argparse
import asyncio
from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from alphahome.common.config_manager import get_database_url  # noqa: E402
from alphahome.common.db_manager import DBManager  # noqa: E402
from alphahome.fetchers.sources.wind import shared_archive as shared  # noqa: E402

DDL = Path(__file__).with_name("migrations") / "20261224_wind_shared_history.sql"

SEEDS = {
    "Wind第三批_原频率.json": "0840e68efce729c6b0259cbbddb97b9a2951572701178f062bf441df52512610",
    "Wind第五批_原频率.json": "9d8d33ceede4cd8123a22ed34530694a6880df74740af28539b75563251c29f1",
    "Wind商品WSD_原频率.json": "2e9f28c06be658936fcb479921b163569ea6683f81e6df06595ad4a7b4e4fe74",
}

LAST = "Wind统一刷新_all_20261130_20261201T070650550520_原频率.json"
P1_HASH = "071ede5861aa1a26bf7fc3b09eb590686d8dae69d47912a973eeae6c5c15ed2a"
HELD = {"2017-01-31", "2017-02-28", "2018-01-31"}


def inputs(defs, sqlite_path):
    folder = shared.directory()
    originals = folder.parent.parent / "2026-11_数据缺口核查"
    packages = [
        shared.read_archive(originals / name, defs, seed_sha=digest)
        for name, digest in SEEDS.items()
    ]
    packages.append(shared.read_archive(folder / LAST, defs))
    if (
        packages[-1].fingerprint
        != "69be3979eae4334552d9b76d4b0c747039278fea9f3c4a069e8de66e5cef8150"
    ):
        raise ValueError("Unexpected refresh")
    seed = {}
    for pack in packages:
        for code, d, v, _ in pack.rows:
            k = (code, d.isoformat())
            if abs(seed.setdefault(k, v) - v) > 1e-7:
                raise ValueError(f"Conflicting archives: {k}")
    blob = sqlite_path.read_bytes()
    if shared.sha(blob) != P1_HASH:
        raise ValueError("Unrecognized P1 package")
    with closing(sqlite3.connect(":memory:")) as sql:
        sql.deserialize(blob)
        sql.execute("pragma query_only=on")
        expected = {
            (c, d): x
            for c, d, x in sql.execute("select code,obs_date,value from observation")
        }
    if len(expected) != 4865 or expected != {
        k: v for k, v in seed.items() if k[0] in shared.P1
    }:
        raise ValueError("P1 portable archive mismatch")
    return packages, seed


async def verify(conn, seed):
    vals = await conn.fetch("""SELECT code,obs_date::text AS d,value FROM rawdata.p1_observation
       UNION ALL SELECT code,obs_date::text,value FROM rawdata.p0_observation
       WHERE profile in ('credit_curve','macro_month')""")
    found = {(c, d): v for c, d, v in vals}
    if len(found) != len(vals):
        raise ValueError("Repeated code/date")
    for key, x in seed.items():
        if key[0] == "M6179495" and key[1] in HELD:
            if x != 0 or key in found:
                raise ValueError("Ambiguous zero entered a production series")
        elif key not in found or abs(x - found[key]) > 1e-7:
            raise ValueError(f"Difference after import: {key}")
    held = await conn.fetch("""select obs_date::text from wind.shared_review
        where code='M6179495' and reason='ambiguous_zero' and value=0 and obs_date<'2024-01-01'""")
    if {r[0] for r in held} != HELD:
        raise ValueError("Invalid review set")
    spreads = await conn.fetchval("""select count(*) from wind.p0_credit_spread_bp
        where obs_date<'2024-01-01' and aaa_minus_cgb_5y is not null and aaa_minus_cgb_10y is not null
        and aaa_minus_cdb_1y is not null and aaa_minus_cdb_10y is not null""")
    if spreads != 2502:
        raise ValueError("Missing historical government yield matches")
    return {
        "verified_keys": len(seed),
        "held": len(held),
        "earlier_spread_dates": spreads,
    }


async def run(conn, sqlite_path, approval):
    await conn.execute("SET LOCAL lock_timeout='6s'")
    await conn.execute("SET LOCAL statement_timeout='60s'")
    identity = await conn.fetchrow(
        "select current_database(),pg_is_in_recovery(),inet_server_addr()::text,inet_server_port()"
    )
    if identity[0] != "alphadb" or identity[1]:
        raise RuntimeError("Expected AlphaDB primary")
    await conn.execute(shared.LOCK)
    new = await conn.fetchval("select to_regclass('wind.shared_archive') is null")
    ddl = DDL.read_bytes()
    before = await conn.fetchval("select count(*) from wind.p0_observation")
    claims = await conn.fetchval("select count(*) from wind.p0_request")
    if new:
        if before != 4558 or claims:
            raise ValueError("Initial AlphaDB baseline changed")
        await conn.execute(ddl.decode("utf8"))
    defs = await shared.definitions(conn)
    packs, seed = await asyncio.to_thread(inputs, defs, sqlite_path)
    results = [await shared.ingest(conn, p) for p in packs]
    added = {k: sum(r[k] for r in results) for k in ("p0", "p1", "review")}
    expected = (
        {"p0": 15646, "p1": 4865, "review": 3}
        if new
        else {"p0": 0, "p1": 0, "review": 0}
    )
    if added != expected:
        raise ValueError(f"Unexpected changes: {added}")
    stats = await verify(conn, seed)
    result = dict(
        database=identity[0],
        new_install=new,
        preexisting_p0=before,
        claims=claims,
        migration=shared.sha(ddl),
        inputs=[p.fingerprint for p in packs],
        added=added,
        **stats,
    )
    digest = shared.sha(json.dumps([list(identity), result], sort_keys=True).encode())
    if approval is not None and approval != digest:
        raise ValueError("Preview changed")
    return dict(**result, plan_hash=digest, committed=bool(approval))


async def main(args):
    db = DBManager(get_database_url(), mode="async")
    try:
        await db.connect()
        async with db.pool.acquire() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                receipt = await run(conn, args.sqlite, args.apply_plan_hash)
            except BaseException:
                await tx.rollback()
                raise
            if args.apply_plan_hash:
                await tx.commit()
            else:
                await tx.rollback()
            print(json.dumps(receipt, ensure_ascii=False, indent=2))
    finally:
        await db.close()


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite", type=Path)
    parser.add_argument("--apply-plan-hash")
    asyncio.run(main(parser.parse_args()))
