"""Verify workbooks and commit via AlphaHome's shared archive ingestion."""

import asyncio
import csv
import logging
import io
from collections import Counter
from monthly_edb import (
    D,
    A,
    B,
    C,
    ensure,
    dates,
    assess,
    sha,
    now,
    read,
    digest,
    grid,
    fixed,
    shared,
    date,
    datetime,
    sys,
    get_database_url,
    definitions,
)
from alphahome.common.db_manager import DBManager

PLAN = "0ad43188780fa02d4af0b19a334ab3e10aae113dbb9ce3e01c81f3bd4c96a912"


def table(filename, header, rows):
    f = D / filename
    stream = io.StringIO(newline="")
    w = csv.writer(stream)
    w.writerow(header)
    w.writerows(rows)
    contents = stream.getvalue().encode("utf-8-sig")
    if not f.exists():
        with f.open("xb") as out:
            out.write(contents)
    ensure(f.read_bytes() == contents, f)


def industrial(d):
    return d.month in [2, 5, 8, 11] if d.year == 2010 else d.month != 1


def verify_books():
    plan = read(D / "edb_plan.json")
    ensure(sha(plan) == PLAN and plan["defs"] == definitions(), "metadata")
    ensure(
        set(plan["batches"]) == {p.name.split(".")[0] for p in D.glob("*.edb.sent")},
        "receipts",
    )
    packs = []
    rows = []
    skip = []
    logs = []
    prev = ""
    for name, ds in plan["batches"].items():
        raw, log = grid(name, PLAN)
        start = read(D / (name + ".edb.sent"))["at"]
        ensure(prev < start < log["at"], "time")
        prev = log["at"]
        assess(raw)
        fn = log["file"]
        obs = {}
        doc = dict(
            extracted_at=log["at"],
            requested_end=ds[-1],
            source_file=fn,
            source_sha256=log["sha"],
            series={},
        )
        records = []
        for i, c in enumerate(C, 1):
            seq = {}
            for item in raw[9:]:
                d = item[0].date()
                v = item[i]
                if c in B and not industrial(d):
                    ensure(v == 0, (c, d, v))
                    skip.append(
                        [
                            c,
                            d,
                            v,
                            "no_monthly_national_release_2010"
                            if d.year == 2010
                            else "january_exempt",
                            fn,
                        ]
                    )
                    continue
                ensure(v not in (None, 0, -999999), (c, d, v))
                seq[d] = float(v)
                records.append((c, d, float(v), fn))
                rows.append((d.isoformat(), c, float(v), fn, log["at"]))
            obs[c] = seq
            title, freq, unit = plan["defs"][c]
            doc["series"][c] = dict(
                name=title,
                unit=unit,
                frequency=freq,
                source=raw[7][i],
                source_update_date=str(raw[8][i]),
                source_range=raw[6][i].split(":"),
                source_file=fn,
                count=len(seq),
                observations=[
                    dict(period_end=d.isoformat(), value=x) for d, x in seq.items()
                ],
            )
        shared.verify_workbook(
            shared.checked_file(D, fn, log["sha"]), {c: plan["defs"][c] for c in C}, obs
        )
        file = D / ("Wind历史补齐_" + name + "_原频率.json")
        fixed(file, doc)
        packs.append(
            shared.Archive(
                file.name,
                digest(file),
                date.fromisoformat(ds[-1]),
                datetime.fromisoformat(log["at"]),
                {fn: log["sha"]},
                records,
            )
        )
        logs.append(
            [
                name,
                ds[0],
                ds[-1],
                len(ds) * 4,
                len(records),
                len(ds) * 4 - len(records),
                log["sha"],
                digest(file),
            ]
        )
    ensure(
        len({(r[0], r[1]) for r in rows}) == len(rows) == 170 and len(skip) == 22,
        "monthly totals",
    )
    ensure(
        Counter(r[1] for r in rows) == {A[0]: 48, A[1]: 48, B[0]: 37, B[1]: 37},
        "coverage",
    )
    ensure(
        {(d, c) for d, c, *_ in rows} | {(d.isoformat(), c) for c, d, *_ in skip}
        == {(d, c) for d in dates() for c in C},
        "coverage grid",
    )
    ensure(len({v for d, c, v, *_ in rows if c in A}) > 38, "variation")
    ensure(
        [(v, c) for d, c, v, *_ in rows if d == "2010-02-28" and c == B[0]]
        == [(119.69, B[0])],
        "NBS check",
    )
    table(
        "macro_added.csv",
        ["obs_date", "code", "value", "source", "observed_at"],
        sorted(rows),
    )
    table(
        "macro_exclusions.csv",
        ["code", "obs_date", "raw_value", "reason", "workbook"],
        sorted(skip),
    )
    table(
        "macro_batches.csv",
        [
            "label",
            "first",
            "last",
            "requested",
            "valid",
            "excluded",
            "book_sha256",
            "archive_sha256",
        ],
        logs,
    )
    return packs, sha([PLAN, logs, rows, skip])


WR0 = "(code in ('G0002323','G0002324') and obs_date between '20100101' and '20131231')"
WR1 = "(code in ('M0000557','M0000561') and obs_date between '20100101' and '20131231')"


async def apply(conn, mode, key, packs, inputs):
    verify = mode == "verify"

    async def get(sql, *args):
        return [tuple(row) for row in await conn.fetch(sql, *args)]

    async def counts():
        return list(
            (
                await get("""select (select count(*) from wind.p0_observation),(select count(*) from wind.p1_observation),
                (select count(*) from wind.shared_archive),(select count(*) from wind.shared_review),
                (select count(*) from wind.index_ftm_monthly),(select count(*) from wind.p0_request),
                (select count(*) from wind.index_ftm_monthly_request)""")
            )[0]
        )

    async def legacy():
        queries = dict(
            p0=f"select * from wind.p0_observation where not {WR0} order by profile,obs_date,code,field",
            p1=f"select * from wind.p1_observation where not {WR1} order by code,obs_date",
            ftm="select * from wind.index_ftm_monthly order by trade_date,ts_code",
            review="select * from wind.shared_review order by code,obs_date,archive_sha256",
            macro="select * from wind.p0_macro_vintages order by 1",
            requests="select * from wind.p0_request order by 1,2",
            ftm_requests="select * from wind.index_ftm_monthly_request order by 1",
        )
        hashes = {k: sha(await get(sql)) for k, sql in queries.items()}
        hashes["archives"] = sha(
            await get(
                "select * from wind.shared_archive where not (sha256=any($1)) order by 1",
                [p.fingerprint for p in packs],
            )
        )
        return hashes

    tr = conn.transaction(isolation="repeatable_read", readonly=verify)
    await tr.start()
    try:
        await conn.execute(
            "set local lock_timeout='5s'; set local statement_timeout='40s'; set local time zone 'Asia/Shanghai'"
        )
        if not verify:
            await conn.execute(shared.LOCK)
            await conn.execute(
                "lock table wind.p0_observation,wind.p1_observation,wind.shared_archive,wind.shared_review in share row exclusive mode"
            )
        ensure(
            await get("select current_database(),pg_is_in_recovery()")
            == [("alphadb", False)],
            "target",
        )
        old = await legacy()
        before = await counts()
        if verify:
            base = read(D / "preview.json")["before"]
            ensure(old == read(D / "commit.json")["unchanged"], "legacy drift")
        else:
            base = before
            ensure(
                before == [24349, 5070, 10, 3, 3160, 0, 0]
                and not await get(
                    f"select code from wind.p0_observation where {WR0} union all select code from wind.p1_observation where {WR1}"
                ),
                before,
            )
        signature = sha([base, inputs, old])
        if mode == "commit":
            ensure(
                key == signature == read(D / "preview.json")["signature"]
                and not (D / "commit.json").exists(),
                "input drift",
            )
        if verify:
            ensure(signature == read(D / "commit.json")["signature"], "readback plan")
        if not verify:
            for p in packs:
                result = await shared.ingest(conn, p)
                ensure(
                    not result["skipped"]
                    and not result["review"]
                    and result["p0"] + result["p1"] == len(p.rows),
                    result,
                )
            await conn.execute("set constraints all immediate")
            for p in packs:
                ensure((await shared.ingest(conn, p))["skipped"], "replay")
        after = await counts()
        ensure(after == [24445, 5144, 15, 3, 3160, 0, 0], after)
        exp0 = {
            (c, d): (v, src, p.observed, "macro_month", c, None)
            for p in packs
            for c, d, v, src in p.rows
            if c in A
        }
        exp1 = {
            (c, d): (v, src, p.observed, p.fingerprint)
            for p in packs
            for c, d, v, src in p.rows
            if c in B
        }
        r0 = await get(
            f"select code,obs_date,value,source,observed_at,profile,field,unit from rawdata.p0_observation where {WR0}"
        )
        r1 = await get(
            f"select code,obs_date,value,source,observed_at,archive_sha256 from rawdata.p1_observation where {WR1}"
        )
        ensure({r[:2]: r[2:] for r in r0} == exp0 and len(r0) == 96, "P0")
        ensure({r[:2]: r[2:] for r in r1} == exp1 and len(r1) == 74, "P1")
        for p in packs:
            ensure(
                await get(
                    "select archive_file,requested_end,observed_at,codes,source_rows,added_p0+added_p1,review_rows from wind.shared_archive where sha256=$1",
                    p.fingerprint,
                )
                == [
                    (
                        p.filename,
                        p.cutoff,
                        p.observed,
                        sorted(C),
                        len(p.rows),
                        len(p.rows),
                        0,
                    )
                ],
                p.filename,
            )
        coverage = await get(
            "select code,first_date,last_date,n,timed,review_rows from wind.shared_coverage where frequency='月' order by 1"
        )
        ensure(
            {r[0]: r[3] for r in coverage}
            == {
                A[0]: 203,
                A[1]: 203,
                B[0]: 178,
                B[1]: 178,
                "M0001622": 264,
                "M6179492": 119,
                "M6179495": 116,
            },
            coverage,
        )
        ensure(old == await legacy(), "prior data changed")
        report = dict(
            signature=signature,
            mode=mode,
            at=now(),
            before=before,
            after=after,
            unchanged=old,
            coverage=coverage,
            inputs=inputs,
            new_p0=len(r0),
            new_p1=len(r1),
            excluded=22,
        )
        if mode == "commit":
            await tr.commit()
        else:
            await tr.rollback()
        if not (D / (mode + ".json")).exists():
            save_report(mode, report)
        print(mode, signature, before, after)
    finally:
        if conn.is_in_transaction():
            await tr.rollback()


def save_report(mode, report):
    fixed(D / (mode + ".json"), report)


async def go(mode, key=""):
    ensure(mode in ("preview", "commit", "verify"), mode)
    packs, inputs = verify_books()
    db = DBManager(get_database_url(), mode="async")
    try:
        await db.connect()
        async with db.pool.acquire() as conn:
            await apply(conn, mode, key, packs, inputs)
    finally:
        await db.close()


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    asyncio.run(go(*sys.argv[1:]))
