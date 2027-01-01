"""Publish isolated, immutable source editions to the enrolled laptop AlphaDB only."""

import gzip
import io
import json
from pathlib import Path
from contextlib import closing

from psycopg2.extras import Json, execute_values

from .sources import read, save, now, digest
from .panels import check
from .registry import GROUPS

BASE = Path(__file__).resolve().parent
SCHEMAS = ("overseas_local", "jkp_personal")
LOCK = 19330823756


def connect(write=False):
    from scripts.database import alphadb_nas_mirror as m

    db = m.connection(m.read(m.PROFILE), "source")
    db.set_session(readonly=not write, isolation_level="READ COMMITTED")
    return db


def protect(q):
    q.execute("set local lock_timeout='6s'; set local statement_timeout='900s'")
    q.execute(
        "SELECT pg_try_advisory_xact_lock(%s), current_database(), pg_is_in_recovery()",
        (LOCK,),
    )
    check(q.fetchone() == (True, "alphadb", False), "wrong target or already running")


def signature(q):
    from scripts.database import alphadb_nas_mirror as m

    return dict(
        shape=m.schema_signature(q),
        tables=len(m.tokens(q)),
        seq=len(m.sequences(q)),
        guarded=len(m.delta.key_catalog(q)),
        journal=m.delta.protection_hash(q, "source"),
    )


def ddl():
    layout = (BASE / "database.sql").read_text("utf8")
    return (
        "\n".join(layout.replace("__ns__", ns) for ns in SCHEMAS)
        + "\n"
        + (BASE / "research.sql").read_text("utf8")
    )


def bootstrap(run, expected=None):
    # One-time operation only. Rehearse by default and require the exact rehearsal hash.
    def absent(q):
        q.execute(
            "select count(*) from pg_namespace where nspname=any(%s)", (list(SCHEMAS),)
        )
        check(q.fetchone() == (0,), "schema exists")

    with closing(connect(True)) as db, db.cursor() as q:
        protect(q)
        absent(q)
        q.execute("select count(*) from pg_stat_replication")
        check(q.fetchone() == (0,), "check active streaming replicas")
        baseline = signature(q)
        plan = digest((ddl() + json.dumps(baseline, sort_keys=True)).encode())
        if expected:
            trial = json.loads((run / "ddl_preview.json").read_text("utf8"))
            check(
                plan == expected == trial["sha"] and trial["rolled_back"],
                "migration drift",
            )
        q.execute(ddl())
        check(signature(q) == baseline, "shared scope changed")
        q.execute("SET LOCAL alphahome.mirror_source='off'")
        unfiltered = signature(q)
        check(
            unfiltered["tables"] == baseline["tables"] + 16
            and unfiltered["shape"] != baseline["shape"],
            "wrong table scope",
        )
        q.execute("SET LOCAL alphahome.mirror_source='on'")
        q.execute("""SELECT bool_and(NOT has_schema_privilege(r.oid,n.oid,'usage'))
            FROM pg_namespace n CROSS JOIN pg_roles r WHERE n.nspname='jkp_personal'
            AND NOT r.rolsuper AND NOT pg_has_role(r.oid,n.nspowner,'member') AND r.rolcanlogin""")
        check(q.fetchone()[0] is not False, "unintended access")
        for ns in SCHEMAS:
            q.execute(f"select count(*) from {ns}.inventory")
            check(q.fetchone() == (0,), "populated target")
        report = dict(
            at=now(),
            sha=plan,
            shared=baseline,
            local=unfiltered,
            rolled_back=not expected,
        )
        if expected:
            db.commit()
            check(signature(q) == baseline, "committed scope mismatch")
        else:
            db.rollback()
            absent(q)
            check(signature(q) == baseline, "rollback failed")
        save(run / ("ddl_applied.json" if expected else "ddl_preview.json"), report)
        return report


def product_plans(run, groups):
    for group in groups:
        check(group in GROUPS, "invalid group")
        paths = sorted((run / "plan" / group).glob("*.json"))
        check(
            len(paths) >= GROUPS[group]
            if group in ("fred", "jkp")
            else len(paths) == GROUPS[group],
            f"incomplete {group}: {len(paths)}",
        )
        seen = set()
        for path in paths:
            item = json.loads(path.read_text("utf8"))
            meta = item["source"]
            check(
                item["group"] == group and path.stem == meta["product"], "key mismatch"
            )
            check(
                item["blocks"] and meta["product"] not in seen,
                "duplicate or empty product",
            )
            seen.add(meta["product"])
            yield item


def plan_sha(item):
    meta = item["source"]
    return digest(
        json.dumps(
            [
                item["group"],
                meta["product"],
                meta["sha"],
                item["version"],
                item["blocks"],
            ],
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    )


def preview(run, groups):
    keys = []
    stats = {}
    for item in product_plans(run, groups):
        group = item["group"]
        x = stats.setdefault(group, dict(products=0, sections=0, rows=0, missing=0))
        x["products"] += 1
        keys.append(plan_sha(item))
        for b in item["blocks"]:
            x["sections"] += 1
            x["rows"] += sum(p["records"] for p in b["parts"])
            x["missing"] += sum(p["nulls"] for p in b["parts"])
    return dict(sha=digest("".join(keys).encode()), stats=stats)


def add_segment(q, root, ns, p, layout):
    q.execute(
        f"""SELECT segment_id,nrows,nfields FROM {ns}.segment WHERE content_sha=%s AND layout=%s""",
        (p["plain"], layout),
    )
    old = q.fetchone()
    if old:
        check(old[1:] == (p["records"], p["fields"]), "conflicting slice")
        return old[0], 0
    text = gzip.decompress(read(root, p))
    check(
        digest(text) == p["plain"] and text.count(b"\n") == p["records"],
        "bad COPY payload",
    )
    q.execute(
        f"""INSERT INTO {ns}.segment(content_sha,layout,nrows,first_date,last_date,nfields,nnulls)
          VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING segment_id""",
        (
            p["plain"],
            layout,
            p["records"],
            p["first"],
            p["last"],
            p["fields"],
            p["nulls"],
        ),
    )
    sid = q.fetchone()[0]
    q.execute("select set_config('alphahome.segment',%s,true)", (str(sid),))
    target = {
        "numeric": "point(period_end,vals)",
        "grid": "spec(portfolio_id,codes)",
        "records": "item(payload)",
    }[layout]
    q.copy_expert(f"COPY {ns}.{target} FROM STDIN", io.BytesIO(text), size=262144)
    check(q.rowcount == p["records"], "short COPY")
    if layout == "numeric":
        q.execute(
            f"""SELECT min(period_end),max(period_end),
            sum(cardinality(vals)-cardinality(array_remove(vals,NULL))),
            bool_and(cardinality(vals)=%s AND NOT (vals && ARRAY['NaN','Infinity','-Infinity']::float8[]))
            FROM {ns}.point WHERE segment_id=%s""",
            (p["fields"], sid),
        )
        first, last, missing, valid = q.fetchone()
        check(
            valid
            and str(first) == p["first"]
            and str(last) == p["last"]
            and missing == p["nulls"],
            "invalid numeric slice",
        )
    return sid, p["records"]


def append(q, root, run, item, ns):
    meta = item["source"]
    product = meta["product"]
    group = item["group"]
    sha = plan_sha(item)
    q.execute(
        f"""SELECT edition_id,plan_sha,source_version,observed_at<=%s::timestamptz
              FROM {ns}.edition WHERE family=%s and product=%s ORDER BY edition_id DESC LIMIT 1""",
        (meta["observed"], group, product),
    )
    prev = q.fetchone()
    if prev:
        if prev[1] == sha:
            return None, 0
        # JST checks its numeric release (including R10+) before this call.
        check(prev[3] and (group == "jst" or item["version"] >= prev[2]), "vintage regression " + product)
        q.execute(
            f"""SELECT section,labels,frequency,measure FROM {ns}.section WHERE edition_id=%s""",
            (prev[0],),
        )
        labels = {a: (b, c, d) for a, b, c, d in q}
        current = {
            b["name"]: (b["fields"], b["freq"], b["measure"]) for b in item["blocks"]
        }
        check(
            all(current.get(k) == v for k, v in labels.items()),
            "contract changed " + product,
        )
        q.execute(
            f"""SELECT m.section,sum(nrows),min(first_date),max(last_date)
          FROM {ns}.member m JOIN {ns}.segment USING(segment_id) WHERE edition_id=%s GROUP BY m.section""",
            (prev[0],),
        )
        old = {a: (n, t, z) for a, n, t, z in q}
        for b in item["blocks"]:
            if b["name"] not in old:
                continue
            num, first, last = old[b["name"]]
            if b["measure"] in ("records", "grid") and group == "members":
                check(
                    sum(p["records"] for p in b["parts"]) >= num * 0.75,
                    "suspicious holdings loss",
                )
            else:
                check(
                    sum(p["records"] for p in b["parts"]) >= num,
                    "history truncated " + product,
                )
                if first and last:
                    check(
                        b["parts"][0]["first"] <= str(first)
                        and b["parts"][-1]["last"] >= str(last),
                        "coverage regression",
                    )
    blob = read(root, meta)
    q.execute(
        f"INSERT INTO {ns}.asset VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
        (meta["sha"], meta["observed"], blob),
    )
    q.execute(
        f"""INSERT INTO {ns}.edition(family,product,source_version,observed_at,run_id,raw_sha,descriptor,plan_sha)
              VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING edition_id""",
        (
            group,
            product,
            item["version"],
            meta["observed"],
            run.name,
            meta["sha"],
            Json(meta),
            sha,
        ),
    )
    eid = q.fetchone()[0]
    links = []
    inserted = 0
    for b in item["blocks"]:
        props = {k: v for k, v in b.items() if k not in ("fields", "parts")}
        q.execute(
            f"INSERT INTO {ns}.section VALUES(%s,%s,%s,%s,%s,%s)",
            (eid, b["name"], b["freq"], b["measure"], b["fields"], Json(props)),
        )
        layout = b["measure"] if b["measure"] in ("grid", "records") else "numeric"
        for i, p in enumerate(b["parts"]):
            sid, n = add_segment(q, root, ns, p, layout)
            inserted += n
            links.append((eid, b["name"], i, sid))
    execute_values(q, f"INSERT INTO {ns}.member VALUES %s", links)
    if group in ("macro", "french", "fred", "q5") and prev:
        q.execute(
            f"""SELECT 1 FROM (
          SELECT m.section,p.period_end FROM {ns}.member m JOIN {ns}.point p USING(segment_id)
          WHERE m.edition_id=%s EXCEPT
          SELECT m.section,p.period_end FROM {ns}.member m JOIN {ns}.point p USING(segment_id)
          WHERE m.edition_id=%s) z LIMIT 1""",
            (prev[0], eid),
        )
        check(not q.fetchone(), "previous dates removed " + product)
    return eid, inserted


def publish(root, run, groups, expected, commit=False):
    plan = preview(run, groups)
    check(plan["sha"] == expected, "preview changed")
    out = dict(at=now(), plan=plan, editions=0, inserted=0, committed=False)
    with closing(connect(True)) as db, db.cursor() as q:
        protect(q)
        scope = signature(q)
        series = []
        for i, item in enumerate(product_plans(run, groups)):
            group = item["group"]
            ns = SCHEMAS[int(group == "jkp")]
            series.append(plan_sha(item))
            if i % 10 == 0:
                print(
                    now(),
                    i,
                    group,
                    item["source"]["product"],
                    out["inserted"],
                    flush=True,
                )
            if group == "jst":
                from . import jst

                eid, n = jst.publish(q, root, run, item)
            else:
                eid, n = append(q, root, run, item, ns)
            out["editions"] += int(eid is not None)
            out["inserted"] += n
        check(digest("".join(series).encode()) == expected, "plan modified")
        for group in groups:
            ns = SCHEMAS[int(group == "jkp")]
            if group == "library":
                q.execute(f"""WITH pairs AS (
                    SELECT product,payload->>'id' AS id,payload->>'date' AS dt
                    FROM {ns}.records WHERE family='library' AND product IN ('returns','costs')
                ) SELECT 1 FROM pairs GROUP BY id,dt
                  HAVING id IS NULL OR dt IS NULL OR count(*)<>2 OR count(DISTINCT product)<>2 LIMIT 1""")
                check(q.fetchone() is None, "portfolio id/month mismatch")
            q.execute(
                f"""select count(distinct product),count(*),sum(rows),sum(nulls)
                        from {ns}.inventory where family=%s""",
                (group,),
            )
            check(
                tuple(plan["stats"][group].values()) == q.fetchone(),
                "published totals mismatch " + group,
            )
        check(signature(q) == scope, "shared objects changed")
        if commit:
            db.commit()
            out["committed"] = True
        else:
            db.rollback()
    out["end"] = now()
    print(out, flush=True)
    return out
