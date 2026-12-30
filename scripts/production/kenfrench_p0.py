"""Monthly Ken French P0 job. Default preview. Never performs schema changes."""

from __future__ import annotations

import argparse
import io
import json
import os
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import sys

from psycopg2.extras import Json, execute_values

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from alphahome.fetchers.sources import kenfrench as kf  # noqa: E402
from scripts.database import alphadb_nas_mirror as mirror  # noqa: E402

HOME = Path.home() / ".alphahome" / "kenfrench"
LOCK = 5035107872168235
POLICY = "kf_us_p0_v1"


def now():
    return datetime.now(timezone.utc)


def manifest_of(blobs):
    files = {f: kf.sha(b) for f, b in blobs.items()}
    return files, kf.sha(json.dumps(files, sort_keys=True).encode())


def connect(write=False):
    # Use only the enrolled, identity-checked local AlphaDB. No NAS write URL.
    db = mirror.connection(mirror.read(mirror.PROFILE), "source")
    db.set_session(readonly=not write, isolation_level="READ COMMITTED")
    return db


def previous(q):
    q.execute("""SELECT release_id,crsp_month,manifest_sha256,manifest
                 FROM kenfrench.p0_vintage ORDER BY release_id DESC LIMIT 1""")
    return q.fetchone()


def stage(q, panels):
    q.execute("""CREATE TEMP TABLE kf_stage(panel_id text, obs_date date, vals numeric[],
                 PRIMARY KEY (panel_id,obs_date)) ON COMMIT DROP""")
    for key, panel in panels.items():
        buf = io.StringIO()
        for t, values in panel.rows.items():
            text = ",".join("NULL" if s is None else s for s in values)
            buf.write(f"{key}\t{t.isoformat()}\t{{{text}}}\n")
        buf.seek(0)
        q.copy_expert("COPY pg_temp.kf_stage FROM STDIN", buf)
    q.execute("ANALYZE pg_temp.kf_stage")


def verify_stage(q, panels, manifest, rid):
    q.execute("""SELECT count(*), count(*) FILTER(WHERE (a.vals IS DISTINCT FROM b.vals)
              OR a.obs_date IS NULL OR b.obs_date IS NULL)
              FROM pg_temp.kf_stage a FULL JOIN kenfrench.p0_latest b USING(panel_id,obs_date)""")
    n, errors = q.fetchone()
    kf.require(
        n == sum(len(p.rows) for p in panels.values()) and errors == 0, "panel mismatch"
    )
    q.execute(
        """SELECT filename,sha256,encode(sha256(content),'hex') FROM kenfrench.p0_archive
                WHERE sha256=ANY(%s)""",
        (list(manifest.values()),),
    )
    files = q.fetchall()
    kf.require(
        {f: s for f, s, h in files if s == h} == manifest, "ZIP provenance mismatch"
    )
    q.execute(
        """SELECT panel_id, array_agg(code ORDER BY slot) FROM kenfrench.p0_field
                 WHERE release_id=%s GROUP BY panel_id""",
        (rid,),
    )
    kf.require(
        dict(q.fetchall()) == {name: p.codes for name, p in panels.items()},
        "dictionary mismatch",
    )
    q.execute("""SELECT count(*) FROM pg_temp.kf_stage t LEFT JOIN kenfrench.us_bill_monthly_return b
        ON b.date=t.obs_date AND b.series_id='RF_1M'
        WHERE t.panel_id='ff3.M.F' AND b.value IS DISTINCT FROM t.vals[4]::float8""")
    kf.require(q.fetchone()[0] == 0, "legacy RF divergence")
    return dict(verified_vectors=n, verified_files=len(files), legacy_rf_mismatch=0)


def ingest(q, blobs, observed, parsed, expected=None):
    stamp, panels, defs, stats = parsed
    files, signature = manifest_of(blobs)
    kf.require(expected is None or signature == expected, "preview changed")
    q.execute("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='300s'")
    q.execute("SELECT pg_try_advisory_xact_lock(%s)", (LOCK,))
    kf.require(q.fetchone()[0], "concurrent Ken French update")
    prev = previous(q)
    kf.require(prev or expected == signature, "first import needs the preview digest")
    kf.require(not prev or stamp >= prev[1], "CRSP rollback")
    stage(q, panels)
    if prev and prev[2] == signature:
        kf.require(prev[3] == files, "manifest drift")
        return dict(
            status="unchanged",
            release_id=prev[0],
            **verify_stage(q, panels, files, prev[0]),
        )
    if prev:
        q.execute(
            "SELECT observed_at <= %s FROM kenfrench.p0_vintage WHERE release_id=%s",
            (observed, prev[0]),
        )
        kf.require(q.fetchone()[0], "older concurrent download")
        q.execute(
            "SELECT panel_id,array_agg(code ORDER BY slot) FROM kenfrench.p0_field "
            "WHERE release_id=%s GROUP BY 1",
            (prev[0],),
        )
        kf.require(
            dict(q.fetchall()) == {name: p.codes for name, p in panels.items()},
            "code drift",
        )
        q.execute("""SELECT 1 FROM kenfrench.p0_latest l LEFT JOIN pg_temp.kf_stage s
                     USING (panel_id,obs_date) WHERE s.obs_date IS NULL LIMIT 1""")
        kf.require(q.fetchone() is None, "historical key deletion")
    rid = prev[0] + 1 if prev else 1
    q.execute("""CREATE TEMP TABLE kf_changes ON COMMIT DROP AS
        SELECT s.*,l.release_id IS NOT NULL AS revision FROM pg_temp.kf_stage s
        LEFT JOIN kenfrench.p0_latest l USING(panel_id,obs_date)
        WHERE l.vals IS DISTINCT FROM s.vals""")
    q.execute("""SELECT panel_id,count(*) FILTER (WHERE NOT revision),
                 count(*) FILTER(WHERE revision) FROM kf_changes GROUP BY 1""")
    changes = {p: dict(new=a, revised=b) for p, a, b in q.fetchall()}
    stats = dict(stats, vector_changes=changes, policy=POLICY)
    q.execute("SELECT sha256 FROM kenfrench.p0_archive")
    stored = {row[0] for row in q.fetchall()}
    for f, digest in files.items():
        if digest not in stored:
            q.execute(
                "INSERT INTO kenfrench.p0_archive VALUES(%s,%s,%s,%s,%s)",
                (digest, f, kf.BASE + f, observed, blobs[f]),
            )
    q.execute(
        """INSERT INTO kenfrench.p0_vintage
        (release_id,crsp_month,observed_at,manifest_sha256,manifest,quality)
        VALUES (%s,%s,%s,%s,%s,%s)""",
        (rid, stamp, observed, signature, Json(files), Json(stats)),
    )
    fields = []
    for key, p in panels.items():
        for j, (code, label) in enumerate(zip(p.codes, p.labels), 1):
            desc, ranges = defs.get(key.split(".")[0], {}).get(code, (None, None))
            fields.append((rid, key, j, p.source, code, label, desc, ranges))
    execute_values(q, "INSERT INTO kenfrench.p0_field VALUES %s", fields)
    q.execute(
        "INSERT INTO kenfrench.p0_panel SELECT panel_id,obs_date,%s,vals FROM kf_changes",
        (rid,),
    )
    changed = q.rowcount
    # The legacy table stores percentages. Preserve pre-existing mismatches on bootstrap.
    q.execute("""SELECT b.date,b.value,s.vals[4] FROM kenfrench.us_bill_monthly_return b
        LEFT JOIN pg_temp.kf_stage s ON s.panel_id='ff3.M.F' AND s.obs_date=b.date
        WHERE b.series_id='RF_1M' AND b.value IS DISTINCT FROM s.vals[4]::float8""")
    old_rf = q.fetchall()
    kf.require(
        not old_rf or (prev and all(x[2] is not None for x in old_rf)),
        "RF baseline conflict",
    )
    q.execute("""INSERT INTO kenfrench.us_bill_monthly_return AS b (series_id,date,value)
          SELECT 'RF_1M',obs_date,vals[4]::float8 FROM pg_temp.kf_stage WHERE panel_id='ff3.M.F'
          ON CONFLICT(series_id,date) DO UPDATE SET value=excluded.value,update_time=now()
          WHERE b.value IS DISTINCT FROM excluded.value""")
    rf_changed = q.rowcount
    return dict(
        status="accepted",
        release_id=rid,
        inserted_vectors=changed,
        rf_changes=rf_changed,
        revised_vectors=sum(x["revised"] for x in changes.values()),
        **verify_stage(q, panels, files, rid),
    )


def receipt(result):
    HOME.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(result, ensure_ascii=False, indent=2, default=str)
    stamp = now().strftime("%Y%m%dT%H%M%S%fZ")
    (HOME / (stamp + ".json")).write_text(payload, encoding="utf8")
    tmp = HOME / f"last-{os.getpid()}.tmp"
    tmp.write_text(payload, encoding="utf8")
    tmp.replace(HOME / "last.json")


def verify_archive(db, rid=None):
    """Read-only replay from the saved raw ZIP bytes, including earlier revisions."""
    with db.cursor() as q:
        q.execute(
            """SELECT release_id,crsp_month,manifest_sha256,manifest,quality FROM
            kenfrench.p0_vintage WHERE release_id=coalesce(%s,(SELECT max(release_id)
            FROM kenfrench.p0_vintage))""",
            (rid,),
        )
        row = q.fetchone()
        kf.require(row, "unknown release")
        rid, stamp, signature, manifest, quality = row
        q.execute(
            "SELECT filename,content FROM kenfrench.p0_archive WHERE sha256=ANY(%s)",
            (list(manifest.values()),),
        )
        blobs = {name: bytes(data) for name, data in q}
        kf.require(
            manifest_of(blobs) == (manifest, signature), "archive digest mismatch"
        )
        version, panels, defs, summary = kf.parse(blobs)
        kf.require(
            stamp == version and all(quality[x] == v for x, v in summary.items()),
            "metadata mismatch",
        )
        q.execute(
            """SELECT panel_id,slot,source_file,code,original_label,description,sic_ranges
            FROM kenfrench.p0_field WHERE release_id=%s""",
            (rid,),
        )
        meta = {
            (key, j): (source, code, label, desc, ranges)
            for key, j, source, code, label, desc, ranges in q
        }
        expected = {}
        for key, p in panels.items():
            for j, (code, label) in enumerate(zip(p.codes, p.labels), 1):
                desc, ranges = defs.get(key.split(".")[0], {}).get(code, (None, None))
                expected[key, j] = (p.source, code, label, desc, ranges)
        kf.require(expected == meta, "version dictionary mismatch")
    count = 0
    with db.cursor(name="kf_replay") as c:
        c.itersize = 2500
        c.execute(
            """SELECT panel_id,obs_date,vals::text FROM kenfrench.panel_at(%s)""",
            (rid,),
        )
        for key, t, text in c:
            values = panels[key].rows.pop(t)
            kf.require(
                text
                == "{" + ",".join("NULL" if v is None else v for v in values) + "}",
                f"replay mismatch {key} {t}",
            )
            count += 1
    kf.require(not any(p.rows for p in panels.values()), "missing version rows")
    return dict(
        status="verified",
        release_id=rid,
        crsp_month=stamp,
        manifest_sha256=signature,
        verified_vectors=count,
        verified_files=len(blobs),
        verified_fields=len(expected),
        cells=sum(x["cells"] for x in summary["panels"].values()),
    )


def run(args):
    if args.verify is not None:
        with closing(connect()) as db:
            db.set_session(readonly=True, isolation_level="REPEATABLE READ")
            return verify_archive(db, args.verify or None)
    blobs = {}
    if args.scheduled:
        with closing(connect()) as db, db.cursor() as q:
            old = previous(q)
            kf.require(old, "no approved baseline")
        probe = kf.FILES["ff3", "M"]
        blobs[probe] = kf.download(probe)
        # Check full bundle weekly even if the FF3 month did not change.
        age = (now().date() - kf.period(old[1], "M")).days
        if now().weekday() != 2 and age < 65 and kf.sha(blobs[probe]) == old[3][probe]:
            return dict(
                status="probe_current",
                release_id=old[0],
                crsp_month=old[1],
                manifest_sha256=old[2],
                age_days=age,
            )
    for name in kf.ALL:
        if name not in blobs:
            blobs[name] = kf.download(name)
    observed = now()
    parsed = kf.parse(blobs)
    stamp, panels, _, quality = parsed
    files, signature = manifest_of(blobs)
    details = dict(
        crsp_month=stamp,
        manifest_sha256=signature,
        observed_at=observed,
        age_days=(observed.date() - kf.period(stamp, "M")).days,
        fields=sum(len(p.codes) for p in panels.values()),
        **{
            key: sum(v[key] for v in quality["panels"].values())
            for key in ("cells", "valid", "missing")
        },
    )
    if not (args.apply or args.scheduled):
        return dict(status="preview", files=files, quality=quality, **details)
    with closing(connect(True)) as db, db, db.cursor() as q:
        result = ingest(q, blobs, observed, parsed, args.expect)
    return dict(**details, **result)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    modes = ap.add_mutually_exclusive_group()
    modes.add_argument("--apply", action="store_true")
    modes.add_argument("--scheduled", action="store_true")
    modes.add_argument(
        "--verify",
        nargs="?",
        const=0,
        type=int,
        help="offline database replay, optionally by release id",
    )
    ap.add_argument("--expect", help="approved first-release bundle SHA-256")
    args = ap.parse_args()
    start = now()
    try:
        result = run(args)
        if result.get("age_days", 0) >= 65:
            result["alert"] = "stale_source"
    except Exception as e:
        result = dict(status="failed", error=type(e).__name__)
        if isinstance(e, ValueError) and type(e) is ValueError:
            result["reason"] = str(e)[:200]
    result.update(started=start, finished=now(), policy=POLICY)
    receipt(result)
    print(json.dumps(result, default=str))
    return 1 if result["status"] == "failed" else 2 if "alert" in result else 0


if __name__ == "__main__":
    raise SystemExit(main())
