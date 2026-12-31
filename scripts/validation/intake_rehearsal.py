"""Rollback-only evidence on an isolated v1.5 overseas restore.

No database discovery or source downloads. Supply a connection factory for a
dedicated cluster. Never run synthetic revisions against either real database.
"""

from datetime import date, datetime, timezone, timedelta
from decimal import Decimal
from contextlib import closing
from io import BytesIO
import re
from zipfile import ZipFile, ZIP_DEFLATED

from alphahome.governance import acceptance, handover, vault
from alphahome.governance.local import TZ
from scripts.production import kenfrench_p0 as us


def _target(conn):
    if conn.autocommit:
        raise ValueError("implicit_commit")
    with conn.cursor() as q:
        q.execute("""select current_database(), current_setting('cluster_name'),
                     inet_server_addr() = '127.0.0.1'::inet, inet_server_port(),pg_is_in_recovery()""")
        if q.fetchone() != ("ah15_accept", "ah15_restore", True, 55495, False):
            raise ValueError("wrong_sandbox")
        q.execute("set local lock_timeout='3s'; set local statement_timeout='300s'")


def _revision(blobs):
    # The first FF3 month is before the start of FF5. Edit the in-memory
    # archive itself, so that the parser, raw manifest and SQL all agree.
    key = us.kf.FILES["ff3", "M"]
    output = BytesIO()
    with ZipFile(BytesIO(blobs[key])) as src, ZipFile(output, "w", ZIP_DEFLATED) as dst:
        for f in src.namelist():
            data = src.read(f)
            if f.lower().endswith(".csv"):

                def bump(m):
                    return (
                        m[1]
                        + format(
                            Decimal(m[2].decode()) + Decimal(".01"), ".2f"
                        ).encode()
                    )

                data, n = re.subn(
                    rb"(?m)^([ \t]*192607,[^\r\n]*,[ \t]*)(-?[\d.]+)", bump, data
                )
                if n != 1:
                    raise ValueError("unexpected_fixture")
            dst.writestr(f, data)
    return {**blobs, key: output.getvalue()}


def _versions(q, folder):
    q.execute("""select family,product,edition_id,accepted_at from overseas_local.edition
                 where family='fred' order by edition_id desc limit 1""")
    family, product, old, accepted = q.fetchone()
    # Deliberately create a later version without changing the old one.
    q.execute(
        """insert into overseas_local.edition
                 (edition_id,family,product,source_version,observed_at,accepted_at,run_id,raw_sha,descriptor,plan_sha)
                 overriding system value
                 select (select max(edition_id)+1 from overseas_local.edition),
                 family,product,source_version,observed_at+interval '2 days',
                 accepted_at+interval '2 days','isolated_asof_test',raw_sha,descriptor,plan_sha
                 from overseas_local.edition where edition_id=%s returning edition_id""",
        (old,),
    )
    new = q.fetchone()[0]
    q.execute("set local timezone='UTC'")
    observed = []
    for n in (0, 2):
        day = accepted.astimezone(TZ).date() + timedelta(days=n)
        parts, checks, _ = acceptance.global_groups(q, folder, day)
        if not all(checks.values()):
            raise ValueError("edition_check")
        hit = [
            row[3]
            for row in vault.unpack(folder, parts["inventory"])
            if row[:2] == [family, product]
        ]
        observed.extend(hit)
    if observed != [old, new]:
        raise ValueError("edition_as_of")
    return True


def rehearse(connect, catalog, folder):
    plan = handover.preview(catalog, "us", date.today())
    if (
        plan["gaps"]
        or len(plan["obligations"]) != 1
        or plan["obligations"][0]["role"] != "atomic_release"
    ):
        raise ValueError("ambiguous_us_writer")
    result = {"mode": "replay", "baseline": catalog["baseline"], "phase": "us"}
    with closing(connect()) as a, closing(connect()) as b:
        _target(a)
        _target(b)
        with a.cursor() as q, b.cursor() as other:
            rid, _, signature, files = us.previous(q)
            q.execute(
                "select filename,content from kenfrench.p0_archive where sha256=any(%s)",
                (list(files.values()),),
            )
            blobs = {k: bytes(v) for k, v in q}
            if (
                sorted(blobs) != sorted(catalog["us_bundle"])
                or us.manifest_of(blobs)[1] != signature
            ):
                raise ValueError("bad_archive")
            try:
                us.kf.parse(dict(list(blobs.items())[1:]))
            except ValueError as exc:
                if str(exc) != "incomplete release":
                    raise
                result["missing_rejected"] = True
            else:
                raise ValueError("incomplete_package_accepted")
            now = datetime.now(timezone.utc)
            parsed = us.kf.parse(blobs)
            same = us.ingest(q, blobs, now, parsed, signature)
            if same["status"] != "unchanged" or same["release_id"] != rid:
                raise ValueError("duplicate_publication")
            result["readback"] = same
            try:
                us.ingest(other, blobs, now, parsed, signature)
            except ValueError as exc:
                if str(exc) != "concurrent Ken French update":
                    raise
                result["concurrent_rejected"] = True
            else:
                raise ValueError("lost_exclusion")
            b.rollback()
            a.rollback()
            _target(a)
            q.execute("""select count(*) from kenfrench.us_bill_monthly_return b full join
                     (select obs_date, vals[4]::float8 as rf from kenfrench.p0_latest
                     where panel_id='ff3.M.F') s on b.date=s.obs_date
                     where (b.series_id='RF_1M' or b.series_id is null)
                     and (b.date is null or s.obs_date is null or b.value is distinct from s.rf
                     or b.date<>(date_trunc('month',b.date)+interval '1 month - 1 day')::date)""")
            if q.fetchone() != (0,):
                raise ValueError("legacy_rf_keys_or_value")
            result["rf_compatibility"] = True
            mutated = _revision(blobs)
            del parsed
            changed = us.ingest(
                q, mutated, now, us.kf.parse(mutated), us.manifest_of(mutated)[1]
            )
            if changed["rf_changes"] != 1 or changed["revised_vectors"] != 1:
                raise ValueError("revision_not_propagated")
            result["synthetic_revision"] = changed
            result["as_of"] = _versions(q, folder)
            a.rollback()
            _target(a)
            if us.previous(q)[0] != rid:
                raise ValueError("unexpected_persistent_release")
            result["original_release_after_rollback"] = rid
            a.rollback()
    return result
