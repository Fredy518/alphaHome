"""Keyed immutable observations. Candidates and verified releases never share a pointer.

An observation is a projection of a consistent local snapshot. It does not
retroactively establish a system receipt date or mutate the source tables.
"""

from __future__ import annotations
from pathlib import Path
from contextlib import contextmanager
from datetime import date, datetime
import gzip
import hashlib
import os
import tempfile
import json
from .local import canonical, fingerprint, save, read, now
from .planning import identifiers


def _blob(root, key):
    if len(key) != 64 or set(key) - set("abcdef0123456789"):
        raise ValueError("invalid_digest")
    return root / "chunks" / key[:2] / (key + ".gz")


def put(root, data):
    raw = canonical(data).encode()
    key = hashlib.sha256(raw).hexdigest()
    dst = _blob(root, key)
    dst.parent.mkdir(exist_ok=True, parents=True)
    if not dst.exists():
        fd, temp = tempfile.mkstemp(dir=dst.parent, prefix=".building-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(gzip.compress(raw, compresslevel=4, mtime=0))
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp, dst)
        finally:
            Path(temp).unlink(missing_ok=True)
    if gzip.decompress(dst.read_bytes()) != raw:
        raise ValueError("archive_verification_failed")
    return key


def get(root, key):
    raw = gzip.decompress(_blob(root, key).read_bytes())
    if hashlib.sha256(raw).hexdigest() != key:
        raise ValueError("damaged_archive")
    return json.loads(raw)


def pack(root, columns, keys, rows):
    if not keys or not set(keys) <= set(columns) or len(set(columns)) != len(columns):
        raise ValueError("identity_required")
    positions = [columns.index(k) for k in keys]
    groups = {}
    seen = set()
    for row in rows:
        if len(row) != len(columns):
            raise ValueError("row_width")
        identity = tuple(row[i] for i in positions)
        if None in identity or identity in seen:
            raise ValueError("null_or_duplicate_key")
        seen.add(identity)
        groups.setdefault(fingerprint(identity)[:1], []).append(tuple(row))
    blocks = {}
    for key, values in sorted(groups.items()):
        values.sort(key=lambda x: tuple(x[i] for i in positions))
        blocks[key] = put(root, values)
    return dict(columns=list(columns), keys=list(keys), rows=len(seen), blocks=blocks)


def unpack(root, product):
    rows = []
    for key in sorted(product["blocks"]):
        rows.extend(get(root, product["blocks"][key]))
    if len(rows) != product["rows"]:
        raise ValueError("archived_count_mismatch")
    return rows


@contextmanager
def exclusive(root):
    root.mkdir(exist_ok=True, parents=True)
    with (root / "writer.lock").open("a+b") as f:
        f.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            f.seek(0)
            if os.name == "nt":
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(f, fcntl.LOCK_UN)


def load_release(root, group, *, business_date=None, release=None):
    base = Path(root) / "released" / identifiers(group)
    state = read(base / "history.json")
    if release is None:
        if business_date:
            stamp = date.fromisoformat(str(business_date)).isoformat()
            release = state["by_date"].get(stamp)
            if not release:
                raise LookupError("requested_period_not_published")
        else:
            release = state["latest"]
    # A crash can leave a fully written blob without a completed ledger update.
    # An explicit hash may select an earlier published release, never a staged one.
    period = next(
        (
            entry["period"]
            for entry in state["versions"]
            if entry["release"] == release and "rollback_from" not in entry
        ),
        None,
    )
    if not period:
        raise LookupError("release_not_published")
    item = get(Path(root), release)
    if (
        item["period"] != period
        or not item["checks"]
        or not all(check is True for check in item["checks"].values())
    ):
        raise ValueError("release_not_verified")
    content = {k: item[k] for k in ("group", "period", "products", "inputs", "formula")}
    if item["version"] != fingerprint(content):
        raise ValueError("version_mismatch")
    if item["group"] != group or (
        business_date and item["period"] != str(business_date)
    ):
        raise ValueError("wrong_scope")
    for part in item["products"].values():
        unpack(Path(root), part)
    return item


def publish(
    root, group, period, products, checks, *, run_id, inputs, formula, asof=None
):
    """Switch one complete dependency group. Never promote a failed/empty attempt."""
    root = Path(root)
    base = root / "released" / identifiers(group)
    identifiers(run_id)
    day = date.fromisoformat(str(period)).isoformat()
    observed = asof or now()
    if (
        not isinstance(observed, datetime)
        or observed.tzinfo is None
        or day > observed.date().isoformat()
    ):
        raise ValueError("invalid_observation_time")
    if (
        not checks
        or not all(x is True for x in checks.values())
        or not products
        or any(v["rows"] < 1 for v in products.values())
    ):
        return dict(
            group=group,
            period=day,
            status="blocked",
            failed=[k for k, v in checks.items() if v is not True],
        )
    if not inputs or not formula:
        raise ValueError("unbound_release")
    if observed > now():
        raise ValueError("future_observation")
    payload = dict(
        group=group, period=day, products=products, inputs=inputs, formula=formula
    )
    version = fingerprint(payload)
    with exclusive(base):
        ledger = base / "history.json"
        h = read(ledger) if ledger.exists() else {"by_date": {}, "versions": []}
        old = h["by_date"].get(day)
        prev = (
            load_release(root, group, business_date=day, release=old) if old else None
        )
        if prev and prev["version"] == version:
            return dict(
                group=group,
                period=day,
                status="unchanged",
                release=old,
                version=version,
            )
        if prev and datetime.fromisoformat(prev["observed_at"]) >= observed:
            raise ValueError("out_of_order_observation")
        for part in products.values():
            unpack(root, part)
        record = dict(
            **payload,
            version=version,
            observed_at=observed.isoformat(),
            run=run_id,
            verified_at=now().isoformat(),
            prior=old,
            checks=checks,
        )
        key = put(root, record)
        h["by_date"][day] = key
        h["latest"] = h["by_date"][max(h["by_date"])]
        h["versions"].append(
            dict(
                period=day,
                release=key,
                version=version,
                run=run_id,
                at=record["verified_at"],
            )
        )
        save(ledger, h)
        return dict(
            group=group, period=day, status="published", release=key, version=version
        )


def restore_pointer(root, group, *, expected, previous):
    # Rollback the governance pointer, never a destructive undo of raw source history.
    root = Path(root)
    base = root / "released" / identifiers(group)
    with exclusive(base):
        h = read(base / "history.json")
        current = load_release(root, group, release=expected)
        day = current["period"]
        if (
            not previous
            or current["prior"] != previous
            or h["by_date"].get(day) != expected
        ):
            raise ValueError("rollback_scope_changed")
        load_release(root, group, business_date=day, release=previous)
        h["by_date"][day] = previous
        h["latest"] = h["by_date"][max(h["by_date"])]
        h["versions"].append(
            dict(
                period=day,
                release=previous,
                rollback_from=expected,
                at=now().isoformat(),
            )
        )
        save(base / "history.json", h)
