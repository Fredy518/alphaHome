"""Local-only namespaces must not enter a replica, a pending transfer or a portable dump."""

from __future__ import annotations

import os
import re
from pathlib import Path

PRIVATE = ("overseas_local", "jkp_personal")
MARK = "alphahome:laptop-only:v1"
NO_LOGICAL = ("--no-publications", "--no-subscriptions")
SHARED_DUMP = (*NO_LOGICAL, *(f"--exclude-schema={n}" for n in PRIVATE))


class TransferBlocked(RuntimeError):
    """No database URI, local path or credentials in the reason."""


def reject_legacy(q):
    # This also protects an empty namespace before it receives the first edition.
    q.execute(
        """SELECT EXISTS (SELECT FROM pg_namespace WHERE nspname=ANY(%s)
           OR obj_description(oid,'pg_namespace')=%s)
           OR EXISTS (SELECT FROM pg_event_trigger
                      WHERE evtname='alphahome_guard_private_publications')""",
        (list(PRIVATE), MARK),
    )
    if q.fetchone()[0]:
        raise TransferBlocked(
            "local-only data: legacy whole-database replication is retired"
        )


def private_schemas(q):
    q.execute(
        """SELECT nspname, obj_description(oid,'pg_namespace'),
                  current_setting('alphahome.mirror_source',true)
            FROM pg_namespace WHERE nspname=ANY(%s) OR obj_description(oid,'pg_namespace')=%s
            ORDER BY 1""",
        (list(PRIVATE), MARK),
    )
    rows = q.fetchall()
    if any(
        name not in PRIVATE or marker != MARK or source != "on"
        for name, marker, source in rows
    ):
        raise TransferBlocked("local-only namespace or endpoint marker drift")
    if rows:
        q.execute(
            """SELECT EXISTS(SELECT FROM pg_publication WHERE puballtables)
                  OR EXISTS(SELECT FROM pg_publication_tables WHERE schemaname=ANY(%s))
                  OR EXISTS(SELECT FROM pg_publication_namespace p JOIN pg_namespace n ON n.oid=p.pnnspid
                            WHERE n.nspname=ANY(%s))""",
            (list(PRIVATE), list(PRIVATE)),
        )
        if q.fetchone()[0]:
            raise TransferBlocked("logical publication covers local-only data")
    return [r[0] for r in rows]


def check_manifest(data):
    groups = [
        data.get(k, {})
        for k in (
            "tokens",
            "target_tokens",
            "digests",
            "sequences",
            "changes",
            "keys",
            "keyparts",
            "metrics",
        )
    ]
    groups.append(data.get("tracker", {}).get("keys", {}))
    for names in groups:
        for name in names:
            if name.partition(".")[0].strip('"').lower() in PRIVATE:
                raise TransferBlocked("local-only object in transfer manifest")


def check_listing(toc):
    # Read PostgreSQL's own directory, never a separately supplied toc.list.
    if not toc.strip() or not re.search(rb"(?m)^\d+;\s+\d+\s+\d+\s+", toc):
        raise TransferBlocked("archive directory unreadable")
    for line in toc.decode("utf-8", errors="replace").splitlines():
        if not line or line.startswith(";"):
            continue
        words = set(line.lower().replace('"', "").split())
        if words.intersection(PRIVATE) or re.search(
            r"^\d+;\s+\d+\s+\d+\s+(?:PUBLICATION|SUBSCRIPTION)\b", line
        ):
            raise TransferBlocked(
                "archive contains a private namespace or logical configuration"
            )


def private_folder(parent: Path, name: str):
    """Keep the companion archive out of the monthly directory and off network shares."""
    base = parent.resolve()
    path = (base / "local_only" / name).resolve()
    if (
        path.parent.parent != base
        or path.parent.name != "local_only"
        or path.name != name
    ):
        raise TransferBlocked("local archive path drift")
    if os.name == "nt":
        import ctypes

        if (
            not path.drive
            or path.drive.startswith("\\")
            or ctypes.windll.kernel32.GetDriveTypeW(path.anchor) != 3
        ):
            raise TransferBlocked("local archive requires a fixed local volume")
    return path
