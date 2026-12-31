"""Post-handover poller for additional schedules. No self-registration or promotion.

Existing specialist controllers retain their own permissions. Only the unbound
global factory branches are executed by this job. The pilot may be previewed
on the laptop; production requires the approved desktop deployment.
"""

import argparse
import asyncio
import logging
import socket
from pathlib import Path

from .collection import Runner
from .handover import index
from .local import fingerprint, now, read, save
from .operation import host_binding
from .world import FactoryAdapter

HOST = "deskpc-2110"


def verify(root, expected):
    if (
        not root.is_absolute()
        or root.drive.startswith("\\\\")
        or socket.gethostname().lower() != HOST
    ):
        raise RuntimeError("not_production_site")
    envelope = read(root / "collection-binding.json")
    if (
        not expected
        or fingerprint(envelope) != expected
        or envelope["root"] != str(root)
    ):
        raise RuntimeError("binding_mismatch")
    if not all(
        envelope.get(k) is True
        for k in ("handover_approved", "prior_cycle_verified", "single_writer")
    ):
        raise RuntimeError("handover_pending")
    if not all(
        envelope.get(k) for k in ("deployment", "handover_receipt", "recovery_point")
    ):
        raise RuntimeError("missing_handover_evidence")
    data = read(root / "intake.json")
    if (
        data.get("version") != 3
        or data["gaps"]
        or envelope["baseline"] != data["baseline"]
    ):
        raise RuntimeError("inventory_not_ready")
    index(data)
    actual = host_binding(Path(__file__).resolve().parents[2], scope="collection")
    if actual != envelope["identity"]:
        raise RuntimeError("identity_changed")
    return data, envelope


async def poll(root, expected):
    from ..common.config_manager import get_database_url
    from ..common.run_models import target_fingerprint
    from ..common.task_system import UnifiedTaskFactory as factory
    from ..fetchers.tasks import discover_tasks

    data, binding = verify(root, expected)
    url = get_database_url()
    if not url or target_fingerprint(url) != binding["identity"]["role"]:
        raise RuntimeError("target_changed")
    discover_tasks()
    await factory.initialize(db_url=url)
    try:
        db = factory.get_db_manager()
        row = await db.fetch("""select current_database(),inet_server_addr()=inet_client_addr(),
            pg_is_in_recovery(),(select system_identifier::text from pg_control_system()),
            (select oid from pg_class where oid='tushare.fund_nav'::regclass)""")
        if len(row) != 1 or fingerprint(tuple(row[0])) != binding["identity"]["db"]:
            raise RuntimeError("connection_changed")
        runner = Runner(data, root, binding["deployment"], mode="production")
        result = await runner.poll(FactoryAdapter(factory, db))
        save(root / "polls" / (now().strftime("%Y%m%dT%H%M%S%f") + ".json"), result)
        save(root / "last-poll.json", result)
        return 0 if result["ok"] else 2
    finally:
        await factory.shutdown()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state", type=Path, required=True)
    p.add_argument("--expect", required=True)
    p.add_argument("--preflight", action="store_true")
    a = p.parse_args(argv)
    logging.disable(logging.CRITICAL)
    if a.preflight:
        verify(a.state, a.expect)
        return 0
    return asyncio.run(poll(a.state, a.expect))


if __name__ == "__main__":
    raise SystemExit(main())
