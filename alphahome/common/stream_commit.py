"""Commit evidence scoped to one stream flush, never shared between pool users."""
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field


_current = ContextVar("stream_write_transactions", default=None)


@dataclass
class WriteEvidence:
    xids: list[str] = field(default_factory=list)
    failure: BaseException | None = None


@contextmanager
def track_stream_write(db):
    evidence = WriteEvidence()
    token = _current.set((db, evidence))
    try:
        yield evidence
    finally:
        _current.reset(token)


@asynccontextmanager
async def write_transaction(db, conn):
    """Capture the top-level XID on the actual writer, including COPY/UPSERT."""
    current = _current.get()
    evidence = current[1] if current is not None and current[0] is db else None
    try:
        async with conn.transaction():
            if evidence is not None:
                # An earlier transaction (e.g. table setup) must not be used as
                # proof of a later write. Reserve an entry even if the query fails.
                evidence.xids.append("")
                evidence.xids[-1] = await conn.fetchval("SELECT pg_current_xact_id()::text")
            yield conn
    except BaseException as exc:
        if evidence is not None:
            evidence.failure = exc
        raise


async def transaction_verdict(db, xids: list[str]) -> str:
    # One transaction is the atomicity boundary. A partial multi-transaction
    # flush needs reconciliation, even if the last transaction rolled back.
    if len(xids) != 1 or not xids[0]:
        return "ambiguous"
    try:
        rows = await db.fetch(
            "SELECT pg_xact_status($1::text::xid8) AS outcome", str(xids[0])
        )
        status = rows[0]["outcome"]
    except Exception:
        return "ambiguous"
    return {"committed": "committed", "aborted": "not_committed"}.get(status, "ambiguous")
