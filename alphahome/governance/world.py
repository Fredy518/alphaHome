"""Incremental source adapter. No new credentials, table migrations or scheduling."""

from datetime import timedelta

from .local import fingerprint
from .planning import identifiers

SPLIT = "massive_stock_us_split"
ISSUER = "issuer_global_index_valuation_monthly"
HK = "tushare_hk_basic"
QUARTER = {"GDPC1", "CLVMNACSCAB1GQDE", "JPNRGDPEXP"}
MONTH = {
    "PAYEMS",
    "UNRATE",
    "CPIAUCSL",
    "CPILFESL",
    "PCEPI",
    "PCEPILFE",
    "IRLTLT01DEM156N",
    "IRLTLT01JPM156N",
}


def query(job):
    """Only registry identifiers. The entire latest cross-section is read back."""
    table = ".".join('"' + identifiers(c) + '"' for c in job["target"].split("."))
    if job["task"] == HK:
        return f"""SELECT '' AS symbol, max(update_time)::date AS last,
            count(*) AS n FROM {table}"""
    column = '"' + identifiers(job["date_column"]) + '"'
    if job["series"]:
        return f"""SELECT series_id AS symbol, max({column}) AS last, count(*) AS n
                   FROM {table} GROUP BY series_id ORDER BY series_id"""
    return f"""SELECT '' AS symbol, max({column}) AS last,count(*) AS n FROM {table}
               WHERE {column}=(SELECT max({column}) FROM {table})"""


def snapshot(rows):
    return {r["symbol"]: (r["last"], r["n"]) for r in rows if r["last"]}


def window(job, end):
    """Daily panels must cover every completed session, not just the maximum."""
    clock = job["schedule"]["clock"]
    if clock not in ("xnys", "ny_midnight", "utc_day") or job["task"] == SPLIT:
        return None
    start = end - timedelta(days=13)
    if clock == "utc_day":
        days = [start + timedelta(days=d) for d in range(14)]
    else:
        from ..fetchers.sources.massive.massive_task import MassiveTask

        days = MassiveTask.sessions(start, end)
        if not days or days[-1] != end:
            raise ValueError("calendar_end_drift")
    table = ".".join(identifiers(t) for t in job["target"].split("."))
    col = identifiers(job["date_column"])
    symbol = "series_id" if job["series"] else "''::text"
    sql = f"""SELECT {symbol} AS symbol,{col} AS day,count(*) AS n FROM {table}
            WHERE {col} BETWEEN $1 AND $2 GROUP BY 1,2"""
    return sql, days


def gaps(job, days, rows):
    minimum = 1000 if job["task"].startswith("massive_") else 1
    seen = {(s, d) for s, d, n in rows if n >= minimum}
    return [
        (symbol, d)
        for symbol in job["series"] or [""]
        for d in days
        if (symbol, d) not in seen
    ]


def limit(job, symbol):
    if job["task"] == "fred_global_economic_indicators":
        if symbol in QUARTER:
            return 210
        if symbol in MONTH:
            return 100
    if job["task"] == "fred_macro_fed_balance":
        return 17
    if job["task"] == "akshare_macro_usa_cpi":
        return 80
    return job["schedule"]["lag"]


def inspect(job, end, after, before=None):
    name = job["task"]
    expected = set(job["series"] or [""])
    missing = expected - after.keys()
    issues = []
    for symbol in sorted(expected.intersection(after)):
        last, count = after[symbol]
        if last > end:
            issues.append([symbol, "future", str(last)])
        elif name != SPLIT and end - last > timedelta(days=limit(job, symbol)):
            issues.append([symbol, "late", str(last)])
        elif count < 1 or (
            name.startswith("massive_") and name != SPLIT and count < 1000
        ):
            issues.append([symbol, "thin", str(count)])
        if before and symbol in before:
            old, size = before[symbol]
            if last < old or (name != SPLIT and count < size * 0.9):
                issues.append([symbol, "regression", str(old)])
    unexpected = set(after) - expected
    issues.extend([s, "unregistered", ""] for s in sorted(unexpected))
    return {
        "missing": sorted(missing),
        "stale": issues,
        "latest": {k: str(v[0]) for k, v in sorted(after.items())},
    }


def assess_result(job, end, result, before, after):
    """A terminal status alone cannot certify completeness or a partial commit."""
    status = result.get("status")
    rows = result.get("rows", 0)
    if type(rows) is not int or rows < 0:
        return {"status": "unknown", "error": "invalid_row_count"}
    bad = any(
        result.get(k)
        for k in ("failed_batches", "runtime_failed_batches", "review_count")
    )
    if (
        bad
        or result.get("validation") is False
        or status not in ("success", "expected_no_data")
    ):
        return {
            "status": "committed_pending" if rows or after != before else "failed",
            "rows": rows,
            "error": "incomplete_batch",
        }
    empty = status == "expected_no_data" and bool(result.get("reason")) and rows == 0
    verified_export = (
        job["task"] == "msci_global_equity_net_return"
        and result.get("reason") == "msci_verified_unchanged"
        and result.get("delivery_digest")
    )
    if not rows and not (empty and (job["task"] in (SPLIT, ISSUER) or verified_export)):
        return {"status": "failed", "error": "uncertified_empty", "rows": 0}
    audit = inspect(job, end, after, before)
    if audit["missing"] or audit["stale"]:
        return dict(status="failed", error="readback", rows=rows, **audit)
    # A successful poll establishes coverage, never a new publication version.
    return dict(
        status="unchanged" if empty else "verified",
        checked=True,
        proof=fingerprint([job["id"], end, rows, before, after]),
        rows=rows,
        **audit,
    )


class FactoryAdapter:
    """Use only a pre-bound factory. Never invoke a credential fallback."""

    def __init__(self, factory, database):
        self.factory = factory
        self.db = database

    async def __call__(self, job, business_day):
        from ..common.constants import UpdateTypes

        if (
            not job.get("schedule")
            or self.factory.get_db_manager() is not self.db
            or self.db is None
        ):
            raise ValueError("unbound_factory")
        sql = query(job)
        try:
            before = snapshot(await self.db.fetch(sql))
            if not before:
                return {"status": "blocked", "error": "requires_bootstrap"}
            recent = window(job, business_day)
            params = {"update_type": UpdateTypes.SMART, "smart_cutoff": business_day}
            if recent and job["phase"] == "world_us":
                cmd, days = recent
                missing = gaps(
                    job, days, await self.db.fetch(cmd, days[0], business_day)
                )
                # SMART bases its window on MAX(date). For an interior gap
                # request only the bounded missing window and its following days.
                if missing and missing[0][1] < before[""][0]:
                    params.update(
                        update_type=UpdateTypes.MANUAL,
                        start_date=missing[0][1].strftime("%Y%m%d"),
                        end_date=business_day.strftime("%Y%m%d"),
                    )
            task = await self.factory.create_task_instance(job["task"], **params)
            if (
                task.name != job["task"]
                or task.get_full_table_name().replace('"', "") != job["target"]
                or task.smart_cutoff != business_day
                or task.db is not self.db
            ):
                return {"status": "blocked", "error": "adapter_drift"}
            if (
                job["task"].startswith("massive_")
                and task.latest_complete_session() != business_day
            ):
                return {"status": "blocked", "error": "session_mismatch"}
            if job["task"] == ISSUER:
                from ..fetchers.tasks.macro.issuer_valuation_monthly import cutoff

                if cutoff() != business_day:
                    return {"status": "blocked", "error": "issuer_month_mismatch"}
        except Exception as e:  # noqa: BLE001 - preflight failure, no vendor or DSN text
            return {"status": "failed", "error": type(e).__name__}
        result = await task.execute()
        denial = getattr(task, "access_denied_status", None)
        if denial in (401, 403):
            # Quarantine this obligation only. An approval requires a new
            # verified binding, never a rotating IP or automatic fallback.
            return {
                "status": "blocked",
                "error": "provider_denied",
                "http_status": denial,
                "rows": result.get("rows", 0),
            }
        after = snapshot(await self.db.fetch(sql))
        if getattr(task, "delivery_digest", None):
            result = dict(result, delivery_digest=task.delivery_digest)
        receipt = assess_result(job, business_day, result, before, after)
        if receipt.get("checked") and result.get("delivery_digest"):
            receipt["proof"] = fingerprint(
                [receipt["proof"], result["delivery_digest"]]
            )
            receipt["delivery_digest"] = result["delivery_digest"]
        if recent and receipt.get("checked"):
            cmd, days = recent
            missing = gaps(job, days, await self.db.fetch(cmd, days[0], business_day))
            if missing:
                return {
                    "status": "failed",
                    "error": "incomplete_window",
                    "rows": receipt["rows"],
                    "missing": [[symbol, str(day)] for symbol, day in missing],
                }
        return receipt
