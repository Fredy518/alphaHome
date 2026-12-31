"""Reproducible P2 probes, also used by the independent morning audit."""

from __future__ import annotations
from datetime import timedelta
from pathlib import Path
from decimal import Decimal
import uuid
from . import verification as v
from .local import snapshot, save, now, fingerprint
from .planning import configuration, validate, selection
from .vault import pack, publish, load_release, unpack


class CursorReader:
    def __init__(self, q):
        self.q = q

    def fetch_sync(self, statement, args):
        self.q.execute(statement, args)
        cols = [c.name for c in self.q.description]
        return [dict(zip(cols, row)) for row in self.q]


def revision_case(q):
    """Use the production PIT selector and independent source subtraction."""
    from alphahome.pit.calculators.financial_indicators_calculator import (
        FinancialIndicatorsCalculator,
    )

    calc = object.__new__(FinancialIndicatorsCalculator)
    calc.db_manager = CursorReader(q)
    result = {}
    for when, expected in [("20231212", "117227124.27"), ("20231213", "117189126.53")]:
        df = calc._fetch_pit_data_batch(
            when, ["600853.SH"], target_data_sources=["report"]
        )
        selected = df[df.end_date.astype(str) == "2023-09-30"]
        if len(selected) != 1:
            raise ValueError("restatement_case_missing")
        q.execute(
            """select distinct on(end_date) end_date,n_income_attr_p from tushare.fina_income
            where ts_code='600853.SH' and report_type=1 and end_date in ('20230630','20230930')
            and greatest(ann_date,f_ann_date)<=%s order by end_date,greatest(ann_date,f_ann_date) desc""",
            (when,),
        )
        rows = q.fetchall()
        if len(rows) != 2:
            raise ValueError("missing_input")
        original = v.single(
            q,
            """select n_income_attr_p from pit.pit_income_quarterly
           where ts_code='600853.SH' and end_date='20230930' and ann_date='20231031' and data_source='report'""",
        )
        source = rows[1][1] - rows[0][1]
        effective = Decimal(str(selected.n_income_attr_p.iloc[0]))
        result[when] = dict(
            original=original,
            effective=effective,
            source=source,
            ok=original == Decimal("117227124.27")
            and source == effective == Decimal(expected),
        )
    return result


def macro(q, root, day):
    q.execute(
        """select country,max(date) from akshare.macro_bond_rate
        where date<=%s and country in ('CN','US') group by 1""",
        (day,),
    )
    ends = dict(q.fetchall())
    q.execute(
        """select date from akshare.macro_bond_rate where date<=%s
         and country in ('CN','US') and term in ('2y','10y') and yield is not null
         group by date having count(distinct (country,term))=4 order by 1 desc limit 1""",
        (day,),
    )
    row = q.fetchone()
    if not row:
        return {}, dict(common_period=False), dict(ends=ends)
    common = row[0]
    c, k, r = v.read_product(q, "rates", common)
    rates = {
        (a, b): value
        for a, b, _, value in r
        if b in ("2y", "10y") and a in ("CN", "US")
    }
    valid = (
        len(rates) == 4
        and v.finite(r)
        and all(value is not None for value in rates.values())
    )
    return (
        {"rates": pack(root, c, k, r)},
        dict(both_markets=valid, period_within_week=common >= day - timedelta(days=7)),
        dict(
            common_day=common,
            ends=ends,
            cn_us_10y_pp=(rates["CN", "10y"] - rates["US", "10y"]) if valid else None,
            scope="most_recent_common_observation_not_publication",
        ),
    )


def overseas(q, root, day):
    q.execute(
        """select release_id,crsp_month,observed_at,accepted_at,manifest_sha256
              from kenfrench.p0_vintage
              where accepted_at < ((%s::date+1)::timestamp at time zone 'Asia/Shanghai')
              order by accepted_at desc,release_id desc limit 2""",
        (day,),
    )
    hist = q.fetchall()
    if not hist:
        return {}, dict(available=False), dict()
    key = hist[0][0]
    parts = {
        "french": pack(
            root,
            [
                "release_id",
                "crsp_month",
                "observed_at",
                "accepted_at",
                "manifest_sha256",
            ],
            ["release_id"],
            hist,
        )
    }
    checks = {"time_order": all(r[2] <= r[3] and r[4] for r in hist)}
    return (
        parts,
        checks,
        dict(
            latest=key, scope="observed_manifest_history", oldest_in_sample=hist[-1][0]
        ),
    )


def global_groups(q, root, day):
    # Filter editions before ranking. The live inventory view already dropped
    # superseded editions and cannot reconstruct a prior day's membership.
    q.execute(
        """select distinct on (family,product)
                   family,product,source_version,edition_id,observed_at,accepted_at,raw_sha
           from overseas_local.edition
           where accepted_at < ((%s::date+1)::timestamp at time zone 'Asia/Shanghai')
           order by family,product,edition_id desc""",
        (day,),
    )
    rows = q.fetchall()
    families = sorted(set(r[0] for r in rows))
    parts = {
        "inventory": pack(
            root,
            [
                "family",
                "product",
                "source_version",
                "edition_id",
                "observed_at",
                "accepted_at",
                "raw_sha",
            ],
            ["family", "product", "edition_id"],
            rows,
        )
    }
    return (
        parts,
        dict(
            has_fred="fred" in families,
            no_jkp="jkp" not in families,
            observed=bool(rows) and all(r[4] and r[5] and r[4] <= r[5] for r in rows),
        ),
        dict(
            families=families,
            scope="local_edition_metadata_only",
            jkp="restricted_not_exported",
        ),
    )


def release_sql(q, root, group, release, product):
    """Read an immutable projection through an AlphaDB session without changing any relation."""
    from psycopg2 import sql
    from .local import canonical

    d = configuration()[0]["products"][product]
    part = load_release(root, group, release=release)["products"][product]
    if not set(d["fields"]) <= set(part["columns"]):
        raise ValueError("projection_changed")
    rows = unpack(root, part)
    query = sql.SQL(
        "select {} from jsonb_populate_recordset(null::{},%s::jsonb)"
    ).format(
        sql.SQL(",").join(map(sql.Identifier, d["fields"])),
        sql.Identifier(*d["table"].split(".")),
    )
    q.execute(query, (canonical([dict(zip(part["columns"], r)) for r in rows]),))
    return q.fetchall()


def summary_task(q, root, day, name):
    cfg, _ = configuration()
    d = cfg["products"][name]
    date_col, predicate = selection(d)
    tbl = d["table"]
    last = v.single(
        q, f"select max({date_col}) from {tbl} where {date_col}<=%s{predicate}", (day,)
    )
    if last is None:
        return {}, dict(seen=False), {}
    parts, checks = v.collect(q, root, [(name, last, None)])
    checks["period_limit"] = (day - last).days <= {
        "cpi": 62,
        "dr007": 10,
        "usbill": 100,
        "holder": 15,
        "calendar": 0,
    }[name]
    return parts, checks, dict(last=last, scope="latest_observation_only")


def quality_dependencies(summary):
    blocked = {}
    for item in summary["hard_check_ids"]:
        if item.startswith(
            (
                "financial.",
                "fcf.",
                "nan.pit.",
                "nan.tushare.fina",
                "nan.features.stock_fcf",
            )
        ):
            names = ["financial", "pg"]
        elif item.startswith(
            (
                "scope.",
                "blocktrade.",
                "nan.features.",
                "watermark.stock_blocktrade",
                "watermark.tinysoft_scope_input",
            )
        ):
            names = ["crosscheck"]
        elif item.startswith(("daily.", "nan.rawdata.", "watermark.stock_daily")):
            names = ["equity", "crosscheck"]
        else:
            names = ["*"]
        for group in names:
            blocked.setdefault(group, []).append(item)
    return blocked


def factor_cutoff(day, scheduled_on=None):
    from alphahome.factors.date_policy import FactorDatePolicy

    # A market holiday can be a P/G Friday. For historical replays use
    # only data through the supplied date, never a later Friday.
    return FactorDatePolicy().automatic_cutoff(scheduled_on or day + timedelta(days=1))


def intake_check(q, root, name, cutoff, scheduled_on):
    """Keep a failed intake from being promoted by a later count-only check."""
    from .local import read
    from .vault import get
    from .nav import stored

    key = {"etf": "quotes", "shares": "shares", "nav": "nav"}[name]
    folder = Path(root) / "attempts" / str(scheduled_on)
    receipts = [
        read(p)
        for action in ("early", "repair")
        for p in folder.glob(action + "_*/receipt.json")
    ]
    if not receipts:
        return False, "no_intake"
    event = max(receipts, key=lambda r: r["started"])
    if event.get("cutoff") != str(cutoff) or event.get("state") not in (
        "completed",
        "partial",
    ):
        return False, "incomplete_intake"
    part = event.get("results", {}).get(key, {})
    if part.get("error") == "existing_nav_differs" and name == "nav":
        storage = Path(root) / "intake" / "nav"
        plan = get(storage, part["plan"])
        if plan["day"] != str(cutoff):
            return False, "wrong_nav_day"
        source = get(storage, plan["pass_a"])
        current = stored(q, cutoff)
        if not all(
            code in current and fingerprint(current[code]) == fingerprint(row)
            for code, row in source.items()
        ):
            return False, "existing_nav_differs"
        return True, "source_reconciled"
    if part.get("state") not in ("verified", "no_new_keys"):
        return False, "intake_not_verified"
    return True, "verified"


def evaluate(
    root,
    day,
    *,
    include_scope=True,
    groups=None,
    source="manual",
    quality=None,
    scheduled_on=None,
):
    """Run field-level verification without launching jobs, refreshing tables or contacting vendors."""
    if day > now().date():
        raise ValueError("future_cutoff")
    if (Path(root) / "binding.json").exists() and source not in ("report", "settle"):
        raise ValueError("audit_requires_separate_state")
    cfg, reg = configuration()
    validate(cfg, reg)
    run_id = "probe_" + uuid.uuid4().hex
    run = Path(root) / "runs" / run_id
    vault = Path(root) / "vault"
    friday = factor_cutoff(day, scheduled_on)
    if scheduled_on is not None and (
        scheduled_on > now().date() or scheduled_on <= day
    ):
        raise ValueError("unexpected_schedule_day")
    tests = {
        "equity": v.verify_equity,
        "index": v.verify_index,
        "etf": v.verify_etf,
        "financial": v.verify_financial,
        "pg": v.verify_pg,
        "rates": macro,
        "french": overseas,
        "global": global_groups,
    }
    if include_scope:
        tests["crosscheck"] = v.verify_scope
    for name in ["nav", "shares"]:
        tests[name] = lambda q, root, d, key=name: v.verify_fund(q, root, d, key)
    for name in ["cpi", "dr007", "usbill", "holder", "calendar"]:
        tests[name] = lambda q, root, d, key=name: summary_task(q, root, d, key)
    requested = list(tests) if groups is None else list(groups)
    if (
        not requested
        or set(requested) - tests.keys()
        or len(set(requested)) != len(requested)
    ):
        raise ValueError("unexpected_audit_scope")
    results = {}
    blockers = quality_dependencies(quality) if quality is not None else {}
    report = dict(
        scope="local_query_evidence_only",
        origin=source,
        started=now(),
        cutoff=day,
        run=run_id,
        definition=fingerprint([cfg, reg]),
        results=results,
        status="running",
    )
    save(run / "report.json", report)
    for name in requested:
        cutoff = friday if name == "pg" else day
        try:
            observed = now()
            with snapshot(timeout=120) as q:
                parts, checks, details = tests[name](q, vault, cutoff)
                if scheduled_on and name in ("etf", "nav", "shares"):
                    checks["source_intake"], details["source_intake"] = intake_check(
                        q, root, name, cutoff, scheduled_on
                    )
                if name == "equity":
                    from .exceptions import check_halts

                    audit, details["halts"] = check_halts(q, root, cutoff)
                    checks.update(audit)
                if name == "financial":
                    case = revision_case(q)
                    checks["event_replay"] = all(r["ok"] for r in case.values())
                    details["case"] = case
            for reason in blockers.get(name, []) + blockers.get("*", []):
                checks["quality." + reason] = False
            for dep in {"crosscheck": ["equity"], "pg": ["financial"]}.get(name, []):
                if dep not in results or results[dep]["status"] not in (
                    "published",
                    "unchanged",
                ):
                    checks["depends_on." + dep] = False
            inputs = {k: fingerprint(val) for k, val in parts.items()}
            if name == "pg":
                inputs["p_link"] = fingerprint(details)
            data = dict(
                checks=checks, details=details, observed_at=observed, products=parts
            )
            save(run / (name + ".json"), data)
            release = publish(
                vault,
                name,
                cutoff,
                parts,
                checks,
                run_id=run_id,
                inputs=inputs,
                formula="projection-v1:" + report["definition"],
                asof=observed,
            )
            if release["status"] == "blocked":
                try:
                    prior = load_release(vault, name)
                    if prior["period"] <= str(cutoff):
                        release.update(
                            last_verified=prior["period"], last_version=prior["version"]
                        )
                except FileNotFoundError:
                    pass
            results[name] = dict(
                **release, counts={k: t["rows"] for k, t in parts.items()}
            )
        except Exception as exc:
            import traceback

            results[name] = dict(
                status="error",
                error=type(exc).__name__,
                period=str(cutoff),
                location=[
                    (Path(s.filename).name, s.lineno)
                    for s in traceback.extract_tb(exc.__traceback__)[-3:]
                ],
            )
        save(run / "report.json", report)
    report.update(
        status=(
            "passed"
            if all(r["status"] in ("published", "unchanged") for r in results.values())
            else "partial"
        ),
        finished=now(),
    )
    save(run / "report.json", report)
    return report
