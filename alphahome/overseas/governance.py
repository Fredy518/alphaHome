"""Coverage ledger for existing overseas sources. Does not reclassify vendor rows."""

from contextlib import closing

from psycopg2 import sql
from psycopg2.extras import Json

from .sources import save, now
from .warehouse import connect, protect, signature, check

FAMILY = {
    "fred": "US economic series and rates; prefer direct series for monitoring, vintages for historical macro",
    "cboe": "Official risk index where available; FRED VIX as cross-check",
    "cftc": "Positions: report date is not availability date",
    "msci": "Net return index; preserve currency and withholding basis",
    "nyu": "Annual cross-asset references only",
    "yahoo": "ETF adjusted prices and price/total-return index references; do not mix",
    "phillyfed": "Release and revision events; prefer for US publication-time research",
    "massive": "US stocks and splits; ticker identity and adjustment basis required",
    "tushare": "Hong Kong securities and global index quotes",
    "wind": "Licensed observations, not public research data",
    "ishares": "Fund NAV, benchmark or holdings proxies; no historical member inference",
    "akshare": "Policy and inflation observations; preserve source event dates",
    "ecb": "FX fixing; check quote direction",
    "bis": "Policy rates across countries",
    "bundesbank": "Germany benchmark yields",
    "mofjp": "Japan government bond curve",
    "federalreserve": "Federal Reserve H.4.1 weekly, use actual release day",
    "coinbase": "Venue-specific BTC prices, first receipt separate",
    "kraken": "Venue-specific BTC prices, cross-check only",
    "calendars": "Exchange sessions, UTC and local dates; future schedules permitted",
    "kenfrench": "US P0 research panel and RF; use source vintage",
}
ALLOW = {
    "akshare": {
        "macro_boj_rate",
        "macro_ecb_rate",
        "macro_core_pce",
        "macro_fed_decision",
    },
    "wind": {"global_asset_history", "global_edb_benchmarks", "macro_global_daily"},
    "tushare": {"hk_daily", "hk_basic", "index_global"},
    "kenfrench": {"us_bill_monthly_return", "p0_panel"},
}

DDL = """
CREATE TABLE IF NOT EXISTS overseas_local.legacy_scan(
 scan_time timestamptz NOT NULL, object_name text NOT NULL, key_fields text[],
 time_field text, first_period date, last_period date, nrows bigint NOT NULL, null_periods bigint NOT NULL,
 key_protected boolean NOT NULL, last_write timestamp, policy text NOT NULL, flags jsonb NOT NULL,
 PRIMARY KEY(scan_time,object_name));
CREATE OR REPLACE VIEW overseas_local.legacy_current AS
 SELECT DISTINCT ON(object_name) * FROM overseas_local.legacy_scan ORDER BY object_name,scan_time DESC;
CREATE OR REPLACE VIEW overseas_local.source_coverage AS
 SELECT object_name AS origin,'legacy' AS dataset,first_period AS first_date,last_period AS last_date,
        nrows AS rows,scan_time AS checked_or_accepted,policy AS basis FROM overseas_local.legacy_current
 UNION ALL
 SELECT family,product,min(first_date),max(last_date),sum(rows)::bigint,max(accepted_at),
        'versioned; inspect section, frequency and measure' FROM overseas_local.inventory
 GROUP BY family,product;
CREATE OR REPLACE VIEW overseas_local.fred_current AS
 SELECT DISTINCT ON(frequency,section) frequency,section AS vintage,edition_id,observed_at,accepted_at
 FROM overseas_local.inventory WHERE family='fred' ORDER BY frequency,section,edition_id DESC;
CREATE OR REPLACE VIEW overseas_local.quality_notes AS
 SELECT e.family,e.product,e.edition_id,s.section,e.descriptor->'warnings' AS warnings,
        e.descriptor->'excluded_from_serving' AS exclusions,s.properties->'quarantine' AS quarantine
 FROM overseas_local.latest e JOIN overseas_local.section s USING(edition_id)
 WHERE e.descriptor?'excluded_from_serving'
 OR coalesce(jsonb_array_length(e.descriptor->'warnings'),0)>0
 OR coalesce(jsonb_array_length(s.properties->'quarantine'),0)>0;
CREATE OR REPLACE VIEW overseas_local.osap_signals AS
 SELECT edition_id,source_version,payload->>'acronym' AS acronym,payload->>'cat_signal' AS category,
        payload->>'signal_rep_quality' AS replication,payload AS details
 FROM overseas_local.records WHERE family='macro' AND product='signals';
CREATE OR REPLACE VIEW overseas_local.market_reference AS
 SELECT product,section,period_end,code,source_value,return_decimal,measure,observed_at,edition_id
 FROM overseas_local.series WHERE family='macro' AND code<>'rp_div';
REVOKE ALL ON TABLE overseas_local.legacy_scan FROM PUBLIC;
"""


def inspect(q):
    q.execute(
        """SELECT nspname,c.relname,array_agg(a.attname ORDER BY a.attnum),
           (SELECT array_agg(b.attname ORDER BY k.pos) FROM pg_index i CROSS JOIN LATERAL
            unnest(i.indkey) WITH ORDINALITY k(num,pos) JOIN pg_attribute b
            ON b.attrelid=i.indrelid AND b.attnum=k.num WHERE i.indrelid=c.oid
            AND i.indisprimary AND i.indisvalid)
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
        WHERE n.nspname=ANY(%s) AND c.relkind IN ('r','p') GROUP BY n.nspname,c.oid ORDER BY 1,2""",
        (list(FAMILY),),
    )
    entries = q.fetchall()
    for schema, name, cols, pk in entries:
        if schema in ALLOW and name not in ALLOW[schema]:
            continue
        key = next(
            (
                x
                for x in (
                    "trade_date",
                    "snapshot_date",
                    "execution_date",
                    "date",
                    "obs_date",
                    "list_date",
                )
                if x in cols
            ),
            None,
        )
        col = sql.Identifier(key) if key else sql.SQL("NULL::date")
        written = (
            sql.SQL("max(update_time)")
            if "update_time" in cols
            else sql.SQL("NULL::timestamp")
        )
        q.execute(
            sql.SQL(
                "select min({0}),max({0}),count(*),count(*)-count({0}),{1} from {2}"
            ).format(col, written, sql.Identifier(schema, name))
        )
        lo, hi, n, nulls, stamp = q.fetchone()
        flags = []
        if not n:
            flags.append("empty")
        if not pk:
            flags.append("inspect_unique_index")
        if nulls:
            flags.append("missing_period")
        if name == "macro_ted":
            flags.append("historical_only")
        if name == "employment_release_dates":
            flags.append("historical_only")
        if schema == "akshare":
            flags.append("delayed_events_not_live")
        if name == "hk_daily":
            flags.append("legacy_no_registered_fetcher")
        if name == "hk_basic":
            flags.append("listing_dates_not_freshness")
        if schema == "calendars":
            flags.append("scheduled_dates")
        yield dict(
            object=schema + "." + name,
            keys=pk or [],
            field=key,
            first=lo,
            last=hi,
            rows=n,
            nulls=nulls,
            protected=bool(pk),
            last_write=stamp,
            policy=FAMILY[schema],
            flags=flags,
        )


def scan(root, apply=False, install=False):
    with closing(connect(apply or install)) as db, db.cursor() as q:
        protect(q)
        before = signature(q)
        if install:
            q.execute(DDL)
        stamp = now()
        data = list(inspect(q))
        check(len(data) >= 40, "coverage incomplete")
        if apply:
            q.executemany(
                """INSERT INTO overseas_local.legacy_scan VALUES
                        (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                [(stamp, *list(r.values())[:-1], Json(r["flags"])) for r in data],
            )
        check(signature(q) == before, "scope drift")
        if apply:
            db.commit()
        else:
            db.rollback()
        save(root / "legacy.json", dict(at=stamp, applied=apply, objects=data))
        print(len(data), "coverage checks", flush=True)
        return data
