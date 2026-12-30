"""One-time, transaction-scoped 2026-12-29 rebuild. No implicit connection or commit.

Only for the isolated desktop candidate. Load both immutable captures, preserve
the old projection and mirror journal, rebuild the MV and independently test it.
"""

import csv
import gzip
import hashlib
import io
import json
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal

from alphahome.common.data_cleaning import normalize_database_string
from alphahome.common.holdertrade import CHECK_SQL, EVENT_SQL, FIELDS, KEYS
from alphahome.features.recipes.mv.market.holdertrade_weekly import HolderTradeWeeklyMV
from scripts.database.alphadb_mirror_delta import capture_function, key_catalog

TABLE = "tushare.stock_holdertrade"
MV = "features.mv_holdertrade_weekly"
ARCH = "holdertrade_before_20261230"
COLS = ",".join(FIELDS + ["event_key"])
IDS = ",".join(KEYS)
DIGEST = "10d1196f1e8a5337f872d1b6ae2735eea4685ca1391b440a9a8326d6e628444b"
ONE = timedelta(days=1)
CUTOFF = date(2026, 12, 29)


def require(ok, reason):
    if not ok:
        raise ValueError("holdertrade check failed: " + reason)


def scalar(q, statement):
    q.execute(statement)
    return q.fetchone()[0]


def verify_target(q):
    q.execute("""SELECT current_database(),current_user,host(inet_server_addr()),
                 inet_server_port(),current_setting('cluster_name'),pg_is_in_recovery(),
                 (SELECT count(*) FROM pg_publication), (SELECT count(*) FROM pg_subscription)""")
    identity = json.dumps(q.fetchone(), separators=(",", ":")).encode()
    require(hashlib.sha256(identity).hexdigest() ==
            "fe6eda9248d0e0bdb40d9e717236b644bff5531407f505a7ef90a92b93340300", "unexpected target")
    require(not q.connection.autocommit, "transaction required")



def load_sources(q, folder, receipt):
    verify_target(q)
    require(receipt["complete"] and receipt["consistent"] and receipt["fields"] == FIELDS
            and receipt["from_day"] == "1990-01-01" and receipt["to_day"] == CUTOFF.isoformat(),
            "capture not complete")
    q.execute(f"""CREATE TEMP TABLE incoming ON COMMIT DROP AS
        SELECT {','.join(FIELDS)}, null::varchar(32) event_key FROM {TABLE} WITH NO DATA""")
    # No SQL typmod rounding allowed. Check numeric precision before loading typed source rows.
    for branch in ("a", "b"):
        block = receipt["branches"][branch]
        start = date(1990, 1, 1)
        hashes = []
        for part in block["parts"]:
            fname = part["file"]
            stop = date.fromisoformat(fname[9:17])
            require(start <= stop <= CUTOFF and fname == f"{start:%Y%m%d}_{stop:%Y%m%d}.json.gz",
                    "coverage gap")
            raw = (folder / branch / fname).read_bytes()
            require(hashlib.sha256(raw).hexdigest() == part["sha"], "capture file hash")
            payload = json.loads(gzip.decompress(raw))
            require(payload["fields"] == FIELDS and payload["from"] == fname[:8]
                    and payload["to"] == fname[9:17] and len(payload["rows"]) == part["rows"] < 3000,
                    "bad capture shard")
            for row in payload["rows"]:
                require(len(row) == 13 and fname[:8] <= row[1] <= fname[9:17], "row out of range")
                hashes.append(json.dumps(row, ensure_ascii=False, separators=(",", ":"),
                                         allow_nan=False).encode())
            if branch == "a":
                for row in payload["rows"]:
                    row[2] = normalize_database_string(row[2])
                    require(row[0] and row[2] and row[2].strip(), "bad identity")
                    for v, digits in zip(row[5:11], (2, 6, 2, 6, 4, 2), strict=True):
                        if v is not None:
                            val = Decimal(str(v))
                            require(val.is_finite() and val == round(val, digits), "precision loss")
                buf = io.StringIO()
                csv.writer(buf).writerows(payload["rows"])
                buf.seek(0)
                q.copy_expert(f"COPY incoming ({','.join(FIELDS)}) FROM STDIN WITH (FORMAT CSV)", buf)
            start = stop + ONE
        require(start == CUTOFF + ONE and len(hashes) == block["rows"] == 521932, "missing dates")
        require(hashlib.sha256(b"\n".join(sorted(hashes))).hexdigest() == block["sha"] == DIGEST,
                "full snapshot mismatch")
        del hashes
    q.execute(f"""UPDATE incoming SET event_key = {EVENT_SQL};
        ALTER TABLE incoming ADD PRIMARY KEY ({IDS}), ADD {CHECK_SQL};
        ANALYZE incoming""")


def archive(q, out):
    verify_target(q)
    require(key_catalog(q).get(TABLE) == KEYS[:3], "unexpected legacy key")
    require(scalar(q, f"SELECT count(*) FROM {TABLE}") == 118172, "source moved")
    require(scalar(q, f"SELECT max(ann_date) FROM {TABLE}") == CUTOFF, "watermark")
    q.execute(f"""CREATE SCHEMA {ARCH};
        REVOKE ALL ON SCHEMA {ARCH} FROM PUBLIC;
        CREATE TABLE {ARCH}.source AS TABLE {TABLE};
        CREATE TABLE {ARCH}.weekly AS TABLE {MV};
        CREATE TABLE {ARCH}.definitions AS SELECT
          pg_get_viewdef('{MV}'::regclass) AS weekly_sql,
          pg_get_viewdef('rawdata.stock_holdertrade'::regclass) AS raw_sql,
          pg_get_functiondef('ah_mirror.capture_a48031e68dc37d3978da()'::regprocedure) AS trigger_sql;
        CREATE TABLE {ARCH}.journal AS SELECT * FROM ah_mirror.dirty
            WHERE rel='{TABLE}'::regclass;
        CREATE TABLE {ARCH}.reconciliation AS
          SELECT o.ts_code,o.ann_date,o.holder_name,
            CASE WHEN i.ts_code IS NOT NULL THEN
              CASE WHEN (o.change_vol,o.change_ratio,o.after_share,o.after_ratio,o.avg_price,o.total_share)
                IS NOT DISTINCT FROM
                (i.change_vol,i.change_ratio,i.after_share,i.after_ratio,i.avg_price,i.total_share)
                THEN 'unchanged' ELSE 'payload_changed' END
              WHEN b.ts_code IS NOT NULL THEN 'other_event_only'
              ELSE 'no_legacy_key' END AS status
          FROM (SELECT *,{EVENT_SQL} event_key FROM {ARCH}.source) o
          LEFT JOIN incoming i USING ({IDS})
          LEFT JOIN (SELECT DISTINCT ts_code,ann_date,holder_name FROM incoming) b
            USING(ts_code,ann_date,holder_name);
        REVOKE ALL ON ALL TABLES IN SCHEMA {ARCH} FROM PUBLIC""")
    q.execute(f"SELECT status,count(*) FROM {ARCH}.reconciliation GROUP BY 1")
    out["legacy"] = dict(q.fetchall())
    require(out["legacy"] == dict(unchanged=20154, payload_changed=22187, other_event_only=46180,
                                  no_legacy_key=29651), "unreviewed historical deltas")
    require(scalar(q, f"SELECT count(*) FROM {ARCH}.journal") == 63, "journal moved")
    require(scalar(q, f"SELECT count(*) FROM {ARCH}.weekly") == 1199, "previous weeks")
    # Preserve ACLs. No publication, other tables, or journal acknowledgement is involved.
    q.execute(f"""SELECT tgname FROM pg_trigger WHERE tgrelid='{TABLE}'::regclass AND
        tgfoid='ah_mirror.capture_a48031e68dc37d3978da()'::regprocedure AND tgenabled='A'""")
    require({r[0] for r in q.fetchall()} == {"ah_track_" + i for i in "iudt"}, "mirror triggers")
    for action in "iudt":
        q.execute(f"DROP TRIGGER ah_track_{action} ON {TABLE}")
    q.execute("DROP FUNCTION ah_mirror.capture_a48031e68dc37d3978da()")


def migrate(q, out):
    verify_target(q)
    q.execute("SET LOCAL lock_timeout='6s'")
    q.execute("SELECT pg_advisory_xact_lock(hashtext('alphahome.holdertrade'))")
    q.execute(f"LOCK TABLE {TABLE} IN ACCESS EXCLUSIVE MODE NOWAIT")
    archive(q, out)
    # Frozen pre-change copies are retained. Never union multiple vendor vintages by name.
    q.execute(f"""ALTER TABLE {TABLE} ADD COLUMN event_key varchar(32);
        ALTER TABLE {TABLE} DROP CONSTRAINT stock_holdertrade_pkey;
        UPDATE {TABLE} SET event_key={EVENT_SQL};
        DELETE FROM {TABLE} t WHERE NOT EXISTS
          (SELECT FROM incoming i WHERE (t.ts_code,t.ann_date,t.holder_name,t.event_key)
                                      = (i.ts_code,i.ann_date,i.holder_name,i.event_key))""")
    out["archived_only"] = q.rowcount
    require(q.rowcount == 75831, "unexpected archive count")
    q.execute(f"""ALTER TABLE {TABLE} ADD CONSTRAINT stock_holdertrade_pkey PRIMARY KEY ({IDS}),
        ADD CONSTRAINT holdertrade_event_identity {CHECK_SQL};
        INSERT INTO {TABLE} AS t ({COLS},update_time)
          SELECT {COLS},localtimestamp FROM incoming
          ON CONFLICT ({IDS}) DO UPDATE SET
           (change_vol,change_ratio,after_share,after_ratio,avg_price,total_share,update_time)=
           (excluded.change_vol,excluded.change_ratio,excluded.after_share,excluded.after_ratio,
            excluded.avg_price,excluded.total_share,excluded.update_time)
          WHERE (t.change_vol,t.change_ratio,t.after_share,t.after_ratio,t.avg_price,t.total_share)
            IS DISTINCT FROM
            (excluded.change_vol,excluded.change_ratio,excluded.after_share,excluded.after_ratio,
             excluded.avg_price,excluded.total_share)""")
    out["insert_or_update"] = q.rowcount
    require(q.rowcount == 521932 - 20154, "merge count")
    q.execute(f"CREATE OR REPLACE VIEW rawdata.stock_holdertrade AS SELECT * FROM {TABLE}")
    require(key_catalog(q).get(TABLE) == KEYS, "catalog not upgraded")
    capture_function(q, TABLE, KEYS)
    q.execute(f"INSERT INTO ah_mirror.dirty VALUES(pg_current_xact_id(),'{TABLE}'::regclass,NULL)")
    q.execute(f"ANALYZE {TABLE}")
    recipe = HolderTradeWeeklyMV()
    q.execute(f"DROP MATERIALIZED VIEW {MV}")
    q.execute(recipe.get_create_sql())
    for statement in recipe.get_post_create_sqls():
        q.execute(statement)
    q.execute(f"""GRANT SELECT ON {MV} TO rh_trial_reader;
        GRANT SELECT,MAINTAIN ON {MV} TO rh_trial_writer;
        ANALYZE {MV}""")


def check_weeks(q, out):
    """Independent Decimal arithmetic, one week at a time using the frozen input."""
    q.execute(f"SELECT * FROM {MV}")
    headings = [c.name for c in q.description]
    weeks = {r[0]: dict(zip(headings, r, strict=True)) for r in q.fetchall()}
    total = len(weeks)
    checked = 0
    groups = ["", "exec_", "corp_", "person_", "large_"]
    sides = ["increase", "decrease"]
    with q.connection.cursor(name="ht_audit") as data:
        data.itersize = 10000
        data.execute("""SELECT ann_date,ts_code,in_de,holder_type,begin_date,close_date,change_vol,avg_price
                        FROM incoming ORDER BY ann_date""")
        from itertools import groupby

        for friday, batch in groupby(data, key=lambda row: row[0] + timedelta(days=4-row[0].weekday())):
            actual = weeks.pop(friday)
            stats = defaultdict(int)
            symbols = {k: set() for k in sides}
            dates = set()
            priced = set()
            for ann, code, side, kind, begin, end, vol, price in batch:
                stats["disclosed_count"] += 1
                if not vol or vol < 0 or not end or (begin and begin > end):
                    stats["invalid_count"] += 1
                    continue
                if ann < end:
                    stats["excluded_forward_count"] += 1
                    continue
                dates.add(ann)
                direction = "increase" if side == "IN" else "decrease"
                symbols[direction].add(code)
                stats["record_count"] += 1
                segments = ["", {"C": "corp_", "G": "exec_", "P": "person_"}[kind]]
                if price and price > 0:
                    value = price * vol / Decimal(100000000)
                    if value > 1:
                        segments.append("large_")
                    stats["priced_count"] += 1
                    stats[f"priced_{direction}_count"] += 1
                    stats["net_priced_amount"] += value if side == "IN" else -value
                    for prefix in segments:
                        priced.add(prefix + direction)
                        stats[prefix + direction + "_amount"] += value
                else:
                    stats["unpriced_count"] += 1
                for prefix in segments:
                    stats[prefix + direction + "_count"] += 1
            stats["week_end"] = friday
            stats["trading_days"] = len(dates)
            stats["stock_count"] = len(set.union(*symbols.values()))
            stats["available_from"] = friday + timedelta(days=3)
            stats["last_announcement"] = ann
            if not priced:
                stats["net_priced_amount"] = None
            for direction in sides:
                stats[direction + "_stock_count"] = len(symbols[direction])
                for prefix in groups:
                    key = prefix + direction
                    if stats[key + "_count"] and key not in priced:
                        stats[key + "_amount"] = None
            for col, val in actual.items():
                if not col.startswith("_"):
                    require(val == stats[col], f"week mismatch {friday} {col}")
                    checked += 1
            require(actual["_source_table"] == TABLE and actual["_processed_at"] and actual["_data_version"],
                    "missing lineage")
    require(not weeks and checked == total * (len(headings) - 3), "extra weeks")
    out.update(weeks=total, checked_cells=checked, checked_columns=len(headings) - 3)


def validate(q, out):
    verify_target(q)
    require(key_catalog(q).get(TABLE) == KEYS, "bad key")
    # Full row counts and both directions: include NULLs and all mutable fields.
    for rel in (TABLE, "rawdata.stock_holdertrade"):
        require(scalar(q, f"""SELECT NOT EXISTS (
            (SELECT {COLS} FROM incoming EXCEPT ALL SELECT {COLS} FROM {rel})
            UNION ALL (SELECT {COLS} FROM {rel} EXCEPT ALL SELECT {COLS} FROM incoming))"""),
                f"{rel} payload drift")
    require(scalar(q, f"""SELECT NOT EXISTS (TABLE {ARCH}.journal EXCEPT ALL
        SELECT * FROM ah_mirror.dirty WHERE rel='{TABLE}'::regclass)"""), "old journal lost")
    require(scalar(q, f"""SELECT count(*) FROM ah_mirror.dirty
        WHERE rel='{TABLE}'::regclass AND k IS NULL""") == 1, "snapshot flag")
    require(scalar(q, f"""SELECT count(*) FROM pg_trigger WHERE tgrelid='{TABLE}'::regclass
        AND tgenabled='A' AND tgname LIKE 'ah_track_%'""") == 4, "missing triggers")
    require(scalar(q, f"""SELECT count(*) FROM {TABLE} t JOIN {ARCH}.source o
        USING(ts_code,ann_date,holder_name) WHERE t.update_time IS NOT DISTINCT FROM o.update_time""")
            == 20154, "unchanged update_time")
    q.execute(f"""SELECT min(ann_date),max(ann_date),count(*),count(DISTINCT ts_code),
        count(DISTINCT (ts_code,ann_date,holder_name)),count(*) FILTER (WHERE begin_date IS NULL),
        count(*) FILTER (WHERE close_date<begin_date), count(*) FILTER (WHERE change_vol=0),
        count(*) FILTER (WHERE avg_price IS NULL), count(*) FILTER (WHERE avg_price=0)
        FROM {TABLE}""")
    out["source"] = dict(zip(["first", "last", "rows", "stocks", "old_keys", "null_begin", "inverted",
                              "zero_vol", "null_price", "zero_price"], q.fetchone(), strict=True))
    q.execute(f"""SELECT count(*) FILTER (WHERE n>1),sum(n-1),max(n) FROM (
           SELECT count(*) n FROM {TABLE} GROUP BY ts_code,ann_date,holder_name) g""")
    out["legacy_collision"] = list(q.fetchone())
    q.execute(f"""SELECT sum(n),count(*),count(*) FILTER (WHERE n>1),
              count(DISTINCT ts_code) FILTER (WHERE n>1),sum(n-1) FROM (
           SELECT ts_code,count(*) n FROM {TABLE} WHERE ann_date BETWEEN '20261222' AND '20261229'
           GROUP BY ts_code,ann_date,holder_name) g""")
    out["recent"] = list(q.fetchone())
    # 00:49 had 423 rows. Both captures plus the 10:16 direct replay have 439.
    require(out["recent"] == [439, 306, 57, 36, 133], "recent counterexample")
    q.execute(f"""SELECT ann_date,count(*),count(distinct event_key) FROM {TABLE}
        WHERE ts_code='920627.BJ' AND ann_date BETWEEN '20261222' AND '20261229'
        GROUP BY ann_date,holder_name HAVING count(*)>1 ORDER BY 1""")
    out["bj_sample"] = q.fetchall()
    require(len(out["bj_sample"]) == 2 and all(r[1:] == (2, 2) for r in out["bj_sample"]),
            "920627.BJ events")
    q.execute(f"""SELECT sum(disclosed_count),sum(record_count),sum(excluded_forward_count),
        sum(invalid_count),sum(priced_count),sum(unpriced_count),sum(increase_count),sum(decrease_count),
        count(*) FILTER (WHERE last_announcement > week_end),
        count(*) FILTER (WHERE available_from > '20261229'),
        count(*) FILTER (WHERE record_count=0) FROM {MV}""")
    out["weekly"] = dict(zip(["all", "eligible", "future", "invalid", "priced", "unpriced", "increase",
                              "decrease", "weekend", "unfinished", "no_eligible"], q.fetchone(), strict=True))
    q.execute(f"""SELECT extract(year FROM ann_date)::int,count(*),count(DISTINCT (ts_code,ann_date,holder_name)),
          count(*) FILTER (WHERE close_date>ann_date) FROM {TABLE} GROUP BY 1 ORDER BY 1""")
    out["annual"] = q.fetchall()
    q.execute(f"""SELECT count(*) FILTER (WHERE n.week_end IS NOT NULL AND o.week_end IS NOT NULL),
          count(*) FILTER (WHERE o.week_end IS NULL), count(*) FILTER (WHERE n.week_end IS NULL),
          count(*) FILTER (WHERE n.record_count<>o.record_count),
          count(*) FILTER (WHERE n.increase_amount IS DISTINCT FROM o.increase_amount
                           OR n.decrease_amount IS DISTINCT FROM o.decrease_amount)
          FROM {MV} n FULL JOIN {ARCH}.weekly o USING(week_end)""")
    out["week_overlap_new_old_countdiff_amountdiff"] = q.fetchone()
    check_weeks(q, out)
    out["checks_passed"] = True
