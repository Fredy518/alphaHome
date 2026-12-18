"""Build the early quote research overlay with a reviewed manifest."""

from pathlib import Path
import hashlib
import argparse
import psycopg2
from alphahome.common.config_manager import get_database_url

ROOT = Path("artifacts/scope_early/units")


def run(approved):
    ROOT.mkdir(parents=True, exist_ok=True)
    sql = Path(__file__).with_suffix(".sql").read_text(encoding="utf8")
    with psycopg2.connect(get_database_url()) as db, db.cursor() as c:
        db.set_session(isolation_level="REPEATABLE READ")
        c.execute("select current_database()")
        if c.fetchone()[0] != "alphadb":
            raise ValueError("wrong database")
        c.execute("set local lock_timeout='5s';set local work_mem='128MB'")
        build, deploy = sql.split("-- deploy")
        c.execute(build)
        c.execute(
            "select rule,count(*),count(distinct ts_code),min(trade_date),max(trade_date) from candidates group by 1"
        )
        for row in c:
            print(row)
        with (ROOT / "groups.csv").open("w", encoding="utf8") as f:
            c.copy_expert(
                "copy (select rule,ts_code,count(*) n,min(trade_date),max(trade_date) from candidates group by 1,2 order by 1,3 desc) to stdout csv header",
                f,
            )
        c.execute("select count(*) from flagged")
        print("flagged", c.fetchone())
        manifest = ROOT / "decisions.csv"
        with manifest.open("w", encoding="utf8") as f:
            c.copy_expert(
                "copy (select * from decisions order by ts_code,trade_date) to stdout csv header",
                f,
            )
        token = hashlib.sha256(sql.encode() + manifest.read_bytes()).hexdigest()
        print(token)
        if approved and approved != token:
            raise ValueError("manifest changed")
        c.execute(deploy)
        c.execute(
            """select unit_status,rule,count(*) from features.early_daily_units group by 1,2 order by 1,2"""
        )
        print(c.fetchall())
        c.execute("""select count(*),count(*) filter(where unit_status='normalized'),count(*) filter(where
          unit_status='stale' or (unit_status='review' and research_close is not null)
          or (unit_status='normalized' and not (
          research_yuan between (research_low-.01)*research_shares and (research_high+.01)*research_shares
          and tiny_yuan between (research_low-.01)*research_tiny_shares and (research_high+.01)*research_tiny_shares
          and abs(research_close-tiny_close)<=.005 and research_open between research_low and research_high
          and research_close between research_low and research_high)))
          from features.early_daily_units join features.early_unit_evidence_v1 using(ts_code,trade_date)""")
        result = c.fetchone()
        print(result)
        if result != (10577, 5566, 0):
            raise ValueError(result)
        if not approved:
            db.rollback()
    print("committed" if approved else "preview")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply-hash")
    run(parser.parse_args().apply_hash)
