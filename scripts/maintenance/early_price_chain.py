"""Preview, install or recheck the early Shanghai price chain."""

import argparse
import hashlib
from pathlib import Path
import psycopg2
from alphahome.common.config_manager import get_database_url


def run(mode):
    root = Path("artifacts/scope_early/chain")
    root.mkdir(exist_ok=True, parents=True)
    with psycopg2.connect(get_database_url()) as db, db.cursor() as c:
        db.set_session(isolation_level="REPEATABLE READ", readonly=mode == "verify")

        def check(sql, expected):
            c.execute(sql)
            row = c.fetchone()
            print(row)
            if row != expected:
                raise ValueError((row, expected))

        check("select current_database()", ("alphadb",))
        if mode != "verify":
            c.execute("set local lock_timeout='5s'")
            ddl = Path(__file__).with_suffix(".sql").read_text(encoding="utf8")
            if mode == "upgrade":
                ddl = ddl[ddl.index("CREATE OR REPLACE VIEW") :]
            c.execute(ddl)
        source = "features.early_price_chain"
        if mode != "verify":
            c.execute(
                "create temp table panel on commit drop as table features.early_price_chain"
            )
            source = "panel"
        # 600652 has two independently matched observations inside an existing
        # interval. A freshly installed cohort includes both extra anchors.
        c.execute(
            f"""select count(*),count(*) filter(where divisor=10 and
                 price_status='observed' and link_status='ok'
                 and (trade_date,raw_close,tiny_close) in
                 (('19910220'::date,220.70,22.07),('19910221'::date,221.80,22.18)))
                 from {source} where ts_code='600652.SH'
                 and trade_date between '19910220' and '19910221'"""
        )
        matches = c.fetchone()
        if matches not in ((0, 0), (2, 2)):
            raise ValueError("Incomplete or invalid 600652 quotes")
        extra = matches[0]
        c.execute(
            """select count(*),sum(anchors),count(distinct ts_code),
                      sum(anchors) filter (where ts_code='600652.SH' and divisor=10)
               from features.early_price_regimes_v1"""
        )
        cohort = c.fetchone()
        approved = {(28, 3797, 27, 331)}
        if extra:
            approved.add((28, 3799, 27, 333))
        if cohort not in approved:
            raise ValueError(("Unexpected price regime coverage", cohort))
        # No return may cross an unpriced bar.
        c.execute(
            f"""select ts_code,trade_date from {source}
            where tiny_close is null and price_status='review'
            order by ts_code collate "C",trade_date"""
        )
        additions = c.fetchall()
        if additions:
            keys = "".join(f"{code}|{day.isoformat()}\n" for code, day in additions)
            if len(additions) != 309 or hashlib.sha256(keys.encode()).hexdigest() != (
                "3706140bffbf1986307fbc7a175e2b9a6a3d3862272d562c8454e709e495d08f"
            ):
                raise ValueError("Unverified change to early price coverage")
            check(
                f"""select count(*) from {source} where price_status='review'
                and (unit_close is not null or research_return is not null)""",
                (0,),
            )
        # 600605's first priced observation follows a raw bar outside the
        # anchored unit regime. It cannot establish an extra face-value change.
        unpriced = "divisor<>prev_divisor and link_status='price_review'"
        check(
            f"""select count(*),count(*) filter(where ts_code='600605.SH'
            and trade_date='19920508' and prev_date='19920505' and research_return is null)
            from {source} where {unpriced}""",
            (1, 1) if additions else (0, 0),
        )
        switches = "divisor<>prev_divisor and link_status<>'price_review'"
        for name, condition in [
            ("switches", switches),
            ("review", "link_status like '%review'"),
            ("bridges", "price_status='bridged'"),
            ("panel", "true"),
        ]:
            with (root / (name + ".csv")).open("w", encoding="utf8", newline="") as f:
                c.copy_expert(
                    f"copy (select * from {source} where {condition} order by ts_code,trade_date) to stdout csv header",
                    f,
                )
        check(
            f"""select count(*), count(distinct(ts_code,trade_date)),count(*) filter(where divisor=100),
        count(*) filter(where divisor=10),count(*) filter(where price_status='bridged'),
        count(*) filter(where price_status='review'),count(research_return),
        count(*) filter(where price_status<>'review' and unit_close*unit_adj_factor is distinct from raw_close*raw_factor)
        from {source}""",
            (18110 + extra, 18110 + extra, 348, 3759 + extra, 3, 310, 17730 + extra, 0)
            if additions
            else (17801, 17801, 286, 3514, 3, 1, 17759, 0),
        )
        check(
            f"""select count(*),count(research_return),count(*) filter(where
        abs(unit_adj_factor/pf-1)>.00002 or abs(unit_pre_close-pc)>.005
        or abs(research_return*100-pct_chg)>.03 or prev_divisor<>divisor*10)
        from (select *,lag(unit_adj_factor) over w pf,lag(unit_close) over w pc
        from {source} window w as(partition by ts_code order by trade_date)) a
        where {switches}""",
            (28, 28, 0),
        )
        check(
            f"""select count(*) from (select *,lag(unit_close*unit_adj_factor) over w prior,
        lag(segment_id) over w sid from {source} window w as(partition by ts_code order by trade_date)) x
        where (research_return is null)<>(sid is distinct from segment_id)
        or abs(research_return-(unit_close*unit_adj_factor/prior-1))>1e-12""",
            (0,),
        )
        check(
            f"""select count(*),count(research_return),count(unit_close) from {source}
              where ts_code='600623.SH' and trade_date in ('19931223','19931224')
              and link_status='price_review'""",
            (2, 0, 1),
        )
        if mode == "preview":
            db.rollback()
    print(mode, "passed")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["preview", "install", "upgrade", "verify"])
    run(p.parse_args().mode)
