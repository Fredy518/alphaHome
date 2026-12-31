"""Shanghai EOD task. Catch up missed dates before running the independent quality checks."""

import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys

import psycopg2

from alphahome.common.config_manager import get_database_url
from alphahome.common.tinysoft_schedule import automatic_window, prior_close

CN = timezone(timedelta(hours=8))
ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "daily_scope"
FIRST = date(2026, 12, 1)


def closed_date(now):
    # A missed evening run may resume at logon the following morning.
    return now.date() - timedelta(days=int(now.hour < 19))


def pending(q, end):
    q.execute(
        "select count(*) from rawdata.others_calendar where exchange='SSE' and cal_date between %s and %s",
        (FIRST, end),
    )
    if end < FIRST or q.fetchone()[0] != (end - FIRST).days + 1:
        raise ValueError("Incomplete SSE calendar")
    q.execute(
        """with days as (
        select cal_date from rawdata.others_calendar
        where exchange='SSE' and is_open=1 and cal_date between %s and %s
    ), daily as (
        select trade_date,count(*) n,count(t.ts_code) observed
        from rawdata.stock_daily d left join features.tinysoft_daily_scope_input t
        using (trade_date,ts_code) where trade_date between %s and %s group by trade_date
    )
    select cal_date,n,observed from days left join daily on trade_date=cal_date
    where n is null or observed<n order by cal_date desc""",
        (FIRST, end, FIRST, end),
    )
    return q.fetchall()


def save(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf8"
    )
    temp.replace(path)


def invoke(module, args, log):
    try:
        return subprocess.run(
            [sys.executable, "-B", "-m", "scripts.maintenance." + module, *args],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=1200,
            check=False,
        ).returncode
    except subprocess.TimeoutExpired:
        return 124


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=date.fromisoformat)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--scheduled", action="store_true")
    opts = parser.parse_args()
    now = datetime.now(CN)
    if opts.scheduled and opts.as_of:
        parser.error("A scheduled run must use the previous close")
    if opts.scheduled and not automatic_window(now):
        print("Tinysoft deferred to next morning. No connection opened.")
        return 0
    end = prior_close(now) if opts.scheduled else opts.as_of or closed_date(now)
    if end > closed_date(now):
        parser.error("Trading day has not closed")
    OUT.mkdir(parents=True, exist_ok=True)
    run = OUT / now.strftime("%Y%m%dT%H%M%S")
    run.mkdir()
    quality_dir = OUT / "quality" if opts.apply else run / "quality"
    receipt = dict(
        started=now,
        as_of=end,
        apply=opts.apply,
        days=[],
        status="running",
        directory=run,
    )
    save(run / "job.json", receipt)
    if opts.apply:
        save(OUT / "latest.json", receipt)
    try:
        with (run / "run.log").open("wb") as log:
            try:
                with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
                    q.execute(
                        "select pg_try_advisory_lock(hashtext('daily_scope_job'))"
                    )
                    if not q.fetchone()[0]:
                        raise RuntimeError("Daily scope job active")
                    jobs = pending(q, end)
                    db.commit()
                    for day, n, seen in jobs:
                        if opts.scheduled and not automatic_window(datetime.now(CN)):
                            receipt["days"].append(dict(day=day,code="deferred"))
                            save(run / "job.json", receipt)
                            break
                        args = [day.isoformat()] + (["--apply"] if opts.apply else [])
                        rc = invoke("collect_daily_scope", args, log) if n else 3
                        receipt["days"].append(
                            dict(day=day, base=n, observed_before=seen, code=rc)
                        )
                        save(run / "job.json", receipt)
            finally:
                receipt["quality"] = invoke(
                    "alpha_quality",
                    [
                        "--as-of",
                        end.isoformat(),
                        "--out",
                        str(quality_dir),
                    ],
                    log,
                )
                receipt["statements"] = invoke(
                    "verify_statement_features", [str(run / "statements.json")], log
                )
                if (
                    receipt["quality"] in (0, 2)
                    and (quality_dir / "latest.json").exists()
                ):
                    report = json.loads(
                        (quality_dir / "latest.json").read_text(encoding="utf8")
                    )
                    receipt["checks"] = report["summary"]
                    receipt["expected_trading_day"] = report["expected_trading_day"]
                    save(run / "quality.json", report)
        ok = receipt["quality"] == receipt["statements"] == 0 and all(
            r["code"] == 0 for r in receipt["days"]
        )
        receipt["status"] = "passed" if ok else "failed"
        if ok and receipt.get("checks", {}).get("warnings"):
            receipt["status"] = "warning"
        return int(not ok)
    finally:
        if receipt["status"] == "running":
            receipt["status"] = "failed"
        receipt["ended"] = datetime.now(CN)
        save(run / "job.json", receipt)
        if opts.apply:
            save(OUT / "latest.json", receipt)
        print(run, receipt["status"])


if __name__ == "__main__":
    sys.exit(main())
