"""Read-only scheduler and quote-date checks, without running a fetch."""

import asyncio
import logging
from datetime import date
from collect import check, D, read, save, get_database_url
from alphahome.common.db_manager import DBManager
from alphahome.gui.services.daily_update_service import build_daily_update_plan
from alphahome.fetchers.tasks.macro.wind_p0_observation import (
    DATES,
    WindP0Observation,
    BUDGET,
    check_definition,
    STATE,
)


async def run():
    db = DBManager(get_database_url(), mode="async")
    await db.connect()
    try:
        receipts = []
        for d in [date(2026, 12, 24), date(2026, 12, 20)]:
            p = await build_daily_update_plan(db, d)
            (g,) = [r for r in p["groups"] if r["key"] == "collection"]
            name = WindP0Observation.name
            check(g["task_names"].count(name) == 1 and g["status"] == "ready", d)
            receipts.append(
                dict(
                    day=d.isoformat(),
                    is_workday=p["is_workday"],
                    selected=True,
                    name=name,
                    mode=g["execution_mode"],
                    collection=g["status"],
                )
            )
        check([r["is_workday"] for r in receipts] == [True, False], "workday")
        defs = await db.fetch("SELECT * FROM wind.p0_definition")
        rows = read(D.parent / "wind_overseas_pilot_20261224/calendar.json")["rows"]
        split = 0
        for r in rows:
            end = date.fromisoformat(r["month_end"])
            plan = await db.fetch_one(DATES, end.replace(day=1), end)
            for k in ("global_value_ext", "global_value_jp"):
                day = plan[k]
                check(
                    day and str(day) == r["tokyo" if k.endswith("jp") else "hk_us"],
                    (k, day, end),
                )
                check_definition(defs, k, day)
                existing = await db.fetch_one(STATE, k, end, day)
                check(
                    existing["n"] == BUDGET[k] and existing["claimed"] is None,
                    (day, existing),
                )
            split += int(plan["global_value_ext"] != plan["global_value_jp"])
        check(split == 7, split)
        result = dict(
            plans=receipts,
            budget=BUDGET,
            months=len(rows),
            different_dates=split,
            completed_batches=2 * len(rows),
            requests=0,
        )
        if not (D / "schedule.json").exists():
            save(D / "schedule.json", result)
        print(result)
    finally:
        await db.close()


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    asyncio.run(run())
