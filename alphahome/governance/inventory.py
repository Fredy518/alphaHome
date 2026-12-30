"""Catalog reconciliation. Read-only, local only; activity is not data certification."""

from __future__ import annotations

from collections import Counter, defaultdict
from pathlib import Path
import re
from .local import fingerprint, now, records, save, snapshot

NAMESPACE = """n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
 AND c.relkind IN ('r','p','v','m','f','S')"""


def assets(q):
    q.execute(
        """SELECT n.nspname,c.relname,c.relkind,c.relispartition,
        c.reltuples::bigint,coalesce(pg_total_relation_size(c.oid),0),
        case when c.relkind in ('v','m') then md5(pg_get_viewdef(c.oid,false)) end
        FROM pg_class c join pg_namespace n on n.oid=c.relnamespace WHERE """
        + NAMESPACE
        + " order by 1,2"
    )
    objects = {
        f"{s}.{t}": dict(
            kind=k,
            partition=part,
            estimated_rows=est,
            bytes=size,
            definition_hash=h,
            columns=[],
            indexes=[],
            parents=[],
        )
        for s, t, k, part, est, size, h in q
    }
    q.execute(
        """select n.nspname||'.'||c.relname,a.attname,format_type(a.atttypid,a.atttypmod),
        a.attnotnull,a.attnum,coalesce(col_description(c.oid,a.attnum),'')
        from pg_class c join pg_namespace n on n.oid=c.relnamespace
        join pg_attribute a on a.attrelid=c.oid and a.attnum>0 and not a.attisdropped
        where """
        + NAMESPACE
        + " order by 1,a.attnum"
    )
    for name, col, typ, nn, pos, note in q:
        objects[name]["columns"].append(
            dict(name=col, type=typ, required=nn, position=pos, note=note)
        )
    q.execute(
        """select n.nspname||'.'||c.relname,i.indisprimary,i.indisunique,i.indisvalid,
        md5(pg_get_indexdef(i.indexrelid)),i.indpred is not null or i.indexprs is not null,
        array(select attname from unnest(i.indkey) with ordinality k(num,pos)
        left join pg_attribute a on a.attrelid=c.oid and a.attnum=k.num where pos<=i.indnkeyatts order by pos)
        from pg_index i join pg_class c on c.oid=i.indrelid join pg_namespace n on n.oid=c.relnamespace
        where """
        + NAMESPACE
        + " order by 1,5"
    )
    for name, pk, unique, valid, h, special, cols in q:
        objects[name]["indexes"].append(
            dict(
                primary=pk,
                unique=unique,
                valid=valid,
                hash=h,
                partial_or_expression=special,
                columns=cols,
            )
        )
    q.execute(
        """select distinct n.nspname||'.'||c.relname,s.nspname||'.'||b.relname
        from pg_rewrite r join pg_class c on c.oid=r.ev_class join pg_namespace n on n.oid=c.relnamespace
        join pg_depend d on d.objid=r.oid and d.classid='pg_rewrite'::regclass and d.refclassid='pg_class'::regclass
        join pg_class b on b.oid=d.refobjid join pg_namespace s on s.oid=b.relnamespace
        where b.oid<>c.oid and """
        + NAMESPACE
        + " order by 1,2"
    )
    for name, rel in q:
        objects[name]["parents"].append(rel)
    for info in objects.values():
        info["signature"] = fingerprint(
            {k: v for k, v in info.items() if k not in ("estimated_rows", "bytes")}
        )
    return objects


def classify(name, info, owners):
    schema, table = name.split(".", 1)
    if name in owners:
        return "registered", owners[name]
    if schema in ("ah_mirror", "ah_queries") or schema.startswith("nas_"):
        return "excluded_infrastructure", []
    if info["kind"] == "S":
        return "sequence", []
    if re.search(r"backup|_before_|archive|_legacy_|_rebuild_|_bak_", name):
        return "archive_candidate", []
    if schema == "rawdata":
        return "view_route" if info["parents"] else "route_review", info["parents"]
    if schema in ("overseas_local", "jkp_personal", "kenfrench"):
        return "independent_product", [schema]
    if schema in ("fund_pool_off", "fund_pool_on"):
        return "curation_review", ["curation." + schema]
    if schema in (
        "features",
        "factors",
        "pit",
        "fund_pool",
        "fundpos",
        "alphahome_admin",
    ):
        return "domain_review", [schema]
    if info["parents"]:
        return "derived_review", info["parents"]
    return "unregistered_review", []


def evidence(q, day):
    q.execute(
        """select cal_date from rawdata.others_calendar where exchange='SSE'
        and is_open=1 and cal_date<=%s order by 1 desc limit 20""",
        (day,),
    )
    days = [d.isoformat() for (d,) in q]
    if len(set(days)) != 20:
        raise RuntimeError("calendar_incomplete")
    q.execute(
        """select task_name,update_time::date,status,count(*) from public.task_status
        where update_time >= %s::date and update_time < %s::date+1 group by 1,2,3 order by 1,2,3""",
        (days[-1], day),
    )
    activity = defaultdict(lambda: defaultdict(Counter))
    for name, date, status, n in q:
        activity[name][str(date)][status] += n
    q.execute(
        """select task_name, status, update_time from (
      select task_name,status,update_time,row_number() over(partition by task_name order by update_time desc,id desc) rn
      from public.task_status where status in ('success','no_op') and update_time < %s::date+1
      ) h where rn<=2 order by 1,rn""",
        (day,),
    )
    prior = defaultdict(list)
    for name, status, t in q:
        prior[name].append(dict(at=t.isoformat(), status=status))
    q.execute(
        """select task_name,status,started_at,finished_at,start_date,end_date,baseline_ready from pit.task_run
           where started_at>=%s::date and started_at<%s::date+1 order by 1,3""",
        (days[-1], day),
    )
    pit = [
        dict(
            zip(
                ("task", "status", "started", "finished", "start", "end", "baseline"),
                row,
            )
        )
        for row in q
    ]
    q.execute(
        """select task_name,calc_date,status,is_current,input_count,output_count,created_at
      from factors.factor_run_date where created_at>=%s::date and created_at<%s::date+1 order by 1,2,7""",
        (days[-1], day),
    )
    factor = [
        dict(zip(("task", "date", "status", "current", "input", "output", "at"), row))
        for row in q
    ]
    q.execute(
        "select target,covered_from,covered_through,updated_at from features.refresh_checkpoint order by 1"
    )
    feature = [dict(zip(("name", "start", "end", "updated"), row)) for row in q]
    return dict(
        sessions=days,
        activity=activity,
        previous=prior,
        pit=pit,
        factor=factor,
        features=feature,
    )


def owners_by_schedule(tasks, windows, activity):
    from alphahome.curation.fund_pools import (
        COLLECTION_TASKS,
        PERIODIC_COLLECTION_TASKS,
    )

    win = {
        x["task"]: x
        for x in windows
        if x["matched"] == "True" and x["state"] != "Disabled"
    }
    funds = "AlphaHome-Fund-Pools-Daily"
    from .planning import configuration
    nodes = configuration()[0]["nodes"]
    additive = set(nodes["fund_early"]["tasks"])
    macro_tasks = set(nodes["macro"]["tasks"] + nodes["rates"]["tasks"])
    result = []
    for task in tasks:
        name = task["name"]
        writers = list(filter(None, task["registered_windows_writers"].split("|")))
        original = bool(writers)
        temporary = task["temporary"] == "True"
        macro_job = "AlphaHome-Governance-macro"
        if name in macro_tasks and win.get(macro_job,{}).get("action")=="launch.py":
            writers.append(macro_job+("/refresh" if name in nodes["rates"]["tasks"] else "/insert_missing"))
        if name in additive:
            for action in ("early", "repair"):
                job = "AlphaHome-Governance-" + action
                if job in win and win[job].get("action") == "launch.py":
                    writers.append(job + "/insert_missing")
        if name in (*COLLECTION_TASKS, *PERIODIC_COLLECTION_TASKS) and funds in win:
            writers.append(
                funds + ("/weekend" if name in PERIODIC_COLLECTION_TASKS else "/daily")
            )
        history = activity.get(name, {})
        good = [d for d, s in history.items() if s["success"] or s["no_op"]]
        category = (
            "scheduled_candidate"
            if writers
            else "temporary_only"
            if temporary
            else "manual"
            if task["gui"] == "manual_only"
            else "activity_without_schedule"
            if good
            else "evidence_missing"
        )
        baseline = "explicit" if original else "temporary" if temporary else "unmapped"
        result.append(
            dict(
                name=name,
                target=task["target"],
                kind=task["kind"],
                cadence=task["gui"],
                initial_map=baseline,
                writers=writers,
                temporary=temporary,
                category=category,
                active_days=len(good),
                last_success=max(good, default=None),
                receipt_status=Counter(
                    {
                        k: sum(d[k] for d in history.values())
                        for k in sorted({key for x in history.values() for key in x})
                    }
                ),
            )
        )
    return result


def capture(folder, day=None):
    folder = Path(folder)
    tasks = records(folder / "inventory/tasks.csv")
    win = records(folder / "inventory/schedule.csv")
    owners = defaultdict(list)
    for t in tasks:
        owners[t["target"]].append(t["name"])
    with snapshot(timeout=90) as q:
        q.execute(
            "select current_database(),current_date,pg_database_size(current_database()),current_setting('server_version'),current_setting('transaction_read_only')"
        )
        database, today, size, version, ro = q.fetchone()
        if day is None:
            day = today
        if day > today:
            raise ValueError("future_date")
        objs = assets(q)
        evidence_log = evidence(q, day)
    for name, v in objs.items():
        v["classification"], v["responsibility"] = classify(name, v, owners)
    assignments = owners_by_schedule(tasks, win, evidence_log["activity"])
    daily = [r for r in assignments if r["cadence"] == "daily" and r["kind"] == "fetch"]
    summary = dict(
        at=now(),
        date=day,
        db=database,
        bytes=size,
        version=version,
        readonly=ro,
        object_count=len(objs),
        field_count=sum(len(o["columns"]) for o in objs.values()),
        by_category=Counter(o["classification"] for o in objs.values()),
        baseline_signature=fingerprint({k: v["signature"] for k, v in objs.items()}),
        missing=sorted(owners.keys() - objs.keys()),
        daily=len(daily),
        initial=Counter(r["initial_map"] for r in daily),
        previously_unmapped=Counter(
            r["category"] for r in daily if r["initial_map"] == "unmapped"
        ),
        daily_assignment=Counter(r["category"] for r in daily),
        sessions=evidence_log["sessions"],
    )
    save(folder / "assets.json", objs)
    save(folder / "activity.json", evidence_log)
    save(folder / "schedule_owners.json", assignments)
    save(folder / "coverage.json", summary)
    return summary
