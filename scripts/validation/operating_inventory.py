"""Read-only crosswalk of registered jobs, actual PostgreSQL fields and scheduled actions.

Writes local CSV and JSON to --out. Never starts a collection or a task.
"""

from __future__ import annotations

import argparse
import ast
from collections import Counter, defaultdict
import csv
from datetime import datetime
import importlib
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

# These are expected entry points. No passwords, arguments, user IDs or raw XML leave PowerShell.
JOBS = {
    "AlphaHome-ETF-Candidate-AI-Monthly": (
        "run_etf_candidate_ai_monthly.ps1",
        "ETF 候选池，可能产生付费调用",
    ),
    "AlphaHome-Fundpos-Shadow": ("run_fundpos_daily.py", "FundPos 影子检查"),
    "AlphaHome-Fund-Pools-Daily": ("alphahome.curation.fund_pools", "场内外基金池"),
    "AlphaHome-Tushare-Margin-Funds-Daily": (
        "scripts.production.data_updaters.tushare.margin_funds_daily",
        "两融和基金专项",
    ),
    "AlphaHome-Tushare-Option-Concepts-Daily": (
        "scripts.production.data_updaters.tushare.option_concepts_daily",
        "期权和板块专项",
    ),
    "AlphaHome-TinySoft-Quality-Daily": (
        "scripts.maintenance.daily_scope_job",
        "天软日线对照及质量",
    ),
    "AlphaHome-KenFrench-P0-Monthly": ("kenfrench_p0.py", "French 美国基线"),
    "AlphaHome-Overseas-Laptop": ("alphahome.overseas", "海外扩展本机"),
    "AlphaHome-ETF-Close-Laptop": ("scripts.production.etf_close", "三只美元ETF收盘，交接至 world_close 后停用"),
    "AlphaHome-Governance-early": ("launch.py", "清晨基金补缺、停牌核对"),
    "AlphaHome-Governance-macro": (
        "launch.py",
        "国债利率、DR007 和 CPI 复核补缺及利差视图",
    ),
    "AlphaHome-Governance-Admission": ("enable-macro.ps1", "一次性宏观准入预检"),
    "AlphaHome-Governance-Window": ("governance_window.py", "限时只读验收与报告"),
    "AlphaHome-Governance-Review": (
        "governance_review.py",
        "按月只读复核目录与责任范围",
    ),
    "AlphaHome-Governance-repair": ("launch.py", "基金晚到复查、复用停牌证据"),
    "AlphaHome-Governance-report": ("launch.py", "只读晨报"),
    "AlphaHome-Governance-heartbeat": ("launch.py", "晨报时效独立核对"),
    "AlphaHome-Governance-settle": ("launch.py", "只读日间复验"),
    "AlphaHome-NAS-Mirror": ("run_nas_mirror.ps1", "镜像，仅列出"),
    "ResearchHub-AlphaDB-ReplicaCheck": ("replica_watch.py", "三端只读差异检查，独立于连续观察计分"),
    "ResearchHub-AlphaDB-Observation-*": ("ob_observe.py", "限时观察，不算常设覆盖"),
}
PS = r"""
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
$ErrorActionPreference='Stop'
$items=@(Get-ScheduledTask | Where-Object { $_.TaskName -like 'AlphaHome-*' -or $_.TaskName -like 'ResearchHub-AlphaDB-Observation-*' -or $_.TaskName -eq 'ResearchHub-AlphaDB-ReplicaCheck'} |
ForEach-Object {
    $t=$_; $i=$t|Get-ScheduledTaskInfo
    $actions=@(foreach($a in $t.Actions) {
        if ($a.Arguments -match '(?:^|\s)-m\s+([A-Za-z0-9_.]+)'){ $Matches[1] }
        elseif ($a.Arguments -match '(?:^|[\\/])([\w.-]+\.(?:ps1|py|cmd))(?:"|\s|$)'){ $Matches[1] }
        else {'unknown'}
    })
    $times=@(foreach ($x in $t.Triggers) {
        if ($x.StartBoundary) { $time=([datetime]$x.StartBoundary).ToString('HH:mm') }else{$time='event'}
        $time+' '+$x.CimClass.CimClassName.Replace('MSFT_Task','').Replace('Trigger','')+' '+$x.Repetition.Interval
    })
    # A completed one-shot task has no NextRunTime. Never infer a future run.
    $last = if ($null -ne $i.LastRunTime) { $i.LastRunTime.ToString('s') } else { '' }
    $next = if ($null -ne $i.NextRunTime) { $i.NextRunTime.ToString('s') } else { '' }
    [pscustomobject]@{task=$t.TaskName;state=[string]$t.State;action=($actions -join ',');trigger=($times -join ' / ');
         last=$last;code=$i.LastTaskResult;next=$next;mode=[string]$t.Principal.LogonType}
})
ConvertTo-Json -InputObject $items -Compress
"""


def terminal_failure(job):
    # SCHED_S_TASK_HAS_NOT_RUN is normal immediately after registration.
    return job["state"] == "Ready" and job["code"] not in (0, 0x41303)


def inventory_windows():
    payload = subprocess.check_output(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", PS], timeout=50
    )
    rows = json.loads(payload.decode("utf-8-sig"))
    for r in rows:
        name = r["task"]
        expected, purpose = JOBS.get(
            name,
            (
                JOBS["ResearchHub-AlphaDB-Observation-*"]
                if name.startswith("ResearchHub-AlphaDB-Observation-")
                else ("", "待登记")
            ),
        )
        r.update(matched=bool(expected) and expected == r["action"], purpose=purpose)
    return sorted(rows, key=lambda r: r["task"])


def text(x):
    if x is None:
        return ""
    if isinstance(x, (list, tuple, set)):
        return "|".join(str(k) for k in x)
    return str(x)


def write(path, records):
    if not records:
        # Absence is a snapshot result too. Never reuse a prior Windows or
        # overseas inventory just because this scan produced no rows.
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(records[0]))
        w.writeheader()
        for r in records:
            row = {k: text(v) for k, v in r.items()}
            w.writerow(
                {
                    k: "'" + v if v.lstrip().startswith(("=", "+", "-", "@")) else v
                    for k, v in row.items()
                }
            )


def observation(path):
    names = set()
    if path:
        # Read only literal lists, never import the external controller.
        for node in ast.parse(path.read_text("utf8")).body:
            if (
                isinstance(node, ast.Assign)
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id
                in {"CLOSE_MARKETS", "FINANCIAL", "SETTLE", "PIT", "PG", "VIEWS"}
            ):
                items = ast.literal_eval(node.value)
                if not isinstance(items, list) or not all(
                    isinstance(t, str) for t in items
                ):
                    raise ValueError("unexpected observation configuration")
                names.update(items)
    return names


def db_shapes(q, targets):
    q.execute(
        """SELECT n.nspname||'.'||c.relname,c.relkind,a.attname,
        format_type(a.atttypid,a.atttypmod),a.attnotnull,col_description(c.oid,a.attnum),
        obj_description(c.oid,'pg_class'),a.attnum FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
        WHERE c.relkind IN ('r','p','v','m','f') AND
        (n.nspname||'.'||c.relname=ANY(%s) OR n.nspname='rawdata' OR n.nspname IN
        ('kenfrench','overseas_local','jkp_personal')) ORDER BY 1,a.attnum""",
        (sorted(targets),),
    )
    shape = defaultdict(dict)
    for name, kind, col, typ, nn, comment, desc, idx in q:
        shape[name][col] = dict(
            kind=kind,
            position=idx,
            db_type=typ,
            not_null=nn,
            db_comment=comment or "",
            table_comment=desc or "",
        )
    q.execute(
        """SELECT n.nspname||'.'||c.relname, i.indisprimary,
        array_agg(a.attname order by k.pos)
        FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(num,pos)
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.num
        WHERE n.nspname||'.'||c.relname=ANY(%s)
        AND k.pos<=i.indnkeyatts AND i.indisunique AND i.indisvalid
        AND i.indpred IS NULL AND i.indexprs IS NULL GROUP BY 1,2,i.indexrelid ORDER BY 1,2 DESC""",
        (sorted(targets),),
    )
    keys = defaultdict(list)
    for rel, primary, cols in q:
        keys[rel].append((primary, cols))
    q.execute("""SELECT DISTINCT v.relname,n.nspname||'.'||b.relname FROM pg_class v
        JOIN pg_rewrite r ON r.ev_class=v.oid JOIN pg_depend d ON d.objid=r.oid
        JOIN pg_class b ON b.oid=d.refobjid JOIN pg_namespace n ON n.oid=b.relnamespace
        WHERE v.relnamespace='rawdata'::regnamespace AND v.relkind IN ('v','m')
        AND d.classid='pg_rewrite'::regclass AND d.refclassid='pg_class'::regclass
        AND v.oid<>b.oid ORDER BY 1,2""")
    upstream = defaultdict(list)
    for tbl, source in q:
        upstream[tbl].append(source)
    return shape, keys, upstream


def targets(item):
    if "target" in item:
        return item["target"]
    table = str(item["table"])
    return table if "." in table else f"{item['source']}.{table}"


def normalize(typ):
    t = re.sub(r"\s+", "", str(typ).lower())
    for a, b in [
        ("charactervarying", "varchar"),
        ("doubleprecision", "float8"),
        ("timestampwithouttimezone", "timestamp"),
        ("timestampwithtimezone", "timestamptz"),
        ("decimal", "numeric"),
    ]:
        t = t.replace(a, b)
    return {
        "int": "integer",
        "int4": "integer",
        "int8": "bigint",
        "bool": "boolean",
        "float": "float8",
    }.get(t, t)


def type_status(declared, actual):
    if not actual:
        return "missing"
    if not declared:
        return "db_only"
    left, right = normalize(declared), normalize(actual)
    if left == right:
        return "same"

    def match(t):
        return re.fullmatch(r"numeric\((\d+),(\d+)\)", t)

    if match(left) and match(right):
        p, s = map(int, match(left).groups())
        q, d = map(int, match(right).groups())
        if d < s:
            return "smaller_scale"
        return "smaller_integer_capacity" if q - d < p - s else "wider"
    if left.startswith("varchar(") and right.startswith("varchar("):
        return "wider" if int(right[8:-1]) >= int(left[8:-1]) else "shorter"
    return "review"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--released", type=Path, help="JSON generated in a clean release checkout"
    )
    parser.add_argument("--windows", action="store_true")
    parser.add_argument(
        "--observation", type=Path, help="local ob_periods.py, parsed as data"
    )
    a = parser.parse_args(argv)
    a.out.mkdir(exist_ok=True, parents=True)
    from scripts.generate_entrypoint_inventory import inventory
    from alphahome.common.task_system import UnifiedTaskFactory as Factory
    from alphahome.gui.services import daily_update_service as gui
    from alphahome.features import FeatureRegistry
    from alphahome.governance.local import snapshot

    inv = inventory()
    current = Factory._task_registry
    released = json.loads(a.released.read_text("utf-8-sig")) if a.released else None
    upstream_names = (
        {t["name"] for t in released["tasks"] + released["features"]}
        if released
        else set()
    )
    docs = json.loads(
        (ROOT / "docs/architecture/entrypoint-inventory.json").read_text("utf-8-sig")
    )
    documented = {t["name"] for t in docs["tasks"] + docs["features"]}
    win = inventory_windows() if a.windows else []
    running = {j["task"] for j in win if j["state"] != "Disabled" and j["matched"]}
    write(a.out / "schedule.csv", win)
    expiry = observation(a.observation)
    assigned = defaultdict(list)
    for tag, suffix in [
        ("Option-Concepts", "option_concepts"),
        ("Margin-Funds", "margin_funds"),
    ]:
        key = f"AlphaHome-Tushare-{tag}-Daily"
        unit = ROOT / f"scripts/maintenance/install_tushare_{suffix}.py"
        if unit.exists() and key in running:
            module = importlib.import_module(
                "scripts.maintenance.install_tushare_" + suffix
            )
            for name in module.TASKS:
                assigned[name].append(key)
    if "AlphaHome-KenFrench-P0-Monthly" in running:
        assigned["kenfrench_us_bill_monthly_return"].append(
            "RF maintained by KenFrench P0"
        )
    if not any(k.startswith("ResearchHub-AlphaDB-Observation-") for k in running):
        expiry = set()
    rates = gui._pit_cadences(Factory.get_tasks_by_type("pit"))
    rates.update(gui._feature_cadences(FeatureRegistry.discover()))
    items = inv["tasks"] + [dict(x, type="feature") for x in inv["features"]]
    owners = defaultdict(list)
    rules_path = ROOT / "docs/architecture/field-semantics.csv"
    with rules_path.open(encoding="utf-8-sig", newline="") as src:
        rows = list(csv.DictReader(src))
    semantics = {(s["target"], s["column"]): s for s in rows}
    if len(rows) != len(semantics):
        raise ValueError("duplicate field rule")
    for i in items:
        owners[targets(i)].append(i["name"])
    unavailable = []
    with snapshot(timeout=90) as q:
        shape, keys, upstream = db_shapes(q, owners)
        source_rows = []
        for view in ("overseas_local.inventory", "jkp_personal.inventory"):
            q.execute("select to_regclass(%s)", (view,))
            if q.fetchone()[0] is None:
                unavailable.append(view)
                continue
            q.execute("select has_table_privilege(%s, 'SELECT')", (view,))
            if not q.fetchone()[0]:
                unavailable.append(view)
                continue
            q.execute(
                "select family,product,section,frequency,measure,first_date,"
                f"last_date,rows,fields,nulls from {view} order by 1,2,3"
            )
            source_rows.extend(q.fetchall())
        ext = [
            dict(
                zip(
                    (
                        "group",
                        "product",
                        "section",
                        "frequency",
                        "measure",
                        "from",
                        "to",
                        "rows",
                        "fields",
                        "nulls",
                    ),
                    r,
                )
            )
            for r in sorted(source_rows, key=lambda row: row[:3])
        ]
    tasks = []
    fields = []
    exceptions = []
    for i in items:
        name = i["name"]
        ty = i["type"]
        obj = targets(i)
        cls = current.get(name)
        pk = list(getattr(cls, "primary_keys", None) or i.get("primary_keys", []))
        defs = getattr(cls, "schema_def", {}) or {}
        if not isinstance(defs, dict):
            defs = {}
        cols = shape.get(obj, {})
        time_col = getattr(cls, "date_column", None)
        cadence = (
            gui._collection_cadence(cls, name)
            if ty == "fetch"
            else rates.get(name, "non_workday" if ty == "factor" else "manual_only")
        )
        t = i.get("table", "")
        lineage = upstream.get(t, []) if ty == "fetch" else []
        problems = []
        if not cols:
            problems.append("target_absent")
        if pk and cols and not any(set(pk) == set(k) for _, k in keys.get(obj, [])):
            problems.append("check_unique_key")
        if time_col and time_col not in cols:
            problems.append("check_time_column")
        if ty == "fetch" and obj not in lineage:
            expected = "tushare." + t
            problems.append(
                "alternate_source"
                if lineage == [expected] and expected in owners
                else "review_rawdata_route"
            )
        if released and name not in upstream_names:
            problems.append("local_only")
        if name not in documented:
            problems.append("not_in_saved_inventory")
        if len(owners[obj]) > 1:
            problems.append("shared_target")
        missing = []
        type_diff = []
        for c in dict.fromkeys([*cols, *defs]):
            spec = defs.get(c, {})
            if not isinstance(spec, dict):
                spec = {}
            actual = cols.get(c, {})
            typ = spec.get("type", "")
            if c not in cols:
                missing.append(c)
            if typ and actual and normalize(typ) != normalize(actual["db_type"]):
                type_diff.append(c)
            if owners[obj][0] == name:
                fields.append(
                    dict(
                        target=obj,
                        producers=owners[obj],
                        column=c,
                        **{
                            k: semantics.get((obj, c), {}).get(k, "")
                            for k in ("meaning", "unit", "boundary")
                        },
                        type_status=type_status(typ, actual.get("db_type")),
                        declared_type=typ,
                        actual_type=actual.get("db_type"),
                        in_declared_key=c in pk,
                        is_time_key=c == time_col,
                        db_not_null=actual.get("not_null"),
                        db_comment=actual.get("db_comment"),
                        declared_comment=spec.get(
                            "comment", spec.get("description", "")
                        ),
                        declared=c in defs,
                        installed=c in cols,
                    )
                )
        if missing:
            problems.append("missing_columns")
        if type_diff:
            problems.append("review_types")
        tasks.append(
            dict(
                name=name,
                kind=ty,
                target=obj,
                gui=cadence,
                registered_windows_writers=assigned.get(name, []),
                temporary=name in expiry,
                declared_key=pk,
                db_keys=["+".join(k) for _, k in keys.get(obj, [])],
                date_column=time_col,
                rawdata_parents=lineage,
                columns=len(cols),
                missing=missing,
                type_review=type_diff,
                shared=owners[obj],
                in_release=name in upstream_names if released else None,
                in_saved_inventory=name in documented,
                description=getattr(cls, "description", "") if cls else "",
                source_module=i["module"],
                review=problems,
            )
        )
        for p in problems:
            exceptions.append(
                dict(
                    reason=p,
                    name=name,
                    target=obj,
                    details=(
                        missing
                        if p == "missing_columns"
                        else (
                            type_diff
                            if p == "review_types"
                            else (
                                lineage
                                if p in ("review_rawdata_route", "alternate_source")
                                else ""
                            )
                        )
                    ),
                )
            )
    write(a.out / "tasks.csv", tasks)
    write(a.out / "fields.csv", fields)
    write(a.out / "reviews.csv", exceptions)
    write(a.out / "extensions.csv", ext)
    write(
        a.out / "rawdata.csv",
        [
            dict(object=k, parents=upstream.get(k.split(".", 1)[1], []), columns=len(c))
            for k, c in shape.items()
            if k.startswith("rawdata.")
        ],
    )
    fetch = [t for t in tasks if t["kind"] == "fetch"]
    summary = dict(
        at=datetime.now().astimezone().isoformat(),
        tasks=inv["task_counts"],
        features=inv["feature_count"],
        objects=len(owners),
        fields=len(fields),
        curated_fields=sum(bool(r["meaning"]) for r in fields),
        unresolved_rules=sorted(
            ".".join(k)
            for k in semantics.keys() - {(r["target"], r["column"]) for r in fields}
        ),
        field_status=Counter(x["type_status"] for x in fields),
        db_comments=sum(bool(x["db_comment"]) for x in fields),
        any_comments=sum(
            bool(x["db_comment"] or x["declared_comment"]) for x in fields
        ),
        rawdata=sum(n.startswith("rawdata.") for n in shape),
        gui_fetch=Counter(t["gui"] for t in fetch),
        source_count=len({t["source"] for t in inv["tasks"] if t["type"] == "fetch"}),
        windows=len(win),
        enabled=sum(j["state"] != "Disabled" for j in win),
        unmatched_actions=[j["task"] for j in win if not j["matched"]],
        failed_last=[j["task"] for j in win if terminal_failure(j)],
        not_yet_run=[j["task"] for j in win if j["code"] == 0x41303],
        explicit_fetch_targets=sum(
            bool(t["registered_windows_writers"]) for t in fetch
        ),
        observation_fetch=sum(t["temporary"] for t in fetch),
        overlap=[
            t["name"]
            for t in fetch
            if t["registered_windows_writers"] and t["temporary"]
        ],
        review=Counter(p["reason"] for p in exceptions),
        extension_sections=len(ext),
        unavailable_inventories=unavailable,
        extension_products=len({(r["group"], r["product"]) for r in ext}),
        saved=docs["task_counts"],
        released=released["task_counts"] if released else None,
    )
    (a.out / "summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), "utf8"
    )
    payload = {"summary": summary}
    for name in ("tasks", "fields", "schedule", "extensions", "rawdata", "reviews"):
        if name == "schedule" and not win:
            payload[name] = []
            continue
        with (a.out / (name + ".csv")).open(encoding="utf-8-sig", newline="") as source:
            payload[name] = list(csv.DictReader(source))
    html = Path(__file__).with_name("operating_inventory.html").read_text("utf8")
    values = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace(
        "<", r"\u003c"
    )
    (a.out / "index.html").write_text(html.replace("/*INVENTORY*/", values), "utf8")
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
