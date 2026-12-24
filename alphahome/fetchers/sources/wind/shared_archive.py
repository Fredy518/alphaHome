"""Read only the macro project's published, checksummed Wind archives. No provider API."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import hashlib
from io import BytesIO
import json
import math
import os
from pathlib import Path
import re

from openpyxl import load_workbook

DEFAULT_DIRECTORY = Path(
    r"D:\TradeHome\个人投资框架\06_研究验证\宏观周期观察\流水线\wind_updates"
)
P1 = {
    "S0031550": ("波罗的海干散货指数(BDI)", "日", ""),
    "S0000066": ("中国:中国出口集装箱运价指数:综合指数", "周", "1998年1月1日=1000"),
    "M0000561": ("中国:产成品存货:规模以上工业企业:同比", "月", "%"),
    "M0000557": ("中国:利润总额:规模以上工业企业:累计同比", "月", "%"),
    "NH0200.NHF": ("南华工业品指数", "日", "点"),
}
CURVE = {"M1004263", "M1004271", "S0059771", "S0059773", "S0059774", "S0059776"}
MONTH = {"G0002323", "G0002324", "M0001622", "M6179492", "M6179495"}
ALL = set(P1) | CURVE | MONTH
MONTHLY = MONTH | {"M0000561", "M0000557"}
GROUPS = {"all": ALL, "monthly": MONTHLY, "daily": ALL - MONTHLY}
FILENAME = re.compile(
    r"Wind统一刷新_(all|monthly|daily)_(\d{8})_(\d{8}T\d{12})_原频率\.json"
)
LOCK = "SELECT pg_advisory_xact_lock(hashtext('wind.shared_archive'))"


def directory():
    return Path(os.environ.get("ALPHAHOME_WIND_SHARED_DIR", DEFAULT_DIRECTORY))


def sha(data):
    return hashlib.sha256(data).hexdigest()


@dataclass
class Archive:
    filename: str
    fingerprint: str
    cutoff: date
    observed: datetime | None
    books: dict
    rows: list


def checked_file(folder, name, expected):
    if (
        not name
        or Path(name).name != name
        or ":" in name
        or (folder / name).resolve().parent != folder.resolve()
    ):
        raise ValueError("Invalid local archive member")
    data = (folder / name).read_bytes()
    if sha(data) != expected:
        raise ValueError(f"Checksum mismatch: {name}")
    return data


def verify_workbook(content, series, observations):
    # Cached values only. openpyxl cannot trigger a Wind refresh.
    reader = load_workbook(
        BytesIO(content), data_only=True, read_only=True, keep_links=False
    )
    try:
        rows = list(reader.active.values)
    finally:
        reader.close()
    columns = {}
    if set(series) == {"NH0200.NHF"}:
        formulas = load_workbook(
            BytesIO(content), data_only=False, read_only=True, keep_links=False
        )
        try:
            formula = str(formulas.active["A1"].value)
            if 'WSD("NH0200.NHF","close",' not in formula:
                raise ValueError("Missing WSD identity")
        finally:
            formulas.close()
        columns["NH0200.NHF"] = 1
    else:
        for code in series:
            if rows[5].count(code) != 1:
                raise ValueError(f"{code} workbook ID missing or duplicated")
            j = rows[5].index(code)
            title, freq, unit = series[code]
            if (
                rows[2][j] != title
                or (rows[4][j] or "") != unit
                or not (
                    rows[3][j] == freq or (code == "S0000066" and rows[3][j] == "日")
                )
            ):
                raise ValueError(f"{code} workbook metadata mismatch")
            columns[code] = j
        rows = rows[9:]
    index = {}
    for row in rows:
        if row[0] is None:
            continue
        stamp = date.fromisoformat(str(row[0])[:10])
        if stamp in index:
            raise ValueError("Duplicate workbook date")
        index[stamp] = row
    for code, j in columns.items():
        for day, x in observations[code].items():
            val = index[day][j]
            if type(val) not in (int, float) or not math.isclose(
                val, x, rel_tol=0, abs_tol=1e-7
            ):
                raise ValueError(f"{code} {day} disagrees with workbook")


def read_archive(path, definitions, *, seed_sha=None):
    raw = path.read_bytes()
    fingerprint = sha(raw)
    doc = json.loads(raw.decode("utf-8-sig"))
    if seed_sha is not None:
        if fingerprint != seed_sha:
            raise ValueError("Unexpected historical source")
        expected = set(doc["series"]) & ALL
        books = {doc["source_file"]: doc["source_sha256"]}
        observed = None
        cutoff = date.fromisoformat(doc["extracted_at"])
        receipt = None
    else:
        match = FILENAME.fullmatch(path.name)
        if not match:
            raise ValueError("Unexpected publication filename")
        expected = GROUPS[match[1]]
        cutoff = date.fromisoformat(doc["requested_end"])
        observed = datetime.fromisoformat(doc["extracted_at"])
        if (
            not observed.tzinfo
            or cutoff > observed.date()
            or observed > datetime.now().astimezone() + timedelta(minutes=5)
            or cutoff != date.fromisoformat(match[2])
        ):
            raise ValueError("Invalid archive date")
        if doc["source_file"] != f"刷新核对_{match[1]}_{match[2]}_{match[3]}.json":
            raise ValueError("Receipt and archive disagree")
        receipt = json.loads(
            checked_file(path.parent, doc["source_file"], doc["source_sha256"])
        )
        books = doc["workbook_sha256"]
    if not expected or expected != (ALL & set(doc["series"])):
        raise ValueError("Incomplete shared archive")
    by_book = defaultdict(dict)
    observations = {}
    output = []
    for code in sorted(expected):
        s = doc["series"][code]
        name = s["source_file"]
        meta = (s["name"], s["frequency"], s["unit"] or "")
        if meta != definitions[code]:
            raise ValueError(f"Metadata mismatch for {code}")
        by_book[name][code] = meta
        values = {}
        for item in s["observations"]:
            d = date.fromisoformat(item["period_end"])
            value = item["value"]
            if (
                d > cutoff
                or d in values
                or type(value) not in (int, float)
                or not math.isfinite(value)
                or value == -999999
                or (code in MONTHLY and (d + timedelta(days=1)).day != 1)
                or (code not in MONTHLY and value <= 0)
                or (code in {"G0002323", "G0002324", "M0001622"} and value <= 0)
            ):
                raise ValueError(f"Invalid {code} observation on {d}")
            if code in {"M0000557", "M0000561"} and d.month == 1 and value == 0:
                raise ValueError("Unverified industrial January placeholder")
            values[d] = float(value)
            output.append((code, d, float(value), name))
        if not values or len(values) != s["count"]:
            raise ValueError(f"Count mismatch for {code}")
        if receipt is not None:
            r = receipt[code]
            if (
                r["issue"]
                or r["source"] != name
                or r["count"] != len(values)
                or r["latest"] != max(values).isoformat()
            ):
                raise ValueError(f"Failed upstream check for {code}")
        observations[code] = values
    if CURVE & expected and (
        not CURVE <= expected or len({frozenset(observations[c]) for c in CURVE}) != 1
    ):
        raise ValueError("Unbalanced credit curve dates")
    for name, items in by_book.items():
        content = checked_file(path.parent, name, books[name])
        verify_workbook(content, items, observations)
    return Archive(
        path.name, fingerprint, cutoff, observed, {n: books[n] for n in by_book}, output
    )


async def definitions(conn):
    result = {
        r["code"]: (r["title"], "月" if r["code"] in MONTH else "日", r["unit"] or "")
        for r in await conn.fetch(
            "SELECT code,title,unit FROM wind.p0_definition WHERE api='EDB'"
        )
    }
    p1 = {
        r["code"]: (r["title"], r["frequency"], r["unit"] or "")
        for r in await conn.fetch("SELECT * FROM wind.p1_definition")
    }
    if set(result) != CURVE | MONTH or p1 != P1:
        raise ValueError("Shared indicator registry mismatch")
    return result | p1


def pending_files(folder, known):
    if not folder.is_dir():
        raise FileNotFoundError(f"Missing shared archive directory: {folder}")
    pending = []
    for p in folder.glob("Wind统一刷新_*_原频率.json"):
        match = FILENAME.fullmatch(p.name)
        if not match:
            raise ValueError(f"Unknown archive format: {p.name}")
        if p.name in known:
            if sha(p.read_bytes()) != known[p.name]:
                raise ValueError(f"Previously imported file changed: {p.name}")
        else:
            pending.append((match[3], p))
    return [p for _, p in sorted(pending)]


async def ingest(conn, pack):
    """Caller supplies a transaction. Unique reservation and data commit together."""
    await conn.execute(LOCK)
    previous = await conn.fetchrow(
        "SELECT sha256 FROM wind.shared_archive WHERE archive_file=$1 OR sha256=$2",
        pack.filename,
        pack.fingerprint,
    )
    if previous:
        if previous["sha256"] != pack.fingerprint:
            raise ValueError("Previously imported archive changed")
        return {"p0": 0, "p1": 0, "review": 0, "skipped": True}
    await conn.execute("""CREATE TEMP TABLE IF NOT EXISTS shared_stage(
        code text,obs_date date,value double precision,source text,
        PRIMARY KEY(code,obs_date)) ON COMMIT DROP""")
    await conn.execute("TRUNCATE pg_temp.shared_stage")
    await conn.copy_records_to_table(
        "shared_stage", schema_name="pg_temp", records=pack.rows
    )
    result = await conn.fetchrow(
        """
      WITH facts AS (
        SELECT s.*, d.profile,d.unit,coalesce(o.value,p.value) AS prior,
           CASE WHEN s.value=0 AND s.code IN ('M6179492','M6179495') THEN 'ambiguous_zero'
                WHEN abs(s.value-coalesce(o.value,p.value))>1e-7 THEN 'different_value'
                END AS issue
        FROM pg_temp.shared_stage s
        LEFT JOIN wind.p0_definition d ON d.code=s.code AND d.api='EDB'
        LEFT JOIN wind.p0_observation o ON o.profile=d.profile AND o.obs_date=s.obs_date
          AND o.code=d.code AND o.field=d.field
        LEFT JOIN wind.p1_observation p ON p.code=s.code AND p.obs_date=s.obs_date
      ), held AS (
        INSERT INTO wind.shared_review(code,obs_date,value,previous_value,reason,source,archive_sha256)
        SELECT code,obs_date,value,prior,issue,source,$1 FROM facts WHERE issue IS NOT NULL
        RETURNING 1
      ), inserted0 AS (
        INSERT INTO wind.p0_observation(profile,obs_date,code,field,value,unit,source,observed_at)
        SELECT profile,obs_date,code,code,value,unit,source,$2::timestamptz FROM facts
        WHERE profile IS NOT NULL AND prior IS NULL AND issue IS NULL RETURNING 1
      ), inserted1 AS (
        INSERT INTO wind.p1_observation(code,obs_date,value,source,observed_at,archive_sha256)
        SELECT code,obs_date,value,source,$2::timestamptz,$1 FROM facts
        WHERE profile IS NULL AND prior IS NULL AND issue IS NULL RETURNING 1
      )
      SELECT (SELECT count(*) FROM inserted0) AS p0,(SELECT count(*) FROM inserted1) AS p1,
             (SELECT count(*) FROM held) AS review
    """,
        pack.fingerprint,
        pack.observed,
    )
    await conn.execute(
        """INSERT INTO wind.shared_archive
        (sha256,archive_file,requested_end,observed_at,workbooks,codes,source_rows,added_p0,added_p1,review_rows)
        VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7,$8,$9,$10)""",
        pack.fingerprint,
        pack.filename,
        pack.cutoff,
        pack.observed,
        json.dumps(pack.books, ensure_ascii=False),
        sorted({r[0] for r in pack.rows}),
        len(pack.rows),
        result["p0"],
        result["p1"],
        result["review"],
    )
    return dict(result, skipped=False)
