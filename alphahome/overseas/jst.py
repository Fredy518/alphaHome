"""Jordà–Schularick–Taylor country years. Local, non-commercial use only."""

import csv
import json
import re
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from zipfile import ZipFile

import numpy as np
import pandas as pd
import requests
from bs4 import BeautifulSoup
from openpyxl import load_workbook

from .panels import check, part
from .sources import asset, digest, now, read, save

HOME = "https://www.macrohistory.net/database"
LICENSE = HOME + "/licence-terms/"
LICENSE_TEXT = "fcb3d47d0136be6ccfe3d9ab9f55c77fcd96175317e4e5291b758584033256ee"
BASELINE = "b0ebb74a8d1b5b1bc9033fc46a6dcc578736afff8ce1e1086b7840f2649e79b3"
COUNTRIES = {
    "AUS",
    "BEL",
    "CAN",
    "CHE",
    "DEU",
    "DNK",
    "ESP",
    "FIN",
    "FRA",
    "GBR",
    "IRL",
    "ITA",
    "JPN",
    "NLD",
    "NOR",
    "PRT",
    "SWE",
    "USA",
}
RETURNS = ["eq_tr", "bond_tr", "bill_rate", "housing_tr"]
TEXT = {"country", "iso", "peg_type", "peg_base"}
FLAGS = [
    "crisisJST",
    "crisisJST_old",
    "peg",
    "peg_strict",
    "eq_tr_interp",
    "eq_dp_interp",
    "eq_capgain_interp",
    "rent_ipolated",
    "housing_capgain_ipolated",
]
KEY = ["iso", "year"]
ALIASES = {
    "crisisJST": "crisis_jst",
    "crisisJST_old": "crisis_jst_old",
    "JSTtrilemmaIV": "jst_trilemma_iv",
}
with Path(__file__).with_name("jst_fields.csv").open(encoding="utf-8-sig") as f:
    DICT = [
        dict(row, column=ALIASES.get(row["field"], row["field"]))
        for row in csv.DictReader(f)
    ]
FIELDS = [r["field"] for r in DICT]
VIEWS = (
    "jst_versions",
    "jst_history",
    "jst_country_year",
    "jst_crises",
    "jst_returns",
    "jst_dictionary",
    "jst_changes",
)


def links(html):
    pairs = {}
    for a in BeautifulSoup(html, "html.parser").select("a[href]"):
        url = urljoin(HOME, a["href"])
        u = urlsplit(url)
        m = re.fullmatch(r"/app/download/\d+/JSTdatasetR(\d+)\.(dta|xlsx)", u.path)
        if not m:
            continue
        check(
            (u.scheme, u.netloc) == ("https", "www.macrohistory.net"),
            "JST unexpected host",
        )
        key = (int(m[1]), m[2])
        check(pairs.setdefault(key, url) == url, "ambiguous JST asset")
    check(bool(pairs), "missing JST release")
    release = max(k[0] for k in pairs)
    check(
        release >= 6 and all((release, k) in pairs for k in ("dta", "xlsx")),
        "incomplete JST release",
    )
    return release, {k: pairs[release, k] for k in ("dta", "xlsx")}


def check_license(blob):
    text = " ".join(
        " ".join(BeautifulSoup(blob, "html.parser").stripped_strings).split()
    )
    start = text.find("CREATIVE COMMONS ATTRIBUTION-")
    stop = text.find("SPONSORS", start)
    check(
        0 <= start < stop and digest(text[start:stop].strip().encode()) == LICENSE_TEXT,
        "JST terms changed, review before acquisition",
    )


def excel(blob):
    with ZipFile(BytesIO(blob)) as z:
        check(
            sum(x.file_size for x in z.infolist()) < 64 * 1024**2, "JST workbook size"
        )
    book = load_workbook(
        BytesIO(blob), read_only=True, data_only=False, keep_links=False
    )
    try:
        check(len(book.sheetnames) == 1, "JST sheet count")
        sheet = book.worksheets[0]
        check(
            sheet.max_column == len(FIELDS) and sheet.max_row < 50001,
            "JST workbook dimensions",
        )
        rows = sheet.values
        return pd.DataFrame(rows, columns=next(rows))
    finally:
        book.close()


def reconcile(a, b):
    """Exact missingness including the literal peg base 'NA'. No forward filling."""
    for df in (a, b):
        check(list(df.columns) == FIELDS, "JST schema drift")
        check(
            df[KEY].notna().all().all() and not df.duplicated(KEY).any(),
            "JST duplicate or null key",
        )
        df.sort_values(KEY, inplace=True, ignore_index=True)
    check(len(a) == len(b), "JST file row mismatch")
    for k in FIELDS:
        if k in TEXT:
            left, right = [d[k].fillna("").astype(str).str.strip() for d in (a, b)]
            check(left.equals(right), "JST text disagreement " + k)
            a[k] = left.replace("", None)
        else:
            x, y = [
                pd.to_numeric(d[k], errors="raise").to_numpy(dtype=float)
                for d in (a, b)
            ]
            check(
                not np.isinf(x).any()
                and np.allclose(x, y, rtol=1e-10, atol=1e-12, equal_nan=True),
                "JST numeric disagreement " + k,
            )
    return a


def quality(df):
    check(
        set(df.iso) == COUNTRIES and df[["ifs", "country"]].notna().all().all(),
        "JST countries",
    )
    check(
        df.groupby("iso")[["ifs", "country"]].nunique().eq(1).all().all()
        and df.ifs.nunique() == len(COUNTRIES),
        "JST identifiers",
    )
    check(
        df.year.mod(1).eq(0).all()
        and df.year.min() == 1870
        and 2020 <= df.year.max() <= datetime.now(UTC).year,
        "JST year bounds",
    )
    check(
        len(df) == len(COUNTRIES) * (int(df.year.max()) - 1869),
        "JST incomplete country grid",
    )
    check(df.cpi.dropna().gt(0).all(), "JST CPI")
    for f in FLAGS:
        check(df[f].dropna().isin([0, 1]).all(), "JST flag " + f)
    check(
        set(df.peg_type.dropna()) <= {"PEG", "BASE", "FLOAT"}
        and set(df.peg_base.dropna()) <= {"GBR", "USA", "DEU", "HYBRID", "NA"},
        "JST peg codes",
    )
    complete = df[RETURNS].notna().all(axis=1)
    available = (
        df[RETURNS + ["cpi", "gdp", "tloans", "tmort", "crisisJST"]].notna().sum()
    )
    check(complete.sum() >= 1800 and df.crisisJST.sum() >= 80, "JST coverage loss")
    # Observed differences in equity components are retained as diagnostics.
    check(
        ((df.safe_tr - (df.bond_tr + df.bill_rate) / 2).abs().dropna() <= 1e-6).all(),
        "JST safe return",
    )
    check(
        (
            (df.housing_tr - df.housing_capgain - df.housing_rent_rtn).abs().dropna()
            <= 1e-6
        ).all(),
        "JST housing return",
    )
    return {
        "rows": len(df),
        "start": int(df.year.min()),
        "end": int(df.year.max()),
        "countries": df.iso.nunique(),
        "columns": len(FIELDS),
        "missing": int(df.isna().sum().sum()),
        "complete": int(complete.sum()),
        "crises": int(df.crisisJST.sum()),
        "old_crises": int(df.crisisJST_old.sum()),
        "coverage": {k: int(v) for k, v in available.items()},
        "equity_residual_gt_1pp": int(
            ((df.eq_tr - df.eq_capgain - df.eq_div_rtn).abs() > 0.01).sum()
        ),
    }


def parse(dta, xlsx):
    frame = reconcile(
        pd.read_stata(BytesIO(dta), convert_categoricals=False), excel(xlsx)
    )
    stats = quality(frame)
    if digest(dta) == BASELINE:
        check(
            (stats["rows"], stats["missing"], stats["complete"], stats["crises"])
            == (2718, 32608, 1846, 88),
            "JST R6 regression",
        )
    clean = frame.astype(object).where(frame.notna(), None)
    return clean.to_dict("records"), stats


def body(records):
    data = "".join(
        json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        + "\n"
        for row in records
    )
    return data.replace("\\", "\\\\").encode()


def approved_redirect(url, location):
    src = urlsplit(url)
    match = re.fullmatch(
        r"/app/download/(\d+)/(JSTdatasetR\d+\.(?:dta|xlsx))", src.path
    )
    dst = urlsplit(urljoin(url, location))
    check(
        match
        and src.netloc == "www.macrohistory.net"
        and src.scheme == "https"
        and dst.scheme == "https"
        and dst.netloc == "sfff5b3ac9317c4be.jimcontent.com"
        and re.fullmatch(
            r"/download/version/\d+/module/"
            + match[1]
            + "/name/"
            + re.escape(match[2]),
            dst.path,
        ),
        "JST unapproved delivery location",
    )
    return dst.geturl()


def download(url):
    # The publisher redirects both files to its own Jimdo site. Check before following.
    for hop in range(2):
        with requests.get(
            url, timeout=(12, 80), stream=True, allow_redirects=False
        ) as response:
            if hop == 0 and response.is_redirect:
                url = approved_redirect(url, response.headers["Location"])
                continue
            response.raise_for_status()
            check(response.status_code == 200, "JST unexpected HTTP status")
            buf = BytesIO()
            for chunk in response.iter_content(65536):
                check(buf.tell() + len(chunk) < 16 * 1024**2, "JST source too large")
                buf.write(chunk)
            check(buf.tell(), "JST empty response")
            return buf.getvalue()
    raise ValueError("JST redirect limit")


def stage(root, run):
    # Pin the reviewed terms before collecting the two data files.
    terms = download(LICENSE)
    check_license(terms)
    listing = download(HOME)
    version, urls = links(listing)
    blobs = {ext: download(url) for ext, url in urls.items()}
    observed = now()
    records, stats = parse(blobs["dta"], blobs["xlsx"])
    aux = {}
    for key, url, blob, ext in (
        ("terms", LICENSE, terms, ".html"),
        ("listing", HOME, listing, ".html"),
        ("xlsx", urls["xlsx"], blobs["xlsx"], ".xlsx"),
    ):
        aux[key] = dict(asset(root, blob, ext), url=url)
    meta = dict(
        asset(root, blobs["dta"], ".dta"),
        product="macrohistory",
        observed=observed,
        url=urls["dta"],
        aux=aux,
        license="CC BY-NC-SA 4.0",
        use="personal_noncommercial",
        terms_sha=LICENSE_TEXT,
        quality=stats,
        release=version,
        citations=[
            "Jordà, Schularick & Taylor (2017)",
            "Jordà et al. (2019)",
            "Jordà et al. (2021)",
        ],
    )
    piece = part(
        root,
        body(records),
        len(records),
        f"{stats['start']}-12-31",
        f"{stats['end']}-12-31",
        stats["missing"],
        len(FIELDS),
    )
    block = {
        "name": "country_year",
        "freq": "A",
        "measure": "records",
        "fields": FIELDS,
        "parts": [piece],
        "dictionary": DICT,
    }
    item = {"group": "jst", "source": meta, "version": f"R{version}", "blocks": [block]}
    save(run / "plan" / "jst" / "macrohistory.json", item)
    save(run / "jst_quality.json", stats)


def check_access(q):
    q.execute("""select obj_description(n.oid,'pg_namespace'),n.nspowner=current_user::regrole,
         not exists (select 1 from pg_roles r where r.rolcanlogin and not r.rolsuper
            and r.oid<>n.nspowner and has_schema_privilege(r.oid,n.oid,'usage'))
         from pg_namespace n where nspname='overseas_local'""")
    check(
        q.fetchone() == ("alphahome:laptop-only:v1", True, True),
        "JST unexpected reader or namespace",
    )
    q.execute("""select current_setting('alphahome.mirror_source',true)='on',
              not exists(select from pg_stat_replication),
              not exists(select from pg_replication_slots where database=current_database()
              and slot_type='logical' and (active or wal_status is distinct from 'lost'))
              """)
    check(q.fetchone() == (True, True, True), "JST review replication scope")


def ddl():
    fields = []
    for field in DICT:
        key, col = field["field"], field["column"]
        check(
            all(re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", s) for s in [key, col]),
            "invalid JST field",
        )
        sqltype = (
            "text"
            if key in TEXT
            else "numeric::integer"
            if key in FLAGS + ["year", "ifs"]
            else "double precision"
        )
        fields.append(f"(i.payload->>'{key}')::{sqltype} AS {col}")
    return (
        Path(__file__)
        .with_name("jst.sql")
        .read_text("utf8")
        .replace("__JST_FIELDS__", ",\n".join(fields))
    )


def install(q):
    q.execute(
        """select relname from pg_class where relnamespace='overseas_local'::regnamespace
              and relname=any(%s)""",
        (list(VIEWS),),
    )
    seen = {r[0] for r in q.fetchall()}
    if not seen:
        q.execute(ddl())
        q.execute(
            "REVOKE ALL ON "
            + ",".join("overseas_local." + v for v in VIEWS)
            + " FROM PUBLIC"
        )
    else:
        check(seen == set(VIEWS), "partial JST schema")


def verify(q, expected=None):
    """Validate publication, including typed values, in the writer's transaction."""
    check_access(q)
    q.execute("""select e.edition_id, e.descriptor, e.raw_sha, e.source_version
          from overseas_local.latest e where e.family='jst' and e.product='macrohistory'""")
    current = q.fetchone()
    check(current, "JST missing")
    eid, meta, sha, release = current
    hashes = {sha, *[v["sha"] for v in meta["aux"].values()]}
    q.execute(
        """select count(*) from overseas_local.asset
                 where sha=any(%s) and sha=encode(sha256(content),'hex')""",
        (list(hashes),),
    )
    check(q.fetchone() == (4,), "JST original assets")
    q.execute("select * from overseas_local.jst_country_year order by iso,year")
    check(
        [x.name for x in q.description][5:] == [f["column"] for f in DICT],
        "JST published fields",
    )
    rows = q.fetchall()
    check(
        rows
        and all(
            r[0] == eid and r[1] == release and r[2] <= r[3] and r[4] is None
            for r in rows
        ),
        "JST vintage mismatch",
    )
    data = [dict(zip(FIELDS, r[5:], strict=True)) for r in rows]
    check(
        len({(r["iso"], r["year"]) for r in data}) == len(rows),
        "JST duplicate served key",
    )
    if expected is not None:
        check(data == expected, "JST served values differ")
    stats = quality(pd.DataFrame(data))
    check(stats == meta["quality"], "JST readback coverage")
    q.execute("""select count(*), count(*) filter(where nominal_return is not null),
              count(*) filter(where real_return is not null) from overseas_local.jst_returns""")
    n, available, real = q.fetchone()
    check(
        n == 4 * len(data) and available == sum(stats["coverage"][r] for r in RETURNS),
        "JST returns",
    )
    q.execute("select count(*) from overseas_local.jst_crises where crisis_start=1")
    check(q.fetchone() == (stats["crises"],), "JST crises")
    q.execute("select count(*) from overseas_local.jst_dictionary")
    check(q.fetchone() == (len(FIELDS),), "JST dictionary")
    return {
        "edition_id": eid,
        "release": release,
        "raw_sha": sha,
        "stats": stats,
        "returns": available,
        "real": real,
    }


def check_transition(old, records):
    old_keys = {(r["iso"], r["year"]): r for r in old}
    new_keys = {(r["iso"], r["year"]): r for r in records}
    check(not old_keys.keys() - new_keys.keys(), "JST removed keys")
    for k, previous in old_keys.items():
        check(
            previous["country"] == new_keys[k]["country"]
            and previous["ifs"] == new_keys[k]["ifs"],
            "JST country identity drift",
        )
    lost = {
        col: sum(
            r[col] is not None and new_keys[k][col] is None for k, r in old_keys.items()
        )
        for col in FIELDS
    }
    check(
        not any(
            lost[c] for c in [*RETURNS, "crisisJST", "cpi", "gdp", "tloans", "tmort"]
        ),
        "JST lost core history",
    )
    return {k: v for k, v in lost.items() if v}


def publish(q, root, run, item):
    from .warehouse import append

    check_access(q)
    meta = item["source"]
    check(
        meta["product"] == "macrohistory"
        and meta["license"] == "CC BY-NC-SA 4.0"
        and meta["use"] == "personal_noncommercial",
        "wrong JST contract",
    )
    aux = meta["aux"]
    blobs = {k: read(root, aux[k]) for k in ("xlsx", "listing", "terms")}
    check_license(blobs["terms"])
    release, urls = links(blobs["listing"])
    check(
        item["version"] == f"R{release}"
        and release == meta["release"]
        and urls["dta"] == meta["url"]
        and urls["xlsx"] == aux["xlsx"]["url"],
        "JST release drift",
    )
    records, stats = parse(read(root, meta), blobs["xlsx"])
    (block,) = item["blocks"]
    (piece,) = block["parts"]
    check(
        stats == meta["quality"]
        and block["dictionary"] == DICT
        and block["fields"] == FIELDS
        and piece["plain"] == digest(body(records)),
        "JST acquisition drift",
    )
    install(q)
    q.execute("""select edition_id,raw_sha,(descriptor->>'release')::int
          from overseas_local.edition where family='jst' and product='macrohistory' order by edition_id desc""")
    previous = q.fetchall()
    if previous:
        old_id, old_sha, old_release = previous[0]
        check(release >= old_release, "JST version regression")
        if old_sha == meta["sha"] and old_release == release:
            verify(q, records)
            return None, 0
        check(
            (meta["sha"], release) not in {r[1:] for r in previous}, "JST stale reissue"
        )
        q.execute(
            """select i.payload from overseas_local.member m join overseas_local.item i using(segment_id)
                     where m.edition_id=%s and m.section='country_year'""",
            (old_id,),
        )
        lost = check_transition([r[0] for r in q.fetchall()], records)
        save(run / "jst_review.json", {"previous": old_id, "missing": lost})
    for k, blob in blobs.items():
        q.execute(
            """insert into overseas_local.asset(sha,first_received,content)
                     values (%s,%s,%s) on conflict do nothing""",
            (aux[k]["sha"], meta["observed"], blob),
        )
    eid, n = append(q, root, run, item, "overseas_local")
    check(eid is not None, "unexpected JST deduplication")
    verify(q, records)
    return eid, n
