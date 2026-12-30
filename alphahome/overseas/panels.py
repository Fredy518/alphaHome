"""Offline wide panels. Preserve every original block and its original unit."""

import calendar
import csv
from datetime import date, datetime
import gzip
from functools import lru_cache
from io import BytesIO
import json
from pathlib import Path
import re
from zipfile import ZipFile

from .sources import digest, read, save, asset


def check(test, message):
    if not test:
        raise ValueError(message)


def part(root, content, rows, first, last, nulls, fields):
    blob = gzip.compress(content, compresslevel=2, mtime=0)
    return dict(
        asset(root, blob, ".copy.gz"),
        records=rows,
        first=first,
        last=last,
        nulls=nulls,
        fields=fields,
        plain=digest(content),
    )


@lru_cache(100000)
def date_key(text):
    if "/" in text:
        d = datetime.strptime(text, "%m/%d/%Y").date()
        return d.replace(day=calendar.monthrange(d.year, d.month)[1]).isoformat()
    if len(text) == 4:
        return date(int(text), 12, 31).isoformat()
    if len(text) == 6:
        y, m = int(text[:4]), int(text[4:])
        return date(y, m, calendar.monthrange(y, m)[1]).isoformat()
    return date.fromisoformat(text).isoformat()


def numeric(root, items, fields, fred=False):
    w = len(fields)
    period = None
    buf = bytearray()
    parts = []
    first = prev = ""
    count = nulls = 0
    missing = {"-99.99", "-999", "-999.00", "-999.0", "", "-99.990", "-99.9900"}
    for dt, values in items:
        check(dt > prev, f"unordered {dt} after {prev}")
        bucket = int(dt[:4]) // 10
        if period != bucket:
            if count:
                parts.append(part(root, bytes(buf), count, first, prev, nulls, w))
            buf.clear()
            first = dt
            period = bucket
            count = nulls = 0
        if len(values) == w + 1 and not values[-1]:
            values.pop()
        check(len(values) == w, f"width {len(values)} vs {w} on {dt}")
        if fred:
            vals = ["NULL" if s in ("", "NA", "NaN", ".", "N/A") else s for s in values]
        else:
            vals = ["NULL" if s in missing else s for s in values]
        nulls += vals.count("NULL")
        buf.extend((dt + "\t{" + ",".join(vals) + "}\n").encode("ascii"))
        prev = dt
        count += 1
    check(count > 0 and w > 0, "empty panel")
    parts.append(part(root, bytes(buf), count, first, prev, nulls, w))
    return parts


def french_panels(root, meta):
    with ZipFile(BytesIO(read(root, meta))) as z:
        lines = z.read(z.namelist()[0]).decode("latin1").splitlines()
    st = re.search(r"\b(\d{6})\s+(Bloomberg|CRSP)", lines[0])
    check(st is not None, lines[0])
    product = meta["product"]
    blocks = []
    start = 0
    for i, line in enumerate(lines + [""]):
        key = line.partition(",")[0].strip()
        if key.isdigit() and "," in line:
            if not start:
                start = i
            continue
        if not start:
            continue
        n = len(lines[start].split(",")) - 1
        width = len(lines[start].split(",")[0].strip())
        freq = {4: "Y", 6: "M", 8: "W" if product.endswith("weekly") else "D"}[width]
        headers = [h.strip() for h in lines[max(0, start - 6) : start] if h.strip()]
        labels = [x.strip() for x in headers[-1].split(",")[1:]]
        title = next(
            (
                h
                for h in reversed(headers)
                if re.match(
                    r"^(?:Average |Value[- ]|Equal[- ]|Equally[- ]|Number of|Sum of |Annual Factor)",
                    h,
                    re.I,
                )
                and " / " not in h
            ),
            None,
        )
        title = title or next(
            (h for h in reversed(headers) if not h.startswith(",")), ""
        )
        title = " ".join(title.split())
        if "breakpoints" in product:
            labels = (["nonpositive", "positive"] if n == 22 else ["count"]) + [
                f"p{j}" for j in range(5, 101, 5)
            ]
            measure = "breakpoints"
        elif "industry_portfolios" not in product and (
            n <= 1
            or re.fullmatch(
                r"factors_ff_(?:(?:developed|developed_ex_us|european|japanese|asia_pacific_ex_japan|north_american|emerging)_)?(?:3|5)_(?:weekly|daily|monthly)",
                product,
            )
        ):
            measure = "factor_pct"
        elif re.search(r"value[- ]?weight.*returns?\s*-", title, re.I):
            measure = "vw_pct"
        elif re.search(r"equal[- ]?weight.*returns?\s*-", title, re.I):
            measure = "ew_pct"
        elif "number of firms" in title.lower():
            measure = "firms"
        elif title.lower() in ("average firm size", "average market cap"):
            measure = "average_size"
        else:
            measure = "source"
        check(
            len(labels) == n and all(labels), f"header {start} {n} {headers[-1][:55]}"
        )
        quarantine = []

        def rows():
            for idx in range(start, i):
                raw = lines[idx].replace(" ", "").split(",")
                # The official TXT and CSV both miss one unidentifiable field.
                # Never shift positions or infer which portfolio was absent.
                if (
                    product == "factors_ff_25_size_and_net_share_issues_monthly"
                    and "accruals" in title.lower()
                    and "201107" <= raw[0] <= "201206"
                    and n == 35
                    and len(raw) == 35
                ):
                    quarantine.append(
                        dict(key=raw[0], line=idx + 1, reason="34 of 35 positions")
                    )
                    continue
                yield date_key(raw[0]), raw[1:]

        blocks.append(
            dict(
                name=f"b{len(blocks) + 1:02}",
                freq=freq,
                measure=measure,
                title=title,
                quarantine=quarantine,
                fields=labels,
                parts=numeric(root, rows(), labels),
            )
        )
        start = 0
    check(blocks, "no French sections")
    return st[1], blocks


def macro_panels(root, meta):
    name = meta["product"]
    blob = read(root, meta)
    is_md = "qd" not in name.lower()

    def files():
        if name.endswith(".zip"):
            with ZipFile(BytesIO(blob)) as z:
                for item in sorted(z.namelist()):
                    if item.lower().endswith(".csv") and not Path(item).name.startswith(
                        "."
                    ):
                        yield Path(item).name, z.read(item)
        else:
            yield name, blob

    blocks = []
    for fn, data in files():
        stamp = re.search(r"(\d{4})(?:-rev-|-|m)(\d\d?)", fn)
        vintage = f"{stamp[1]}-{int(stamp[2]):02}"
        lines = list(csv.reader(data.decode("utf-8-sig", errors="strict").splitlines()))
        fields = [x.strip() for x in lines[0][1:]]
        while fields and not fields[-1]:
            fields.pop()
        check(len(set(fields)) == len(fields) and all(fields), f"FRED labels {vintage}")
        ti = next(
            i
            for i, line in enumerate(lines[:5])
            if line and line[0].strip().lower().startswith("transform")
        )
        codes = [int(float(x)) for x in lines[ti][1 : 1 + len(fields)]]
        check(
            len(codes) == len(fields) and set(codes) <= set(range(1, 8)),
            f"tcodes {vintage}",
        )

        def rows():
            for line in lines[ti + 1 :]:
                if not any(x.strip() for x in line):
                    continue
                yield date_key(line[0].strip()), [x.strip() for x in line[1:]]

        blocks.append(
            dict(
                name=vintage,
                freq="M" if is_md else "Q",
                measure="level",
                title=fn,
                fields=fields,
                transform=codes,
                factors=lines[1][1:] if ti == 2 else [],
                parts=numeric(root, rows(), fields, True),
            )
        )
    check(
        blocks and len({b["name"] for b in blocks}) == len(blocks), "FRED duplication"
    )
    return max(b["name"] for b in blocks), blocks


def q_panels(root, meta):
    rows = list(csv.reader(read(root, meta).decode("utf-8-sig").splitlines()))
    cols = rows[0]
    check(cols[-6:] == ["R_F", "R_MKT", "R_ME", "R_IA", "R_ROE", "R_EG"], "q5 layout")
    f = meta["product"][3:]
    freq = dict(
        monthly="M", quarterly="Q", annual="Y", daily="D", weekly="W", weekly_w2w="W"
    )[f]

    def values():
        for r in rows[1:]:
            if not r:
                continue
            if cols[0] == "date":
                day = r[0].replace("-", "")
            elif len(cols) == 8:
                day = r[0] + f"{int(r[1]) * (3 if f == 'quarterly' else 1):02}"
            else:
                day = r[0]
            yield date_key(day), r[-6:]

    block = dict(
        name=f,
        fields=cols[-6:],
        freq=freq,
        measure="factor_pct",
        title=f,
        parts=numeric(root, values(), cols[-6:]),
    )
    return block["parts"][-1]["last"][:4], [block]


def build(root, run, group):
    errors = {}
    for f in sorted((run / group).glob("*.json")):
        out = run / "plan" / group / f.name
        meta = json.loads(f.read_text("utf8"))
        if (
            out.exists()
            and json.loads(out.read_text("utf8"))["source"]["sha"] == meta["sha"]
            and (
                group != "french"
                or "quarantine" in json.loads(out.read_text("utf8"))["blocks"][0]
            )
        ):
            continue
        try:
            version, blocks = {
                "french": french_panels,
                "fred": macro_panels,
                "q5": q_panels,
            }[group](root, meta)
            save(out, dict(group=group, source=meta, version=version, blocks=blocks))
        except Exception as ex:
            errors[f.name] = repr(ex)[:170]
    save(run / (group + "_errors.json"), errors)
    print(group, len(errors), list(errors.items())[:4], flush=True)
    if errors:
        raise ValueError("unresolved input sections")
