"""Kenneth French US P0 release. Exact decimal text, no derived monthly returns."""

from __future__ import annotations

import calendar
import csv
import hashlib
import io
import re
import time
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal

import requests

BASE = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
STEMS = {
    "ff3": "F-F_Research_Data_Factors",
    "ff5": "F-F_Research_Data_5_Factors_2x3",
    "mom": "F-F_Momentum_Factor",
    "size": "Portfolios_Formed_on_ME",
    "ind30": "30_Industry_Portfolios",
    "ind49": "49_Industry_Portfolios",
}
FILES = {
    (key, freq): stem
    + (("_Daily" if key == "size" else "_daily") if freq == "D" else "")
    + "_CSV.zip"
    for key, stem in STEMS.items()
    for freq in ("D", "M")
}
SIC = {"ind30": "Siccodes30.zip", "ind49": "Siccodes49.zip"}
ALL = (*FILES.values(), *SIC.values())
FACTOR = {"ff3": "Mkt-RF SMB HML RF", "ff5": "Mkt-RF SMB HML RMW CMA RF", "mom": "Mom"}
SIZE = [
    "<= 0",
    "Lo 30",
    "Med 40",
    "Hi 30",
    "Lo 20",
    "Qnt 2",
    "Qnt 3",
    "Qnt 4",
    "Hi 20",
    "Lo 10",
    *(f"Dec {i}" for i in range(2, 10)),
    "Hi 10",
]
START = {"ff5": ("19630701", "196307"), "mom": ("19261103", "192701")}
NUM = re.compile(r"-?\d+(?:\.\d{1,2})?")
SENTINELS = {Decimal("-99.99"), Decimal("-999")}
LIMIT = 16 * 1024 * 1024


def require(test, reason):
    if not test:
        raise ValueError(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def download(name):
    require(name in ALL, "unknown French file")
    for attempt in range(3):
        try:
            with requests.get(BASE + name, timeout=(12, 60), stream=True) as r:
                r.raise_for_status()
                require(r.url.startswith(BASE), "unexpected French host/path")
                data = bytearray()
                for chunk in r.iter_content(131072):
                    data.extend(chunk)
                    require(len(data) <= LIMIT, "oversized ZIP")
                return bytes(data)
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(3 * (attempt + 1))


def unpack(blob, suffix):
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        require(len(z.infolist()) == 1, "archive member count")
        entry = z.infolist()[0]
        require(
            entry.filename.lower().endswith(suffix) and entry.file_size <= 64 * 1024**2,
            "archive type/size",
        )
        return z.read(entry)


def definitions(blob, count):
    fields = {}
    for line in unpack(blob, ".txt").decode("latin1").splitlines():
        m = re.match(r"^\s*(\d{1,2})\s+(\w+)\s+(.+)", line)
        if m:
            require(int(m[1]) == len(fields) + 1 and m[2] not in fields, "SIC order")
            code = m[2]
            fields[code] = [m[3].strip(), []]
        elif line.strip():
            require(
                fields and re.match(r"^\s*\d{4}-\d{4}", line), "SIC definition format"
            )
            fields[code][1].append(line.strip())
    require(len(fields) == count, "SIC dimension")
    return fields


def period(key, freq):
    require(key.isdigit() and len(key) == (8 if freq == "D" else 6), "invalid period")
    y, m = int(key[:4]), int(key[4:6])
    return date(y, m, int(key[6:]) if freq == "D" else calendar.monthrange(y, m)[1])


def decode_value(s, measure):
    s = s.strip()
    require(NUM.fullmatch(s), "malformed number")
    if s.startswith("-") and Decimal(s) in SENTINELS:
        return None
    if measure == "N":
        require(s.isdigit(), "invalid firm count")
    elif measure == "AVG":
        require(not s.startswith("-"), "negative average size")
    elif s.startswith("-"):
        require(Decimal(s) >= -100, "return below -100 percent")
    return s


@dataclass
class Panel:
    source: str
    codes: list
    labels: list
    rows: dict

    def stats(self):
        n = len(self.codes) * len(self.rows)
        missing = sum(v.count(None) for v in self.rows.values())
        return dict(
            source=self.source,
            dates=len(self.rows),
            fields=len(self.codes),
            first=min(self.rows).isoformat(),
            last=max(self.rows).isoformat(),
            cells=n,
            missing=missing,
            valid=n - missing,
        )


def parse_file(name, lines, family, freq, dictionary):
    factor = family in FACTOR
    kind = "Daily" if freq == "D" else "Monthly"
    sections = (
        {"F": None}
        if factor
        else {
            "VW": f"Average Value Weighted Returns -- {kind}",
            "EW": f"Average Equal Weighted Returns -- {kind}",
        }
    )
    if not factor and freq == "M":
        if family == "size":
            sections["VW"] = "Average Value Weight Returns -- Monthly"
        sections.update(N="Number of Firms in Portfolios", AVG="Average Firm Size")
    result = {}
    for measure, title in sections.items():
        if factor:
            i = next(i for i, line in enumerate(lines) if line.startswith(","))
        else:
            found = [i for i, line in enumerate(lines) if line.strip() == title]
            require(len(found) == 1, f"{name} section {title}")
            i = found[0] + 1
        labels = [s.strip() for s in lines[i].split(",")[1:]]
        codes = (
            [re.sub(r"^([2-9])-Dec$", r"Dec \1", s) for s in labels]
            if family == "size"
            else labels
        )
        expected = (
            FACTOR[family].split()
            if factor
            else SIZE
            if family == "size"
            else list(dictionary)
        )
        require(codes == expected, f"{name} {measure} label mismatch")
        data = {}
        prev = date.min
        for r in csv.reader(lines[i + 1 :]):
            if not r or not any(x.strip() for x in r):
                break
            require(len(r) == len(codes) + 1, f"{name} invalid columns")
            t = period(r[0].strip(), freq)
            require(t > prev, f"{name} duplicate or unsorted date")
            prev = t
            v = [decode_value(x, measure) for x in r[1:]]
            if family == "size":
                require(
                    v[0] == ("0" if measure == "N" else None),
                    "inactive size group changed",
                )
                v = v[1:]
            if family != "ind49" or t >= date(1971, 3, 12):
                require(None not in v, f"{name} unexpected missing value {t} {measure}")
            data[t] = v
        if family == "size":
            codes, labels = codes[1:], labels[1:]
        start = START.get(family, ("19260701", "192607"))[freq == "M"]
        require(data and min(data) == period(start, freq), f"{name} history truncated")
        result[f"{family}.{freq}.{measure}"] = Panel(name, codes, labels, data)
    return result


def check_calendar(panels, vintage):
    end = period(vintage, "M")
    require(
        date(2026, 10, 31) <= end <= datetime.now(timezone.utc).date(),
        "invalid vintage",
    )
    for freq in ("D", "M"):
        base = panels[f"ff3.{freq}.F"].rows
        dates = list(base)
        if freq == "M":
            require(
                dates[-1] == end
                and len(dates) == (end.year - 1926) * 12 + end.month - 6,
                "missing month",
            )
        else:
            require(
                0 <= (end - dates[-1]).days <= 5
                and all(d.weekday() != 6 for d in dates),
                "bad daily calendar",
            )
            require(
                sum(d <= date(2026, 10, 31) for d in dates) == 26360,
                "daily history drift",
            )
            require(
                max((b - a).days for a, b in zip(dates, dates[1:]) if a.year >= 2026)
                <= 7,
                "unexpected trading gap",
            )
        for key, panel in panels.items():
            if key.split(".")[1] == freq:
                first = next(iter(panel.rows))
                require(
                    list(panel.rows) == [t for t in dates if t >= first],
                    f"{key} calendar drift",
                )
        for family in ("ind30", "ind49", "size"):
            vw = panels[f"{family}.{freq}.VW"].rows
            ew = panels[f"{family}.{freq}.EW"].rows
            for t in vw:
                require(
                    [v is None for v in vw[t]] == [v is None for v in ew[t]],
                    "VW/EW masks",
                )
                if freq == "M":
                    n = panels[f"{family}.M.N"].rows[t]
                    avg = panels[f"{family}.M.AVG"].rows[t]
                    require(
                        all(
                            (int(num) == 0) == (v is None) == (a is None)
                            for v, num, a in zip(vw[t], n, avg)
                        ),
                        "company count/missingness",
                    )
        five = panels[f"ff5.{freq}.F"].rows
        require(
            all(Decimal(v[-1]) == Decimal(base[t][-1]) for t, v in five.items()),
            "RF disagreement",
        )
    gaps = [
        abs(Decimal(panels["ff3.M.F"].rows[t][0]) - Decimal(row[0]))
        for t, row in panels["ff5.M.F"].rows.items()
    ]
    return dict(
        mkt_rf_months_different=sum(g != 0 for g in gaps),
        max_difference_bp=float(max(gaps) * 100),
    )


def parse(blobs):
    require(set(blobs) == set(ALL), "incomplete release")
    definitions_by_family = {
        key: definitions(blobs[name], int(key[3:])) for key, name in SIC.items()
    }
    panels, stamps = {}, set()
    for (family, freq), name in FILES.items():
        lines = unpack(blobs[name], ".csv").decode("utf-8-sig").splitlines()
        m = re.search(r"\b(\d{6}) CRSP database", lines[0])
        require(m, f"{name} CRSP version missing")
        stamps.add(m[1])
        panels.update(
            parse_file(name, lines, family, freq, definitions_by_family.get(family))
        )
    require(len(stamps) == 1, "mixed CRSP releases")
    version = stamps.pop()
    report = check_calendar(panels, version)
    report["panels"] = {k: p.stats() for k, p in panels.items()}
    return version, panels, definitions_by_family, report
