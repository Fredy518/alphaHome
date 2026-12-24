"""Public monthly index fundamentals. No broker connection or terminal required."""

import calendar
import hashlib
import math
import re
import subprocess
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup

SX = "https://stoxx.com/index/SXXP/factsheet/"
BASE = "https://www.msci.com/documents/10199/255599/"
SOURCES = {
    "SXXP": ("STOXX Europe 600", SX),
    "892400": ("MSCI ACWI", BASE + "msci-acwi-net.pdf"),
    "991000": ("MSCI World ex USA", BASE + "msci-world-ex-usa-index-net.pdf"),
    "891800": (
        "MSCI Emerging Markets",
        BASE + "msci-emerging-markets-index-usd-net.pdf",
    ),
}
FIELDS = ("pe", "pe_fwd", "pb", "dividend_pct", "pe_ex_negative", "pe_fwd_ex_negative")
COLUMNS = (
    "provider",
    "series_id",
    "index_name",
    "month_end",
    "as_of",
    *FIELDS,
    "source_url",
    "source_sha256",
    "observed_at",
    "source_last_modified",
)
SH = ZoneInfo("Asia/Shanghai")
MONTHS = "jan feb mar apr may jun jul aug sep oct nov dec".split()


def end_of_month(d):
    return d.replace(day=calendar.monthrange(d.year, d.month)[1])


def sheet_date(raw):
    month, day, year = raw.replace(",", "").split()
    return date(int(year), MONTHS.index(month.lower()[:3]) + 1, int(day)).isoformat()


def parse_stoxx(content):
    doc = BeautifulSoup(content, "html.parser")
    dates = {
        sheet_date(m)
        for t in doc.stripped_strings
        for m in re.findall(r"\(EUR, Price\), all data as of ([A-Za-z]+ \d+, \d{4})", t)
    }
    if len(dates) != 1:
        raise ValueError("Ambiguous STOXX reporting date")
    (table,) = [
        t
        for t in doc.select("table")
        if "Price/earnings incl. negative" in t.get_text()
    ]
    labels = " ".join(table.stripped_strings)
    if not re.search(
        r"Price/earnings incl\. negative Price/earnings excl\. negative Price/book Dividend yield .*Trailing Projected Trailing Projected ",
        labels,
    ):
        raise ValueError("STOXX header changed")
    (row,) = [
        s
        for s in table.select("tr")
        if " ".join(s.stripped_strings).startswith("STOXX Europe 600 ")
    ]
    nums = " ".join(row.stripped_strings).split()[3:]
    if len(nums) != 8:
        raise ValueError("Invalid STOXX data columns")
    pe, fwd, pe_ex, fwd_ex, pb, dy = map(float, nums[:6])
    return dict(
        name=SOURCES["SXXP"][0],
        as_of=dates.pop(),
        pe=pe,
        pe_fwd=fwd,
        pe_ex_negative=pe_ex,
        pe_fwd_ex_negative=fwd_ex,
        pb=pb,
        dividend_pct=dy,
    )


def parse_msci(series, content):
    if not content.startswith(b"%PDF"):
        raise ValueError("MSCI response is not a PDF")
    raw = subprocess.run(
        ["pdftotext", "-layout", "-f", "1", "-l", "1", "-", "-"],
        input=content,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=25,
        check=True,
    ).stdout.decode("utf8")
    lines = [" ".join(line.split()) for line in raw.splitlines()]
    text = "\n".join(lines)
    name = SOURCES[series][0]
    if not any(line.startswith(name + " Index (USD)") for line in lines[:12]):
        raise ValueError("MSCI benchmark title or currency changed")
    match = re.search(r"FUNDAMENTALS \(([A-Z]+ \d+, \d{4})\)", text)
    if not match:
        raise ValueError("MSCI reporting date missing")
    block = text[match.end() :].split("INDEX RISK", 1)[0]
    if "Div Yld (%) P/E P/E Fwd P/BV" not in block:
        raise ValueError("MSCI metric order changed")
    rows = [
        s
        for s in block.splitlines()
        if re.match("^" + re.escape(name) + r" -?\d+\.\d+ ", s)
    ]
    (line,) = rows
    if len(line[len(name) :].split()) != 12:
        raise ValueError("Unexpected MSCI column count")
    dy, pe, fwd, pb = map(float, line.split()[-4:])
    return dict(
        name=name, as_of=sheet_date(match[1]), pe=pe, pe_fwd=fwd, pb=pb, dividend_pct=dy
    )


def normalize(series, raw):
    name, url = SOURCES[series]
    sx = series == "SXXP"
    if raw["name"] != name or not (
        raw["url"] == url
        or (
            sx
            and re.fullmatch(
                r"https://stoxx\.com/index/sxxp/factsheet/20\d\d-\d\d/", raw["url"]
            )
        )
    ):
        raise ValueError("Unexpected source or benchmark")
    asof = date.fromisoformat(raw["as_of"])
    end = end_of_month(asof)
    ts = datetime.fromisoformat(raw["observed_at"])
    if ts.tzinfo is None or end >= ts.astimezone(SH).date() or (end - asof).days > 7:
        raise ValueError("Invalid or incomplete reporting month")
    if not re.fullmatch(r"[0-9a-f]{64}", raw["sha256"]):
        raise ValueError("Invalid digest")
    row = dict(
        provider="STOXX" if sx else "MSCI",
        series_id=series,
        index_name=name,
        month_end=end,
        as_of=asof,
        observed_at=ts,
        source_url=raw["url"],
        source_sha256=raw["sha256"],
        source_last_modified=parsedate_to_datetime(raw["last_modified"])
        if raw.get("last_modified")
        else None,
    )
    for f in FIELDS:
        v = raw.get(f)
        if f.endswith("_negative") and not sx:
            if v is not None:
                raise ValueError("No ex-negative field on MSCI sheet")
        elif (
            type(v) not in (int, float)
            or not math.isfinite(v)
            or not 0 < v <= (100 if f == "dividend_pct" else 1000)
        ):
            raise ValueError(f"Invalid {series} {f}: {v}")
        row[f] = v
    return row


def download(series):
    url = SOURCES[series][1]
    resp = requests.get(url, timeout=(8, 32))
    resp.raise_for_status()
    body = resp.content
    ts = datetime.now(timezone.utc).isoformat()
    row = parse_stoxx(body) if series == "SXXP" else parse_msci(series, body)
    return normalize(
        series,
        dict(
            **row,
            url=url,
            observed_at=ts,
            sha256=hashlib.sha256(body).hexdigest(),
            last_modified=resp.headers.get("Last-Modified"),
        ),
    )
