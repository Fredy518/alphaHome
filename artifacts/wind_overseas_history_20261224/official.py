"""Read only public factsheets, keep dated extracts separate from Wind."""

from pathlib import Path
import hashlib
import re
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
import requests
from bs4 import BeautifulSoup

D = Path(__file__).resolve().parent / "public"
D.mkdir(exist_ok=True)
SX = "https://stoxx.com/index/SXXP/factsheet/"
PDFS = dict(
    zip(
        ["MSCI ACWI", "MSCI World ex USA", "MSCI Emerging Markets", "HSTECH"],
        [
            "https://www.msci.com/documents/10199/255599/msci-acwi-net.pdf",
            "https://www.msci.com/documents/10199/255599/msci-world-ex-usa-index-net.pdf",
            "https://www.msci.com/documents/10199/255599/msci-emerging-markets-index-usd-net.pdf",
            "https://www.hsi.com.hk/api/wsit-hsi-ddoc-ea-public-website-proxy/v1/content/gcs/download?resource=%2Fpublic-website%2Fwebapp%2Ffactsheets%2Fen-hk%2Fhstech.pdf",
        ],
        strict=True,
    )
)


def get(url):
    r = requests.get(url, timeout=32)
    r.raise_for_status()
    return r.content, dict(
        url=url,
        observed_at=datetime.now(timezone.utc).isoformat(),
        sha256=hashlib.sha256(r.content).hexdigest(),
        last_modified=r.headers.get("Last-Modified"),
    )


def save(file, obj):
    with file.open("x", encoding="utf8") as fp:
        json.dump(obj, fp, ensure_ascii=False, indent=1, allow_nan=False)


def parse_date(s):
    return (
        datetime.strptime(s, "%B %d, %Y" if len(s.split()[0]) > 3 else "%b %d, %Y")
        .date()
        .isoformat()
    )


def stoxx(u):
    b, meta = get(u)
    doc = BeautifulSoup(b, "html.parser")
    dates = {
        parse_date(m)
        for s in doc.stripped_strings
        for m in re.findall(r"\(EUR, Price\), all data as of ([A-Za-z]+ \d+, \d{4})", s)
    }
    if len(dates) != 1:
        raise ValueError("Unexpected as-of date " + str(dates))
    (t,) = [
        t
        for t in doc.select("table")
        if "Projected" in t.get_text()
        and "Price/earnings incl. negative" in t.get_text()
    ]
    (row,) = [
        s
        for s in t.select("tr")
        if " ".join(s.stripped_strings).startswith("STOXX Europe 600 ")
    ]
    tokens = " ".join(row.stripped_strings).split()[3:]
    values = list(map(float, tokens[:6]))
    fields = [
        "pe",
        "pe_fwd",
        "pe_ex_negative",
        "pe_fwd_ex_negative",
        "pb",
        "dividend_pct",
    ]
    if len(tokens) != 8 or any(v <= 0 for v in values[:6]):
        raise ValueError("Unexpected metric order " + str(values))
    out = dict(
        meta,
        as_of=dates.pop(),
        name="STOXX Europe 600",
        **dict(zip(fields, values[:6], strict=True)),
    )
    links = sorted(
        {
            a["href"]
            for a in doc.select("a[href]")
            if re.fullmatch(
                r"https://stoxx\.com/index/sxxp/factsheet/20\d\d-\d\d/", a["href"]
            )
        }
    )
    return out, links


def history():
    cur = D / "stoxx_current.json"
    if not cur.exists():
        meta, links = stoxx(SX)
        save(cur, dict(meta, links=links))
    links = json.loads(cur.read_text(encoding="utf8"))["links"]
    print("archive links", len(links), flush=True)
    for n, u in enumerate(links[:40]):
        path = D / ("stoxx_" + u.split("/")[-2] + ".json")
        if not path.exists():
            time.sleep(1.1)
            try:
                data, _ = stoxx(u)
                save(path, data)
                if n % 6 == 0:
                    print(n, u, data["as_of"], flush=True)
            except requests.HTTPError as exc:
                print(u, str(exc)[:95], flush=True)
                if exc.response.status_code in (429, 401, 403):
                    break
            except Exception as exc:
                print(u, str(exc)[:110], flush=True)


def pdf_extract(name, url):
    return parse_pdf(name, *get(url))


def parse_pdf(name, b, meta):
    if not b.startswith(b"%PDF"):
        raise ValueError("Expected publisher PDF")
    lines = (
        subprocess.check_output(
            ["pdftotext", "-layout", "-f", "1", "-l", "1", "-", "-"],
            input=b,
            timeout=20,
        )
        .decode("utf8")
        .splitlines()
    )
    s = "\n".join(" ".join(l.split()) for l in lines)
    if name == "HSTECH":
        day = (
            datetime.strptime(
                re.search(r"All data as at (\d+ [A-Za-z]+ \d{4})", s)[1], "%d %b %Y"
            )
            .date()
            .isoformat()
        )
        vals = {}
        for code in ["HSI", "HSTECH", "HSCEI"]:
            close = re.search(r"\b" + code + r" ([\d,]+\.\d\d) ", s)[1]
            dy, pe = re.search(
                r"\b" + code + r" (\d+\.\d+) (\d+\.\d+) ",
                s.split("INDEX FUNDAMENTALS")[1],
            ).groups()
            vals[code] = dict(
                pe=float(pe),
                dividend_pct=float(dy),
                close=float(close.replace(",", "")),
            )
        return dict(meta, as_of=day, data=vals)
    if name + " Index (USD)" not in s or "P/E P/E Fwd P/BV" not in s:
        raise ValueError(name + " header")
    head = s.split("FUNDAMENTALS (", 1)[1]
    asof = parse_date(head.split(")", 1)[0])
    section = head.split("P/E P/E Fwd P/BV", 1)[1].split("INDEX RISK", 1)[0]
    vals = {}
    for title in ["MSCI ACWI", "MSCI World ex USA", "MSCI Emerging Markets"]:
        hits = [
            l
            for l in section.splitlines()
            if re.match(r"^" + re.escape(title) + r" -?\d+\.\d+ ", l)
            and len(l.split()) >= 11
        ]
        if hits:
            dy, pe, fwd, pb = map(float, hits[0].split()[-4:])
            vals[title] = dict(dividend_pct=dy, pe=pe, pe_fwd=fwd, pb=pb)
    if name not in vals:
        raise ValueError((name, section[:320]))
    return dict(meta, name=name, as_of=asof, **vals[name], crosschecks=vals)


def pdf_run():
    for name, url in PDFS.items():
        p = D / (name.replace(" ", "_") + ".json")
        if not p.exists():
            save(p, pdf_extract(name, url))
        print(name, json.loads(p.read_text(encoding="utf8"))["as_of"], flush=True)


def archive(row, directory):
    """One file per issuer, observation date and content hash. No silent replacements."""
    day = datetime.strptime(row["as_of"], "%Y-%m-%d").date()
    name = row["name"]
    if name not in {*PDFS, "STOXX Europe 600"} or day >= datetime.now(
        timezone.utc
    ).date().replace(day=1):
        raise ValueError("Only completed months of the tested benchmarks")
    parent = Path(directory) / day.isoformat()[:7]
    parent.mkdir(parents=True, exist_ok=True)
    p = parent / (name.replace(" ", "_") + "_" + row["sha256"] + ".json")
    if not p.exists():
        save(p, row)
    existing = json.loads(p.read_text(encoding="utf8"))
    for k in ["name", "as_of", "pe", "pe_fwd", "pb", "dividend_pct", "sha256"]:
        if existing[k] != row[k]:
            raise ValueError("Review " + str(p))
    return p


def capture(directory):
    # Use the published date and preserve revisions as separate files.
    for name, url in PDFS.items():
        if name.startswith("MSCI "):
            print(archive(pdf_extract(name, url), directory))
    print(archive(stoxx(SX)[0], directory))


if __name__ == "__main__":
    if sys.argv[1] == "stoxx":
        history()
    elif sys.argv[1] == "pdf":
        pdf_run()
    elif sys.argv[1] == "capture":
        capture(sys.argv[2])
    elif sys.argv[1] == "archive-pdf":
        name, path, target = sys.argv[2:]
        if name not in PDFS or not name.startswith("MSCI "):
            raise ValueError(name)
        b = Path(path).read_bytes()
        info = dict(
            url=Path(path).resolve().as_uri(),
            observed_at=datetime.now(timezone.utc).isoformat(),
            sha256=hashlib.sha256(b).hexdigest(),
            last_modified=None,
        )
        print(archive(parse_pdf(name, b, info), target))
    else:
        raise ValueError("Choose stoxx, pdf, capture or archive-pdf")
