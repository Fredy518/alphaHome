import requests
import bs4
import re
import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path

D = Path(__file__).resolve().parent
urls = [
    "https://www.federalreserve.gov/publications/2026-november-financial-stability-report-accessibility-tables.htm",
    "https://www.federalreserve.gov/publications/november-2025-financial-stability-report-accessibility-tables.htm",
]


def parse(url, label):
    p = D / (label + ".json")
    if p.exists():
        return
    r = requests.get(url, timeout=42)
    r.raise_for_status()
    doc = bs4.BeautifulSoup(r.content, "html.parser")
    candidates = [
        t
        for t in doc.select("table")
        if re.search(
            r"price.to.earnings|forward P/E|forward PE|Forward P.E|earnings ratio|forward price",
            " ".join(t.stripped_strings)[:85],
            re.I,
        )
    ]
    if not candidates:
        candidates = [
            t
            for t in doc.select("table")
            if re.search(
                r"S.P 500 .*earnings",
                " ".join(
                    t.find_previous(["h2", "h3", "h4", "h5", "h6"]).stripped_strings
                ),
                re.I,
            )
        ]
    print(label, len(candidates))
    for t in candidates:
        rows = [
            [" ".join(x.stripped_strings) for x in tr.select("th,td")]
            for tr in t.select("tr")
        ]
        notes = [" ".join(q.stripped_strings) for q in t.find_all_next("p", limit=2)]
        print(rows[:2], rows[-3:], str(notes)[:425], flush=True)
        if len(rows) < 300:
            continue
        if p.exists():
            raise ValueError("ambiguous")
        p.write_text(
            json.dumps(
                dict(
                    url=url,
                    hash=hashlib.sha256(r.content).hexdigest(),
                    seen=datetime.now(timezone.utc).isoformat(),
                    header=rows[0],
                    data=rows[1:],
                    notes=notes,
                ),
                indent=1,
            ),
            encoding="utf8",
        )


if __name__ == "__main__":
    for u, k in zip(urls, ["fed2026", "fed2025"]):
        parse(u, k)
