"""Read one publisher PDF offline, or verify the captured Nasdaq first-page rows."""

import json
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

D = Path(__file__).resolve().parent


def nasdaq(text):
    if "NTM P/E" not in text:
        raise ValueError("No forward header")
    (day,) = re.findall(r"Data as of\s+(\d+/\d+/\d{4})", text, re.I)
    as_of = datetime.strptime(day, "%m/%d/%Y").date().isoformat()
    out = []
    for index, label in (("NDX", r"Nasdaq-100®?"), ("SPX", r"S&P 500")):
        pattern = (
            label + r"\s+([\d,]+)(?:\s+[-+−]?\d+(?:\.\d+)?%){5}\s+(\d+\.\d+)\s+\d+\.\d+"
        )
        ((last, pe),) = re.findall(pattern, text)
        out.append(
            dict(
                benchmark=index,
                as_of=as_of,
                display_close=int(last.replace(",", "")),
                pe_ntm=float(pe),
            )
        )
    return out


def factset(text):
    text = " ".join(text.split())
    (pe,) = re.findall(
        r"forward 12.month P/E ratio for the S&P 500 is (\d+\.\d+)", text, re.I
    )
    return dict(
        benchmark="SPX",
        pe_ntm=float(pe),
        check="verify report and price dates separately",
    )


def pdf(path):
    if not path.read_bytes().startswith(b"%PDF"):
        raise ValueError("Not a PDF")
    return subprocess.check_output(
        ["pdftotext", "-layout", "-f", "1", "-l", "1", str(path.resolve()), "-"],
        timeout=20,
    ).decode("utf8")


def verify():
    rows = json.loads((D / "us_sources.json").read_text(encoding="utf8"))
    pages = json.loads((D / "dashboard_extracts.json").read_text(encoding="utf8"))
    got = [
        dict(**x, source_url=p["url"])
        for p in pages
        for x in nasdaq(p["page1_evidence"])
    ]
    if got != [r for r in rows if "eps_ntm" not in r] or len(got) != 16:
        raise ValueError("Unexpected dashboard data")
    print("Verified 8 dated dashboards, 16 rows")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        verify()
    else:
        reader = {"nasdaq": nasdaq, "factset": factset}[sys.argv[1]]
        print(json.dumps(reader(pdf(Path(sys.argv[2]))), indent=2))
