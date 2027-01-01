"""US grouped bars can include exchange test issues. TEST is a real listed ETF."""

import csv
from datetime import date, datetime, timedelta
from io import StringIO

import requests

DIRECTORY = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt"

# Retain names retired from the current directory. Exact, case-sensitive matches
# only. See docs/architecture/quote-quality.md for evidence and reuse policy.
REVIEWED = frozenset(
    """ATEST ATEST.A ATEST.B ATEST.C CBO CBX CTEST CTEST.E CTEST.G CTEST.L
    CTEST.O CTEST.S CTEST.V IGZ MTEST NTEST NTEST.A NTEST.B NTEST.C PTEST
    ZAZZT ZBZX ZBZZT ZCZZT ZEXIT ZIEXT ZJZZT ZTEST ZVV ZVZZT ZWZZT ZXIET
    ZXYZ.A ZXZZT ZZZTA ZZZTE ZZZTT ZZZTX
    MTEST.A MTEST.B NTEST.H NTEST.I NTEST.O NTEST.Z ZFZZT ZZK ZTST ZZZTS""".split()
)


def parse_directory(text: str, today: date):
    rows = text.strip().splitlines()
    if not rows or not rows[-1].startswith("File Creation Time: "):
        raise ValueError("Missing Nasdaq symbol directory trailer")
    stamp = rows.pop().partition(": ")[2].split("|")[0]
    asof = datetime.strptime(stamp, "%m%d%Y%H:%M").date()
    if not timedelta(0) <= today - asof <= timedelta(days=7):
        raise ValueError("Directory outside the refresh window")
    securities = {}
    for row in csv.DictReader(StringIO("\n".join(rows)), delimiter="|"):
        ticker = row.get("Symbol")
        flag = row.get("Test Issue")
        if not ticker or ticker in securities or flag not in ("Y", "N"):
            raise ValueError("Invalid Nasdaq symbol or test marker")
        securities[ticker] = flag
    tests = frozenset(k for k, flag in securities.items() if flag == "Y")
    if len(securities) < 5000 or not 1 <= len(tests) <= 300 or "TEST" in tests:
        raise ValueError("Untrusted Nasdaq symbol directory")
    return asof, tests, frozenset(k for k in REVIEWED if securities.get(k) == "N")


def download_directory(today: date):
    # This request must never use the Massive session or key.
    response = requests.get(DIRECTORY, timeout=(4, 9), allow_redirects=False)
    if response.status_code != 200:
        raise ValueError("Nasdaq symbol directory unavailable")
    return parse_directory(response.content.decode("utf-8-sig"), today)
