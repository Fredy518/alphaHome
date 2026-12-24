import hashlib
import requests
import re
import json
import subprocess
import time
import sys
from datetime import date, datetime, timezone
from pathlib import Path

D = Path(__file__).resolve().parent
F = D / "fs"
F.mkdir(exist_ok=True)
BASES = [
    "https://insight.factset.com/hubfs/Website/Resources%20Section/Research%20Desk/Earnings%20Insight/EarningsInsight_",
    "https://insight.factset.com/hubfs/Resources%20Section/Research%20Desk/Earnings%20Insight/EarningsInsight_",
    "https://insight.factset.com/hubfs/Resources/Research%20Desk/Earnings%20Insight/EarningsInsight_",
    "https://insight.factset.com/hubfs/Earnings%20Insight/EarningsInsight_",
]
S = requests.Session()


def now():
    return datetime.now(timezone.utc).isoformat()


def save(p, obj):
    with p.open("x", encoding="utf8") as fp:
        json.dump(obj, fp, ensure_ascii=False, indent=1)


def read(p):
    return json.loads(p.read_text(encoding="utf8"))


def parse(data):
    t = subprocess.check_output(
        ["pdftotext", "-f", "1", "-l", "1", "-layout", "-", "-"],
        input=data,
        timeout=22,
        stderr=subprocess.PIPE,
    ).decode("utf8")
    t = " ".join(t.split())
    hit = re.search(
        r"(?:forward|forward-looking)\s+12.month\s+P/E\s+ratio\s+(?:for the S&P 500\s+)?is\s+(\d{1,2}\.\d{1,2})\b",
        t,
        re.I,
    )
    dates = re.findall(
        r"\b(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, 20\d{2}\b",
        t,
    )
    return hit, dates, t


def get(day, idx=0, suffix=""):
    k = day.strftime("%m%d%y")
    url = BASES[idx] + k + suffix + ".pdf"
    p = F / (day.isoformat() + "_" + str(idx) + suffix + ".json")
    if p.exists():
        return read(p)
    meta = dict(url=url, lookup=day.isoformat(), observed_at=now())
    try:
        r = S.get(url, timeout=(6, 16))
        meta["http"] = r.status_code
        if r.status_code in (429, 401, 403):
            raise SystemExit("Access paused " + str(r.status_code))
        if r.ok and r.content.startswith(b"%PDF"):
            meta["sha256"] = hashlib.sha256(r.content).hexdigest()
            h, dates, t = parse(r.content)
            expected = day.strftime("%B %d, %Y").replace(" 0", " ")
            meta["dates"] = dates[:5]
            if h and expected in dates and "S&P 500" in t and "FactSet" in t:
                meta.update(report_date=day.isoformat(), pe_ntm=float(h[1]), label=h[0])
            else:
                meta["reason"] = "date or PE"
                print(
                    day,
                    dates[:2],
                    re.findall(".{0,25}P/E.{0,58}", t, re.I)[:1],
                    flush=True,
                )
    except Exception as e:
        meta["reason"] = str(e)[:110]
    save(p, meta)
    return meta


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        d, n, s = arg.split(":")
        result = get(date.fromisoformat(d), int(n), s)
        print(d, result.get("http"), result.get("pe_ntm"), flush=True)
        time.sleep(0.4)
