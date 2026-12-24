"""Recheck only failed transfers and reports where the first page had no PE."""

from reports import read, save, F, S, now, datetime, hashlib, subprocess, time, re

for path in list(F.glob("*.json")):
    r = read(path)
    if (
        not r.get("reason")
        or path.stem.endswith("verified")
        or (F / (path.stem + "_verified.json")).exists()
    ):
        continue
    try:
        b = S.get(r["url"], timeout=27)
        if b.status_code in (429, 401, 403):
            break
        if not b.content.startswith(b"%PDF"):
            continue
        h = hashlib.sha256(b.content).hexdigest()
        if "sha256" in r and h != r["sha256"]:
            continue
        raw = subprocess.check_output(
            ["pdftotext", "-layout", "-", "-"],
            input=b.content,
            timeout=30,
            stderr=subprocess.PIPE,
        ).decode("utf8")
        doc = " ".join(raw.split())
        head = " ".join(raw.split("\f")[0].split())
        date_text = (
            datetime.fromisoformat(r["lookup"]).strftime("%B %d, %Y").replace(" 0", " ")
        )
        hits = list(
            re.finditer(
                r"forward 12.month P/E ratio (?:for the S&P 500 )?is (\d{1,2}\.\d+)\b",
                doc,
                re.I,
            )
        )
        print(
            path.name, len(raw), [m[1] for m in hits][:3], date_text in head, flush=True
        )
        if (
            hits
            and len(set(v[1] for v in hits)) == 1
            and "FactSet" in head
            and date_text in head
        ):
            obj = dict(
                url=r["url"],
                sha256=h,
                observed_at=now(),
                http=200,
                lookup=r["lookup"],
                dates=[date_text],
                report_date=r["lookup"],
                pe_ntm=float(hits[0][1]),
                label=hits[0][0],
                full_text_check=True,
            )
            save(F / (path.stem + "_verified.json"), obj)
    except Exception as e:
        print(str(e)[:90])
    time.sleep(0.65)
