"""Official French & St Louis Fed acquisition, with immutable content-addressed files."""

import csv
from datetime import datetime, timezone
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

FF = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
FRED = "https://www.stlouisfed.org/research/economists/mccracken/fred-databases"


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, default=str, indent=2), "utf8")
    tmp.replace(path)


def digest(blob):
    return hashlib.sha256(blob).hexdigest()


def asset(root, blob, suffix):
    h = digest(blob)
    path = root / "objects" / h[:2] / (h + suffix)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{os.getpid()}.{time.time_ns()}.tmp")
        tmp.write_bytes(blob)
        tmp.replace(path)
    if digest(path.read_bytes()) != h:
        raise ValueError("cache corruption")
    return dict(sha=h, path=str(path.relative_to(root)), size=len(blob))


def read(root, obj):
    path = (root / obj["path"]).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError("cache path")
    blob = path.read_bytes()
    if digest(blob) != obj["sha"]:
        raise ValueError("cache corruption")
    return blob


def download(url, timeout=150):
    import requests

    for attempt in range(3):
        try:
            with requests.get(url, timeout=(15, timeout)) as r:
                r.raise_for_status()
                if r.url.split("/")[0:3] != url.split("/")[0:3] or not r.content:
                    raise ValueError("unexpected redirect or empty response")
                return r.content
        except requests.RequestException as ex:
            if attempt == 2 or (
                ex.response is not None and ex.response.status_code == 404
            ):
                raise
            time.sleep(3 * (attempt + 1))


def french(root, run, workers=3):
    catalog = Path(__file__).with_name("catalog.csv")
    with catalog.open(encoding="utf-8-sig", newline="") as fp:
        rows = [
            x
            for x in csv.DictReader(fp)
            if x["domain"] == "Fama-French" and x["priority"] != "已接入"
        ]
    if len(rows) != 285 or len({x["type"] for x in rows}) != 285:
        raise ValueError("unexpected French catalog")

    def fetch(x):
        url = x["source"]
        name = x["type"]
        out = run / "french" / (name + ".json")
        if out.exists():
            return True
        try:
            if not url.startswith(FF) or not re.fullmatch(
                r"[\w.() -]+\.zip", url[len(FF) :]
            ):
                raise ValueError("url")
            time.sleep(0.45)
            blob = download(url)
            with zipfile.ZipFile(BytesIO(blob)) as z:
                if (
                    len(z.infolist()) != 1
                    or z.infolist()[0].file_size > 128 * 1024**2
                    or z.testzip()
                ):
                    raise ValueError("invalid ZIP")
            save(
                out,
                dict(
                    product=name,
                    url=url,
                    observed=now(),
                    tier=x["priority"],
                    **asset(root, blob, ".zip"),
                ),
            )
            return True
        except Exception as exc:
            print(name, str(exc)[:145], flush=True)
            return False

    with ThreadPoolExecutor(max_workers=workers) as pool:
        result = list(pool.map(fetch, sorted(rows, key=lambda x: x["priority"])))
    print("French", sum(result), len(result), flush=True)
    if not all(result):
        raise RuntimeError("French bundle incomplete")


def fred(root, run):
    from html import unescape
    from urllib.parse import urljoin

    linkset = set()
    for ref in re.findall(r'href="([^"]+)"', download(FRED).decode("utf8", "replace")):
        path = unescape(ref).split("?")[0]
        if "/research/fred-md/" not in path or not re.search(
            r"(?:/historical[^/]*\.zip|/\d{4}-(?:rev-)?\d{2}-(?:md|qd)\.csv)$",
            path,
            re.I,
        ):
            continue
        url = urljoin(FRED, path)
        if url.startswith("https://www.stlouisfed.org/"):
            linkset.add(url)
    if sum(url.endswith(".zip") for url in linkset) < 3:
        raise ValueError("FRED archive links")

    def fetch(url):
        name = url.rsplit("/", 1)[1]
        out = run / "fred" / (name + ".json")
        if out.exists():
            return
        time.sleep(0.5)
        blob = download(url, 240)
        if name.endswith(".zip"):
            with zipfile.ZipFile(BytesIO(blob)) as z:
                if z.testzip():
                    raise ValueError(name)
        elif b"sasdate" not in blob[:40].lower():
            raise ValueError(name)
        save(
            out,
            dict(
                product=name,
                url=url,
                observed=now(),
                tier="P0",
                **asset(root, blob, Path(name).suffix),
            ),
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(fetch, sorted(linkset, reverse=True)))
    print("FRED", len(linkset), flush=True)
