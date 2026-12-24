"""Three WSS observations per index. No network on cache reads."""

from collections import defaultdict
from datetime import date, datetime
import hashlib
import json
import math
from pathlib import Path
from zoneinfo import ZoneInfo

from alphahome.fetchers.sources.wind import wind_excel
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula

SH = ZoneInfo("Asia/Shanghai")
BROAD = (
    "000001.SH",
    "000016.SH",
    "000300.SH",
    "000510.SH",
    "000688.SH",
    "000852.SH",
    "000903.SH",
    "000905.SH",
    "000906.SH",
    "000985.CSI",
    "399001.SZ",
    "399006.SZ",
    "399303.SZ",
    "899050.BJ",
    "930050.CSI",
    "932000.CSI",
)
SW_L1 = (
    "801010.SI",
    "801030.SI",
    "801040.SI",
    "801050.SI",
    "801080.SI",
    "801110.SI",
    "801120.SI",
    "801130.SI",
    "801140.SI",
    "801150.SI",
    "801160.SI",
    "801170.SI",
    "801180.SI",
    "801200.SI",
    "801210.SI",
    "801230.SI",
    "801710.SI",
    "801720.SI",
    "801730.SI",
    "801740.SI",
    "801750.SI",
    "801760.SI",
    "801770.SI",
    "801780.SI",
    "801790.SI",
    "801880.SI",
    "801890.SI",
    "801950.SI",
    "801960.SI",
    "801970.SI",
    "801980.SI",
)
CODES = BROAD + SW_L1
FIELDS = ("estpe_fy1", "west_netprofit_fy1", "west_netprofit_ftm")
MAX_VALUES = 141


def fingerprint(obj):
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
    ).hexdigest()


def read_json(path):
    return Path(path).read_text(encoding="utf-8-sig")


def record(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf8") as f:
        json.dump(obj, f, ensure_ascii=False, allow_nan=False, indent=1)


def keys_for(stamp, codes):
    allowed = set(codes)
    if not allowed or len(allowed) != len(codes) or not allowed.issubset(CODES):
        raise ValueError("Unknown, duplicate or empty index list")
    return [(stamp.isoformat(), c, f) for c in CODES if c in allowed for f in FIELDS]


def validate_keys(keys):
    if (
        not 0 < len(keys) <= MAX_VALUES
        or len(set(keys)) != len(keys)
        or len({k[0] for k in keys}) != 1
    ):
        raise ValueError("One unique monthly batch within quota is required")
    for d, c, f in keys:
        if date.fromisoformat(d).isoformat() != d or c not in CODES or f not in FIELDS:
            raise ValueError((d, c, f))


def check_cell(k, r):
    d, c, f = k
    if (r["trade_date"], r["ts_code"], r["field"]) != k or r["formula"] != formula(
        "WSS", c, f, options="tradeDate=" + d
    ):
        raise ValueError(f"Wind key or formula mismatch {k}")
    t = datetime.fromisoformat(r["observed_at"])
    if t.tzinfo is None or t.astimezone(SH).date() < date.fromisoformat(d):
        raise ValueError("Invalid Wind capture time")
    return t


def get_cells(path, keys, *, send=False):
    """An exclusive sent receipt survives timeouts. Only exact results are replayed."""
    validate_keys(keys)
    path = Path(path)
    marker = path.with_suffix(".sent")
    if not path.exists():
        if not send:
            raise ValueError(
                f"No saved result for {path.name}. Refusing to repeat Wind request"
            )
        record(marker, dict(keys=keys, sent_at=datetime.now(SH).isoformat()))
        data = wind_excel.wss_jobs(
            [dict(code=c, field=f, trade_date=d) for d, c, f in keys],
            batch_size=len(keys),
            timeout=180,
        )
        ts = datetime.now(SH).isoformat()
        cells = []
        for k, r in zip(keys, data.to_dict("records"), strict=True):
            v = r["value"]
            if isinstance(v, float) and not math.isfinite(v):
                v = None
            cell = dict(
                trade_date=k[0],
                ts_code=r["code"],
                field=r["field"],
                formula=r["formula"],
                status=r["status"],
                error=r["error"],
                value=v,
                observed_at=ts,
            )
            check_cell(k, cell)
            cells.append(cell)
        record(path, dict(rows=cells, sha256=fingerprint(cells)))
    receipt = json.loads(read_json(marker))
    cache = json.loads(read_json(path))
    cells = cache["rows"]
    if [tuple(k) for k in receipt["keys"]] != keys or fingerprint(cells) != cache[
        "sha256"
    ]:
        raise ValueError(f"Cache identity mismatch: {path.name}")
    for k, r in zip(keys, cells, strict=True):
        if check_cell(k, r) < datetime.fromisoformat(receipt["sent_at"]):
            raise ValueError("Unexpected receipt time")
    return cells


def assemble(stamp, codes, cells):
    """Isolate missing/invalid observations by index. A loss is a valid raw value."""
    expected = set(keys_for(stamp, codes))
    by_code = defaultdict(dict)
    for r in cells:
        k = (r["trade_date"], r["ts_code"], r["field"])
        if k not in expected:
            raise ValueError(f"Unexpected or duplicate field: {k}")
        expected.remove(k)
        t = check_cell(k, r)
        v = r["value"]
        if (
            r["status"] == "value"
            and not r.get("error")
            and type(v) in (int, float)
            and math.isfinite(v)
            and v not in (0, -999999)
        ):
            by_code[k[1]][k[2]] = (float(v), t)
    rows = []
    issues = {}
    for c in codes:
        parts = by_code[c]
        if len(parts) != len(FIELDS):
            issues[c] = ",".join(f for f in FIELDS if f not in parts)
            continue
        pe, y, n = [parts[f][0] for f in FIELDS]
        if (pe > 0) != (y > 0) or not math.isfinite(pe * y):
            issues[c] = "inconsistent FY1 PE and profit"
            continue
        derived = (
            wind_excel.ftm_pe(fy_pe=pe, fy_profit=y, ftm_profit=n)
            if min(pe, y, n) > 0
            else None
        )
        if derived is not None and (not math.isfinite(derived) or derived <= 0):
            issues[c] = "invalid derived PE"
            continue
        rows.append(
            (stamp, c, pe, y, n, derived, max(item[1] for item in parts.values()))
        )
    return rows, issues
