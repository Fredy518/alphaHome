"""Independent numerical cross-checks on frozen P0 outputs. No DB connection."""

import json
from pathlib import Path
import numpy as np
from scipy.stats import rankdata, spearmanr

ROOT = Path(__file__).resolve().parent


def read(name):
    return json.loads((ROOT / (name + ".json")).read_text(encoding="utf8"))


monthly = read("monthly")
summary = read("summary")
panel = read("panel")
records = read("inputs")["rows"]
assert len(records) == 4061 and len(panel) == 3452
assert all(r["source"] <= r["obs"] and r["px_date"] <= r["obs"] for r in panel)
assert all(
    r["pair_days"] >= r["fresh"] > 0 and 0 < r["active_stocks"] <= r["stocks"]
    for r in panel
)
assert len({(t["obs"], t["code"]) for t in panel}) == len(panel)
data = {}
for t in panel:
    data.setdefault(t["obs"], []).append(t)
scores = {(t["obs"], t["code"]): t["signal"] for t in read("residuals")}
errors = []


def check(a, b):
    err = float(abs(a - b))
    assert err < 1e-9, (a, b)
    errors.append(err)


for key, events in monthly.items():
    paired = key.startswith("paired")
    window = key.split("_", 1)[1]
    n = 0
    for e in events:
        assert e["obs"] < e["entry"] < e["exit"] <= "2026-12-18"
        rows = [r for r in data[e["obs"]] if not paired or r["old_ok"]]
        assert len(rows) == e["n"]
        n += len(rows)
        breadth = np.array([r["breadth"] for r in rows])
        ret = np.array([r["windows"][window]["ret"] for r in rows])
        x = np.array(
            [[r[q] for q in ("m1", "m2_6", "coverage", "update")] for r in rows]
        )
        # Invert the full rank correlation matrix, independent of residual fitting.
        rank = rankdata(np.column_stack([x, breadth, ret]), axis=0)
        precision = np.linalg.inv(np.corrcoef(rank.T))
        check(
            -precision[-1, -2] / np.sqrt(precision[-1, -1] * precision[-2, -2]),
            e["all"]["partial"],
        )
        check(spearmanr(breadth, ret).statistic, e["raw"]["partial"])
        # QR projection and percentile-boundary mass from low/high ranks.
        q = np.linalg.qr(np.column_stack([np.ones(len(rows)), rank[:, :4]]))[0]
        adjusted = ret - q @ (q.T @ ret)

        def weight(v):
            below = rankdata(v, method="min") - 1
            size = rankdata(v, method="max") - below
            k = len(rows) // 5
            return np.clip((k - below) / size, 0, 1) / k

        check(weight(breadth) @ adjusted, e["fixed"]["low"])
        check(weight(-breadth) @ adjusted, e["fixed"]["high"])
        check((weight(-breadth) - weight(breadth)) @ ret, e["raw"]["gap"])
        if key == "v2_d5_1m":
            sig = np.array([scores[r["obs"], r["code"]] for r in rows])
            check(np.max(np.abs(q.T @ sig)), 0)
            check(sig.std(), 1)
            check((weight(-sig) - weight(sig)) @ adjusted, e["all"]["net_gap"])
    assert n == summary[key]["all"]["observations"]
    for k in ("forecast", "low_forecast", "tail_forecast"):
        if k not in summary[key]:
            continue
        for t in summary[key][k]["months"]:
            prev = [e for e in events if e["exit"] <= t["obs"]]
            assert (
                t["train"] == len(prev)
                and prev[-1]["exit"] == t["last_exit"] <= t["obs"] < t["entry"]
            )
            check(t["augmented"]["ic"] - t["baseline"]["ic"], t["delta"]["ic"])
    print(key, len(events), n)
    # Direct Bartlett kernel for gaps in the calendar.
    for model, field in [("all", "partial"), ("fixed", "low"), ("all", "net_gap")]:
        z = np.array([e[model][field] for e in events])
        m = np.array([int(e["obs"][:4]) * 12 + int(e["obs"][5:7]) for e in events])
        weights = np.maximum(1 - np.abs(m[:, None] - m[None, :]) / 4, 0)
        se = np.sqrt(
            (z - z.mean()) @ weights @ (z - z.mean()) / (len(z) * (len(z) - 1))
        )
        check(se, summary[key]["all"][model][field]["se"])
print("Numeric checks", len(errors), "maximum error", max(errors))
