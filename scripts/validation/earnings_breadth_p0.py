"""SW L1 earnings-revision breadth. Offline partial-rank and expanding-window tests."""

import argparse
import json
import sys
from collections import defaultdict
from datetime import date
from pathlib import Path
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from earnings_revision_comparison import ranks, shift, spread  # noqa:E402

MOM = ("m1", "m2_6")
BASIC = (*MOM, "coverage", "update")
SPECS = {
    "raw": (),
    "momentum": MOM,
    "coverage": ("coverage",),
    "update": ("update",),
    "attention": ("coverage", "update"),
    "momentum_coverage": (*MOM, "coverage"),
    "all": BASIC,
    "multi_speed": ("m1", "m2_3", "m4_6", "m7_12", "coverage", "update"),
    "actual_days": (*MOM, "coverage", "day_rate"),
    "strict": (*BASIC, "depth", "repeat_days", "active_share", "stocks"),
    "plus_rate": (*BASIC, "rate"),
}
FWD = {"d5_1m": (5, 1), "d10_1m": (10, 1), "d5_3m": (5, 3)}
SPLIT = "2022-01-01"


def z(x):
    x = np.asarray(x, dtype=float)
    assert np.isfinite(x).all() and x.std() > 1e-12
    return (x - x.mean()) / x.std()


def zr(x):
    return z(ranks(x))


def month(d):
    return int(d[:4]) * 12 + int(d[5:7]) - 1


def make_panel(snapshot):
    close = {}
    sessions = {}
    for p in snapshot["prices"]:
        m = month(p["month"])
        assert p["date"][:7] == p["month"][:7] and p["date"] <= snapshot["through"]
        if p["eom"]:
            key = (m, p["code"])
            assert key not in close
            close[key] = (p["date"], p["price"])
        if p["n"] in {5, 10}:
            key = (m, p["n"], p["code"])
            assert key not in sessions
            sessions[key] = (p["date"], p["price"])
    result = []
    for t in snapshot["rows"]:
        if not t["eligible"]:
            continue
        d = month(t["obs"])
        c = t["code"]
        assert t["start"] < t["source"] <= t["obs"]
        assert t["obs"] == shift(date.fromisoformat(t["start"]), 1).isoformat()
        prices = {i: close[d - i, c][1] for i in (0, 1, 3, 6, 12)}
        assert close[d, c][0] <= t["obs"]
        rec = dict(
            **t,
            px_date=close[d, c][0],
            m1=prices[0] / prices[1] - 1,
            m2_6=prices[1] / prices[6] - 1,
            m2_3=prices[1] / prices[3] - 1,
            m4_6=prices[3] / prices[6] - 1,
            m7_12=prices[6] / prices[12] - 1,
            update=t["fresh"] / t["pairs"],
            depth=t["pairs"] / t["stocks"],
            day_rate=t["pair_days"] / t["pairs"],
            repeat_days=(t["pair_days"] - t["fresh"]) / t["pairs"],
            active_share=t["active_stocks"] / t["stocks"],
            windows={},
        )
        for name, (lag, h) in FWD.items():
            entry = sessions.get((d + 1, lag, c))
            end = sessions.get((d + 1 + h, lag, c))
            if not end or not entry:
                assert d + 1 + h > month(snapshot["through"]), (name, t["obs"], c)
                continue
            assert t["obs"] < entry[0] < end[0] <= snapshot["through"]
            rec["windows"][name] = dict(
                entry=entry[0], exit=end[0], ret=end[1] / entry[1] - 1
            )
        result.append(rec)
    return result


def panels(data, window, paired):
    groups = defaultdict(list)
    for t in data:
        if window in t["windows"] and (not paired or t["old_ok"]):
            g = t["windows"][window]
            groups[t["obs"]].append({**t, **g})
    out = {}
    for obs, items in sorted(groups.items()):
        assert len({(t["entry"], t["exit"]) for t in items}) == 1
        assert len({t["code"] for t in items}) == len(items)
        if len(items) >= 15 and all(
            len({r[k] for r in items}) >= 2 for k in ("breadth", "ret")
        ):
            out[obs] = items
    return out


def nw(values, dates, lag=3):
    """Bartlett HAC on the calendar grid. Excluded months contribute zero score."""
    x = np.asarray(values, dtype=float)
    n = len(x)
    idx = np.array([month(d) for d in dates])
    assert n == len(idx) and n >= 2 and min(np.diff(idx)) > 0
    errors = np.zeros(idx[-1] - idx[0] + 1)
    errors[idx - idx[0]] = x - x.mean()
    long_var = errors @ errors
    for h in range(1, min(lag + 1, len(errors))):
        long_var += 2 * (1 - h / (lag + 1)) * (errors[:-h] @ errors[h:])
    se = float(np.sqrt(max(0, long_var) / (n * (n - 1))))
    avg = float(x.mean())
    return dict(
        mean=avg,
        se=se,
        t=avg / se if se > 1e-14 else None,
        lo=avg - 1.96 * se,
        hi=avg + 1.96 * se,
        positive=float(np.mean(x > 0)),
        median=float(np.median(x)),
    )


def make_matrix(items):
    names = set(sum(SPECS.values(), ())) | {"breadth", "ret"}
    mat = {}
    for field in names:
        v = [a[field] for a in items]
        mat[field] = zr(v) if len(set(v)) > 1 else np.zeros(len(v))
    mat["returns"] = np.array([a["ret"] for a in items])
    return mat


def controls(mat, cols):
    return np.column_stack([np.ones(len(mat["breadth"])), *[mat[k] for k in cols]])


def neutralize(arr, design):
    return arr - design @ np.linalg.lstsq(design, arr, rcond=None)[0]


def quintile_gap(x, y):
    return float(spread(x.tolist(), y.tolist()))


def fit_month(mat, cols):
    design = controls(mat, cols)
    x = mat["breadth"]
    y = mat["ret"]
    ret = mat["returns"]
    x_res, y_res, r_res = neutralize(np.column_stack([x, y, ret]), design).T
    xz = z(x_res)
    partial = float(xz @ z(y_res) / len(x))
    gap = quintile_gap(x_res, ret)
    neutral_gap = quintile_gap(x_res, r_res)
    stats = dict(
        partial=partial,
        rank_ic=float(zr(x_res) @ y / len(y)),
        bps_unit=float(xz @ ret / len(x) * 10000),
        gap=gap,
        net_gap=neutral_gap,
        breadth_r2=float(1 - x_res.var()),
        rank_coef=float(x_res @ y / (x_res @ x_res)),
        retained=float(x_res.std()),
        design_rank=int(np.linalg.matrix_rank(design)),
    )
    return stats, xz


def tail_weights(x):
    """Allocate exactly floor(N/5) positions at each end, splitting ties."""
    k = len(x) // 5

    def top(v):
        cut = np.sort(v)[-k]
        w = (v > cut).astype(float)
        w[v == cut] = (k - w.sum()) / np.sum(v == cut)
        return w / k

    return top(x), top(-x)


def fixed_baskets(mat):
    """Project returns on controls with the original high/low weights unchanged."""
    x, ret = mat["breadth"], mat["returns"]
    design = controls(mat, BASIC)
    beta, _, rank, _ = np.linalg.lstsq(design, ret, rcond=None)
    assert rank == len(BASIC) + 1
    parts = {
        name: quintile_gap(x, design[:, j] * beta[j]) for j, name in enumerate(BASIC, 1)
    }
    parts["residual"] = quintile_gap(x, ret - design @ beta)
    assert abs(sum(parts.values()) - quintile_gap(x, ret)) < 1e-11
    upper, lower = tail_weights(x)
    residual = ret - design @ beta
    parts["high"] = float(upper @ residual)
    parts["low"] = float(lower @ residual)
    # Exploratory diagnostics. Low group was identified after seeing the spread.
    parts["low_raw_relative"] = float(lower @ (ret - ret.mean()))
    parts["ex_low_relative"] = (
        -parts["low_raw_relative"] * (len(x) // 5) / (len(x) - len(x) // 5)
    )
    parts["low_partial"] = float(
        z(neutralize(lower, design)) @ z(neutralize(mat["ret"], design)) / len(x)
    )
    parts["low_day_rate"] = float(
        lower @ neutralize(ret, controls(mat, SPECS["actual_days"]))
    )
    parts["low_more_momentum"] = float(
        lower @ neutralize(ret, controls(mat, SPECS["multi_speed"]))
    )
    parts["low_strict"] = float(lower @ neutralize(ret, controls(mat, SPECS["strict"])))
    nonlin = np.column_stack((design, design[:, 1:] ** 2))
    parts["low_nonlinear"] = float(lower @ neutralize(ret, nonlin))
    parts["low_neutral_sort"] = float(tail_weights(neutralize(x, design))[1] @ residual)
    assert abs(parts["high"] - parts["low"] - parts["residual"]) < 1e-11
    # Supplementary contrast: an extreme-group score instead of continuous ranks.
    tail = z(upper - lower)
    t_res = neutralize(tail, design)
    parts["tail_partial"] = float(z(t_res) @ z(neutralize(mat["ret"], design)) / len(x))
    parts["momentum"] = sum(parts[k] for k in MOM)
    parts["attention"] = parts["coverage"] + parts["update"]
    return parts


def analyze(groups, do_all):
    events = []
    details = []
    for obs, items in groups.items():
        mat = make_matrix(items)
        row = dict(
            obs=obs, n=len(items), entry=items[0]["entry"], exit=items[0]["exit"]
        )
        for name, cols in SPECS.items():
            if not do_all and name not in ("raw", "all"):
                continue
            row[name], score = fit_month(mat, cols)
            if name == "all":
                for t, v in zip(items, score, strict=True):
                    details.append(
                        dict(
                            obs=obs,
                            code=t["code"],
                            signal=float(v),
                            future_return=t["ret"],
                        )
                    )
        row["fixed"] = fixed_baskets(mat)
        events.append(row)
    return events, details


def summary(events):
    sample = {
        "all": events,
        "early": [e for e in events if e["obs"] < SPLIT],
        "late": [e for e in events if e["obs"] >= SPLIT],
        "non_january": [e for e in events if e["obs"][5:7] != "01"],
    }
    summary = {}
    for key, group in sample.items():
        dates = [e["obs"] for e in group]
        s = dict(
            months=len(group),
            observations=sum(e["n"] for e in group),
            start=dates[0],
            end=dates[-1],
            median_n=float(np.median([e["n"] for e in group])),
        )
        for model in SPECS:
            if model not in group[0]:
                continue
            s[model] = {
                k: nw([e[model][k] for e in group], dates)
                for k in (
                    "partial",
                    "rank_ic",
                    "bps_unit",
                    "gap",
                    "net_gap",
                    "rank_coef",
                )
            }
            s[model]["explained"] = float(
                np.mean([e[model]["breadth_r2"] for e in group])
            )
            s[model]["deficient"] = sum(
                e[model]["design_rank"] != 1 + len(SPECS[model]) for e in group
            )
        s["changes"] = {
            k: nw([e["all"][k] - e["raw"][k] for e in group], dates)
            for k in ("partial", "gap", "net_gap", "bps_unit")
        }
        s["fixed"] = {
            k: nw([e["fixed"][k] for e in group], dates) for k in group[0]["fixed"]
        }
        s["nw6"] = nw([e["all"]["partial"] for e in group], dates, 6)
        summary[key] = s
    return summary


def rolling(groups, signal_form="continuous"):
    """At month-end only learn from labels whose returns have already finished."""
    history = []
    result = []
    for obs, items in groups.items():
        mat = make_matrix(items)
        base = controls(mat, BASIC)
        signal = mat["breadth"]
        if signal_form in ("tails", "low"):
            upper, lower = tail_weights(signal)
            signal = z(upper - lower) if signal_form == "tails" else z(-lower)
        else:
            assert signal_form == "continuous"
        full = np.column_stack((base, signal))
        y = mat["ret"]
        returns = mat["returns"]
        usable = [r for r in history if r[0] <= obs]
        if obs >= SPLIT:
            assert len(usable) >= 36 and all(t[0] < items[0]["entry"] for t in usable)
            b0, b1 = [np.mean([v[k] for v in usable], axis=0) for k in (1, 2)]
            t = dict(
                obs=obs,
                entry=items[0]["entry"],
                exit=items[0]["exit"],
                n=len(items),
                train=len(usable),
                last_exit=usable[-1][0],
                beta=float(b1[-1]),
            )
            for key, score in (("baseline", base @ b0), ("augmented", full @ b1)):
                t[key] = dict(
                    ic=float(zr(score) @ y / len(y)),
                    mse=float(np.mean((score - y) ** 2)),
                    gap=quintile_gap(score, returns),
                )
            t["delta"] = {
                k: t["augmented"][k] - t["baseline"][k] for k in t["baseline"]
            }
            result.append(t)
        # Monthly cross sections have equal time weights, irrespective of size.
        history.append(
            (
                items[0]["exit"],
                np.linalg.lstsq(base, y, rcond=None)[0],
                np.linalg.lstsq(full, y, rcond=None)[0],
            )
        )
    dates = [e["obs"] for e in result]
    s = {
        label: {
            k: nw([e[label][k] for e in result], dates) for k in ("ic", "mse", "gap")
        }
        for label in ("baseline", "augmented", "delta")
    }
    s["relative_mse_gain"] = (
        1 - s["augmented"]["mse"]["mean"] / s["baseline"]["mse"]["mean"]
    )
    s["months"] = len(dates)
    return dict(summary=s, months=result)


def sensitivity(groups, events):
    years = sorted({obs[:4] for obs in groups})
    yearly = {}
    for year in years:
        v = [e for e in events if e["obs"][:4] == year]
        yearly[year] = {
            k: float(np.mean([e["all"][k] for e in v]))
            for k in ("partial", "gap", "net_gap", "bps_unit")
        }
        yearly[year]["months"] = len(v)
        yearly[year]["low"] = float(np.mean([e["fixed"]["low"] for e in v]))
    omit = {}
    for code in sorted({r["code"] for a in groups.values() for r in a}):
        subset = [[r for r in a if r["code"] != code] for a in groups.values()]
        matrices = [make_matrix(v) for v in subset if len(v) >= 15]
        values = [fit_month(mat, BASIC)[0] for mat in matrices]
        omit[code] = {
            k: float(np.mean([r[k] for r in values]))
            for k in ("partial", "net_gap", "bps_unit")
        }
        omit[code]["low"] = float(
            np.mean(
                [
                    tail_weights(mat["breadth"])[1]
                    @ neutralize(mat["returns"], controls(mat, BASIC))
                    for mat in matrices
                ]
            )
        )
    return dict(annual=yearly, drop_industry=omit)


def check_baseline(events, prior):
    assert len(events) == len(prior)
    for now, old in zip(events, prior, strict=True):
        assert all(now[k] == old[k] for k in ("obs", "n", "entry", "exit"))
        assert abs(now["raw"]["partial"] - old["breadth"]["ic"]) < 1e-10
        assert abs(now["raw"]["gap"] - old["breadth"]["spread"]) < 1e-10


def date_effect(main, paired):
    shared = {e["obs"] for e in paired}
    assert shared.issubset({e["obs"] for e in main})
    samples = {
        "same_dates": [e for e in main if e["obs"] in shared],
        "additional": [e for e in main if e["obs"] not in shared],
        "jan": [e for e in main if e["obs"][5:7] == "01"],
        "additional_nonjan": [
            e for e in main if e["obs"] not in shared and e["obs"][5:7] != "01"
        ],
    }
    result = {}
    for key, ev in samples.items():
        dates = [e["obs"] for e in ev]
        result[key] = dict(
            months=len(dates),
            observations=sum(e["n"] for e in ev),
            dates=dates,
            **{
                k: nw([e["all"][k] for e in ev], dates)
                for k in ("partial", "bps_unit", "net_gap")
            },
        )
    return result


def write(path, obj):
    path.write_text(
        json.dumps(obj, ensure_ascii=False, allow_nan=False, indent=1), encoding="utf8"
    )


def run(out, prior):
    snapshot = json.loads((out / "inputs.json").read_text(encoding="utf8"))
    original = json.loads((prior / "comparison.json").read_text(encoding="utf8"))
    data = make_panel(snapshot)
    results = {}
    months = {}
    scores = []
    for scope in ("v2", "paired"):
        for w, (lag, h) in FWD.items():
            key = f"{scope}_{w}"
            groups = panels(data, w, scope == "paired")
            events, details = analyze(groups, w == "d5_1m")
            check_baseline(events, original[f"{scope}_lag{lag}_{h}m"]["months"])
            stats = summary(events)
            results[key] = stats
            months[key] = events
            if w == "d5_1m":
                results[key]["forecast"] = rolling(groups)
                results[key]["tail_forecast"] = rolling(groups, "tails")
                results[key]["low_forecast"] = rolling(groups, "low")
                if scope == "v2":
                    results[key]["robustness"] = sensitivity(groups, events)
                    scores = details
            print(
                key,
                "baseline reproduced",
                stats["all"]["months"],
                stats["all"]["observations"],
                "partial rank IC",
                round(stats["all"]["all"]["partial"]["mean"], 4),
                flush=True,
            )
    results["v2_d5_1m"]["date_effect"] = date_effect(
        months["v2_d5_1m"], months["paired_d5_1m"]
    )
    write(out / "summary.json", results)
    write(out / "monthly.json", months)
    write(out / "panel.json", data)
    write(out / "residuals.json", scores)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--prior", type=Path, required=True)
    args = ap.parse_args()
    run(args.out, args.prior)
