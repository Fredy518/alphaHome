"""A read-only common ledger. Native receipts cannot confer handover credit."""

from collections import Counter
from datetime import datetime, timedelta

from .dependencies import receipt_failures
from .handover import SUCCESS, due_groups, index
from .local import TZ, fingerprint


def _paired_times(receipt, first, last, day):
    a, b = (datetime.fromisoformat(receipt[key]) for key in (first, last))
    if not a.tzinfo or not b.tzinfo or a > b or b.astimezone(TZ).date() != day:
        raise ValueError("receipt_clock")


def consolidate(
    data, day, *, factory=None, us=None, overseas=None, ledger=None, journal=None
):
    """Join by registered obligation, never by the receiving table alone."""
    jobs = index(data)
    output = {}

    def add(key, status, source, **extra):
        if key in output or key not in jobs:
            raise ValueError("unplanned_or_duplicate_receipt")
        output[key] = dict(state=status, evidence=fingerprint(source), **extra)

    targets = set()
    for phase, receipt in (factory or {}).items():
        if phase in ("us", "overseas") or phase.startswith("world_"):
            raise ValueError("wrong_contract")
        selected = [
            j
            for j in jobs.values()
            if j["phase"] == phase
            and j["role"] != "compute"
            and j["task"] not in ("tinysoft_scope", "halt_check")
        ]
        # A new close may contain just the core. Preserve old combined receipts.
        if (
            phase == "financial"
            and "tinysoft_stock_fina_pit_ext" not in receipt["selected_tasks"]
        ):
            selected = [j for j in selected if not j.get("source_window")]
        if phase == "financial_extension":
            selected = [
                j
                for j in jobs.values()
                if j["phase"] == "financial" and j.get("source_window")
            ]
        failed = receipt_failures(receipt, [j["task"] for j in selected])
        if failed is None:
            raise ValueError("ambiguous_native_receipt")
        targets.add(receipt["target_fingerprint"])
        _paired_times(
            receipt,
            "started_at",
            "finished_at",
            day + timedelta(days=int(phase == "financial_extension")),
        )
        for job in selected:
            record = next(
                x for x in receipt["results"] if x["task_name"] == job["task"]
            )
            state = (
                "failed"
                if job["task"] in failed
                else ("collected" if record["status"] == "success" else "source_skip")
            )
            add(job["id"], state, receipt, rows=record.get("rows"))
    if len(targets) > 1:
        raise ValueError("different_source_targets")
    if us is not None:
        _paired_times(us, "started", "finished", day)
        status = us.get("status")
        clean = (
            us.get("policy") == "kf_us_p0_v1"
            and us.get("release_id")
            and not us.get("alert")
            and len(us.get("manifest_sha256", "")) == 64
            and 0 <= us.get("age_days", -1) < 65
        )
        states = {
            "probe_current": "probe_only",
            "unchanged": "unchanged",
            "accepted": "published",
        }
        key = next(k for k, j in jobs.items() if j["phase"] == "us")
        add(key, states.get(status, "failed") if clean else "failed", us)
    if overseas is not None:
        _paired_times(overseas, "started", "ended", day)
        if (
            overseas.get("dry") is not False
            or overseas.get("replay") is not False
            or not overseas.get("run")
            or overseas.get("ok") is False
            and not overseas.get("results")
        ):
            raise ValueError("not_scheduled_editions")
        checks = due_groups(ledger, day)
        products = Counter(d["group"] for d in data["datasets"] if "group" in d)
        if set(overseas["results"]) - checks.keys():
            raise ValueError("unknown_edition_group")
        for group, info in checks.items():
            outcome = overseas["results"].get(group)
            stamp = ledger[group]
            current = overseas["coverage"].get(group, {})
            matching = stamp["run"] == overseas["run"] and stamp["date"] == str(day)
            state = "failed"
            if (
                current.get("products") == products[group]
                and current.get("rows", 0) > 0
            ):
                if outcome is None and not matching and not info["due"]:
                    state = "not_due"
                elif (
                    outcome
                    and matching
                    and outcome.get("committed") is True
                    and outcome.get("plan", {}).get("sha") == stamp["sha"]
                ):
                    state = "verified"
            add(
                "overseas/edition." + group,
                state,
                [overseas, stamp],
                next_check=info["next_check"],
            )
    if journal is not None:
        if (
            journal["binding"]["baseline"] != data["baseline"]
            or journal["binding"]["mode"] != "production"
            or not journal["binding"]["deployment"]
            or fingerprint(journal["jobs"]) != journal["sha"]
        ):
            raise ValueError("unbound_journal")
        for key, row in journal["jobs"].items():
            if row["check_date"] != str(day):
                continue
            if (
                row["id"] != key
                or any(row[k] != v for k, v in journal["binding"].items())
                or (
                    row["status"] in SUCCESS
                    and (not row.get("checked") or not row.get("proof"))
                )
            ):
                raise ValueError("invalid_journal_row")
            add(key, row["status"], row)
    return {
        "baseline": data["baseline"],
        "day": str(day),
        "observation_credit": False,
        "production_writes": False,
        "received": len(output),
        "unseen": sorted(set(jobs) - output.keys()),
        "by_state": dict(Counter(row["state"] for row in output.values())),
        "branches": output,
    }
