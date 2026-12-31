"""Credential-free, atomic receipts for the production collection entrypoint."""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any, Mapping


def safe_reason(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    if re.search(r"[a-z][a-z0-9+.-]*://|\b(password|passwd|pwd|token|secret|api[_-]?key|authorization)\s*[:=]", value, re.I):
        return "[redacted reason containing connection or credential data]"
    return value[:500]


def task_receipt(result: Mapping[str, Any]) -> dict[str, Any]:
    """Whitelist operational fields; never persist arbitrary API/error payloads."""
    payload = result.get("result")
    payload = payload if isinstance(payload, Mapping) else result
    record = {"task_name": result.get("task_name"), "status": result.get("status")}
    if record["task_name"] == "tinysoft_stock_fina_pit_ext":
        if isinstance(payload.get("validation"), bool):
            record["validation"] = payload["validation"]
        for key in ("skipped_symbol_count", "pit_fetch_errors"):
            if type(payload.get(key)) is int and payload[key] >= 0:
                record[key] = payload[key]
        samples = payload.get("pit_fetch_samples")
        if isinstance(samples, list):
            record["pit_fetch_samples"] = [
                {key: item[key] for key in ("table_id", "first_code", "last_code", "symbol_count", "reason")}
                for item in samples[:10]
                if isinstance(item, Mapping)
                and type(item.get("table_id")) is int
                and type(item.get("symbol_count")) is int
                and item["symbol_count"] > 0
                and item.get("reason") in ("authentication", "rate_limited", "transient", "provider_error")
                and all(isinstance(item.get(k), str) and re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", item[k])
                        for k in ("first_code", "last_code"))
            ]
    for key in ("attempts", "execution_time"):
        value = result.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            record[key] = value
    for key in ("rows", "processed_rows", "saved_rows", "committed_rows", "error_records",
                "failed_batches", "retryable_failed_batches", "saved_batches"):
        value = payload.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            record[key] = value
    if result.get("status") in {"expected_no_data", "expected_skip"}:
        record["reason"] = safe_reason(payload.get("reason"))
    issues = payload.get("pending_review_issues")
    review_count = payload.get("pending_review_count")
    if isinstance(review_count, int) and not isinstance(review_count, bool) and review_count >= 0:
        if review_count > 0 or result.get("status") == "needs_review":
            record["pending_review_count"] = review_count
            record["reason"] = safe_reason(
                payload.get("error") or ("; ".join(str(x) for x in issues) if isinstance(issues, list) else None)
            )
    elif result.get("status") == "needs_review" or (isinstance(issues, list) and issues):
        if isinstance(issues, list):
            record["pending_review_count"] = len(issues)
        record["reason"] = safe_reason(
            payload.get("error") or ("; ".join(str(x) for x in issues) if isinstance(issues, list) else None)
        )
    commit_state = payload.get("commit_state")
    if commit_state in {"committed", "not_committed", "ambiguous"}:
        record["commit_state"] = commit_state
    if result.get("error") or payload.get("error"):
        record["error_present"] = True
    if record["task_name"] in {"akshare_fund_fee_em", "akshare_fund_overview_em"}:
        counts = payload.get("fund_page_outcomes")
        if isinstance(counts, Mapping):
            record["fund_page_outcomes"] = {
                key: counts[key] for key in ("available", "source_empty_page", "source_explicit_no_data",
                    "source_section_absent", "page_error", "parser_error")
                if isinstance(counts.get(key), int) and not isinstance(counts[key], bool) and counts[key] >= 0
            }
        skipped = payload.get("confirmed_source_gaps_skipped")
        if isinstance(skipped, int) and not isinstance(skipped, bool) and skipped >= 0:
            record["confirmed_source_gaps_skipped"] = skipped
        if isinstance(payload.get("source_gap_file"), str):
            record["source_gap_file"] = safe_reason(payload["source_gap_file"])
    return record


def write_receipt(path: Path, record: Mapping[str, Any]) -> str:
    """Publish a complete JSON file atomically without touching business data."""
    encoded = json.dumps(record, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False).encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return hashlib.sha256(encoded).hexdigest()


def terminal_receipt_missing(updater) -> bool:
    """Collection can commit successfully even if the terminal receipt failed."""
    return updater.receipt_dir is not None and not updater.receipt_recorded
