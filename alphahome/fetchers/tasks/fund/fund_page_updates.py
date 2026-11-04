"""Routine fund-page evidence, monthly source gaps, and safe task defaults."""

import gzip
import hashlib
import json
import re
import zlib
from collections import Counter
from datetime import datetime
from pathlib import Path

from .adaptive_fund_pages import AdaptiveFundPageClient, shared_fund_source_policy
from .eastmoney_fund_pages import FUND_PAGE_CONTRACT_VERSION, BACKEND_FUND_CODES


DEFAULT_EVIDENCE_ROOT = Path(__file__).resolve().parents[4] / "artifacts" / "fund_page_updates"
SOURCE_GAPS = {"source_empty_page", "source_explicit_no_data", "source_section_absent"}


class FundPageGapStore:
    """Only source-confirmed gaps with intact evidence suppress a monthly retry.

    Available observations never substitute for committed database rows. Parser,
    identity and transport errors stay retryable, including in the same month.
    """

    def __init__(self, directory):
        self.directory = Path(directory)
        self.path = self.directory / "source_gaps.jsonl"
        self.latest = {}
        self._valid_pages = {}
        if self.path.exists():
            for line in self.path.read_text("utf-8").splitlines():
                try:
                    entry = json.loads(line)
                    key = (entry["snapshot_month"], entry["kind"], entry["fund_code"], entry["indicator"])
                    self.latest[key] = entry
                except (ValueError, KeyError, TypeError):
                    # An interrupted append may contain a later resolution.
                    # Forget preceding decisions rather than reusing stale gaps.
                    self.latest.clear()

    def record(self, kind, code, indicator, snapshot_date, status, source=None, reason=None):
        month = str(snapshot_date)[:7]
        key = (month, kind, code, indicator)
        entry = {"snapshot_month": month, "snapshot_date": str(snapshot_date), "kind": kind,
                 "fund_code": code, "indicator": indicator, "status": status,
                 "contract_version": FUND_PAGE_CONTRACT_VERSION, "source": source, "reason": reason}
        previous = self.latest.get(key)
        previous_content = {k: v for k, v in (previous or {}).items() if k != "recorded_at"}
        if (status == "available" and previous is None) or previous_content == entry:
            return
        entry["recorded_at"] = datetime.now().astimezone().isoformat()
        self.directory.mkdir(parents=True, exist_ok=True)
        # Preserve an interrupted tail as evidence, without joining the next JSON object to it.
        needs_newline = False
        if self.path.exists() and self.path.stat().st_size:
            with self.path.open("rb") as stream:
                stream.seek(-1, 2)
                needs_newline = stream.read(1) != b"\n"
        with self.path.open("a", encoding="utf-8") as stream:
            if needs_newline:
                stream.write("\n")
            stream.write(json.dumps(entry, ensure_ascii=False) + "\n")
        self.latest[key] = entry

    def _intact_page(self, source, month):
        if not isinstance(source, dict) or str(source.get("observed_at", ""))[:7] != month:
            return False
        kind, code, sha = (source.get(key, "") for key in ("kind", "fund_code", "sha256"))
        if (kind not in {"jjfl", "jbgk"} or not isinstance(code, str) or not isinstance(sha, str)
                or not re.fullmatch(r"\d{6}", code) or not re.fullmatch(r"[a-f0-9]{64}", sha)):
            return False
        key = (kind, code, sha)
        if key not in self._valid_pages:
            try:
                raw = gzip.decompress((self.directory / f"{kind}_{code}_{sha}.html.gz").read_bytes())
                self._valid_pages[key] = hashlib.sha256(raw).hexdigest() == sha
            except (OSError, EOFError, zlib.error):
                self._valid_pages[key] = False
        return self._valid_pages[key]

    def confirmed(self, kind, code, indicator, month):
        entry = self.latest.get((month, kind, code, indicator), {})
        source = entry.get("source") or {}
        if (entry.get("contract_version") != FUND_PAGE_CONTRACT_VERSION
                or entry.get("status") not in SOURCE_GAPS
                or source.get("kind") != kind or source.get("fund_code") != code
                or not self._intact_page(source, month)):
            return False
        proof = source.get("verified_backend_mapping")
        if kind == "jjfl" and code in BACKEND_FUND_CODES:
            if (not isinstance(proof, dict) or proof.get("back_code") != code
                    or proof.get("front_code") != BACKEND_FUND_CODES[code]):
                return False
        return not proof or all(self._intact_page(proof.get(side), month)
                                for side in ("front_overview", "back_overview"))


class FundPageTaskMixin:
    """Shared by fee and overview tasks; no changes to unrelated AkShare tasks."""

    default_request_interval = 1.25
    default_concurrent_limit = 1
    default_continue_on_stream_batch_failure = False

    def _continue_on_stream_batch_failure(self, kwargs=None):
        # Individual bad pages are recorded inside the client. Anything escaping
        # it is a source/access, persistence or validation failure and must stop.
        return False

    def _page_gap_store(self):
        month = self._current_snapshot_month_window()[0].strftime("%Y-%m")
        configured = self.task_specific_config.get("page_evidence_dir")
        directory = Path(configured) if configured else DEFAULT_EVIDENCE_ROOT / month / self.table_name
        if getattr(self, "_gap_store_directory", None) != directory:
            self._gap_store = FundPageGapStore(directory)
            self._gap_store_directory = directory
        return self._gap_store

    def _page_client(self):
        if not hasattr(self, "_fund_pages"):
            self._fund_pages = AdaptiveFundPageClient(
                self.api, self._page_gap_store().directory, shared_fund_source_policy(self.api))
            self._owns_page_client = True
        return self._fund_pages

    async def _pre_execute(self, stop_event=None, **kwargs):
        if getattr(self, "_owns_page_client", False):
            del self._fund_pages
            self._owns_page_client = False
        self._page_outcomes = {}
        await super()._pre_execute(stop_event=stop_event, **kwargs)

    def _exclude_confirmed_source_gaps(self, batches, kind, **kwargs):
        self._smart_skip_reason = None
        self._confirmed_source_gaps_skipped = 0
        config = self.task_specific_config
        forced = any(self._parse_bool(kwargs.get(key, config.get(key)), False)
                     for key in ("force_refresh", "retry_source_gaps"))
        if str(kwargs.get("update_type") or self.update_type).lower() == "smart" and not forced:
            store = self._page_gap_store()
            month = self._current_snapshot_month_window()[0].strftime("%Y-%m")
            before = len(batches)
            batches = [b for b in batches if not store.confirmed(
                kind, b["fund_code"], b.get("indicator", "概况"), month)]
            self._confirmed_source_gaps_skipped = before - len(batches)
            self.logger.info("%s: 本月已核实源站缺项 %s 个，明细 %s", self.name, before - len(batches), store.path)
        if not batches:
            self._smart_skip_reason = "本月已入库，或缺项已有本月原始页面核验记录"
        return batches

    async def _execute_streaming(self, stop_event=None, **kwargs):
        result = await super()._execute_streaming(stop_event=stop_event, **kwargs)
        result["source_gap_file"] = str(self._page_gap_store().path)
        result["confirmed_source_gaps_skipped"] = getattr(self, "_confirmed_source_gaps_skipped", 0)
        return result

    def _record_page_outcome(self, params, kind, has_data):
        client = self._page_client()
        code, indicator = params["fund_code"], params.get("indicator", "概况")
        source = client.receipts.get((kind, code))
        reason = getattr(client, "failure_reasons", {}).get((kind, code))
        if reason is not None or source is None:
            status = "page_error"
        elif has_data:
            status = "available"
        elif (kind == "jbgk" and source["observation_status"] == "source_unavailable"
              or source.get("unavailable_sections", {}).get("page")):
            status = "source_empty_page"
        elif indicator in source.get("unavailable_sections", {}):
            status = source["unavailable_sections"][indicator]
        else:
            status = "source_section_absent"
        self._record_outcome(params, kind, status, source, reason)

    def _record_outcome(self, params, kind, status, source=None, reason=None):
        code, indicator = params["fund_code"], params.get("indicator", "概况")
        if not hasattr(self, "_page_outcomes"):
            self._page_outcomes = {}
        self._page_outcomes[(code, indicator)] = status
        self._page_gap_store().record(kind, code, indicator, self._resolve_snapshot_date(**params), status, source, reason)

    async def _post_execute(self, result, stop_event=None, **kwargs):
        await super()._post_execute(result, stop_event=stop_event, **kwargs)
        counts = Counter(getattr(self, "_page_outcomes", {}).values())
        result["fund_page_outcomes"] = dict(counts)
        result["source_gap_file"] = str(self._page_gap_store().path)
        if counts["page_error"] or counts["parser_error"]:
            result["status"] = "partial_success" if result.get("rows") else "error"
        elif result.get("status") == "no_data" and sum(counts[s] for s in SOURCE_GAPS):
            result.update(status="expected_no_data", reason="所选缺项均有源站原始页面证明，未生成零费率记录")
