"""Single-stream collection policy for routine fund-page snapshots."""

import asyncio
import json
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import pandas as pd
import requests

from .eastmoney_fund_pages import (
    FundPageClient, FundSourceAccessError, FundSourceRateLimit,
)


_COLLECTION_SCOPE = ContextVar("fund_page_collection_scope", default=None)


@contextmanager
def fund_page_collection_scope():
    """Keep a source stop until the entire explicit collection run finishes."""
    token = _COLLECTION_SCOPE.set({})
    try:
        yield
    finally:
        _COLLECTION_SCOPE.reset(token)


class FundSourcePolicy:
    def __init__(self, api):
        self.api = api
        self.lock = asyncio.Lock()
        self.blocked = False
        self.api.request_interval = max(1.25, getattr(api, "request_interval", 1.25))
        self.floor = self.api.request_interval if self.api.request_interval > 1.25 else 0.75


def shared_fund_source_policy(api):
    """Fee and overview tasks in one collector share pacing and source stops."""
    loop = asyncio.get_running_loop()
    scope = _COLLECTION_SCOPE.get()
    if scope is None:
        # Direct task use outside the collector: loop-owned state also survives
        # the first task being collected. No global reference retains the loop.
        scope = getattr(loop, "_alphahome_fund_page_scope", None)
        if scope is None:
            scope = {}
            loop._alphahome_fund_page_scope = scope
    policy = scope.get("policy")
    if policy is None:
        policy = FundSourcePolicy(api)
        scope["policy"] = policy
    return policy


def retry_after_seconds(response):
    value = response.headers.get("Retry-After") if response is not None else None
    if not value:
        return 0
    try:
        return max(0, int(value))
    except ValueError:
        try:
            return max(0, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return 0


class AdaptiveFundPageClient(FundPageClient):
    """One request at a time; an individual rejected page never proves fee absence."""

    def __init__(self, api, evidence_dir, source_policy=None):
        self.source_policy = source_policy or FundSourcePolicy(api)
        super().__init__(self.source_policy.api, evidence_dir)
        self.policy_lock = self.source_policy.lock
        self.failed_pages = set()
        self.failure_reasons = {}
        self.good_pages = 0
        self.transport_gaps = 0
        self.floor = self.source_policy.floor

    def record(self, event, **details):
        record = {"at": datetime.now().astimezone().isoformat(), "event": event, **details}
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        with (self.evidence_dir / "collection_events.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")

    def page_gap(self, kind, symbol, error):
        self.record("page_gap", kind=kind, fund_code=symbol, reason=str(error)[:500])
        self.failed_pages.add((kind, symbol))
        self.failure_reasons[(kind, symbol)] = str(error)[:500]

    async def _backoff(self, seconds, stop_event):
        if stop_event is None:
            await asyncio.sleep(seconds)
            return
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            return
        raise asyncio.CancelledError()

    async def get(self, kind, symbol, stop_event=None):
        async with self.policy_lock:
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError()
            if self.blocked:
                raise FundSourceAccessError("Fund source stopped; no further requests in this run")
            if self.source_policy.blocked:
                raise FundSourceAccessError("Fund source stopped by another fund-page task")
            self.floor = max(self.floor, self.source_policy.floor)
            key = (kind, symbol)
            if key in self.cache:
                return self.cache[key]
            failures = 0
            while key not in self.failed_pages:
                response = None
                try:
                    data = await super().get(kind, symbol, stop_event)
                except FundSourceAccessError as exc:
                    self.blocked = True
                    self.source_policy.blocked = True
                    self.record("source_access_stop", kind=kind, fund_code=symbol, reason=str(exc))
                    raise
                except FundSourceRateLimit:
                    limited = True
                except requests.HTTPError as exc:
                    response = exc.response
                    status = response.status_code if response is not None else 0
                    if status in (401, 403, 407):
                        self.blocked = True
                        self.source_policy.blocked = True
                        self.record("source_access_stop", kind=kind, fund_code=symbol, status=status)
                        raise FundSourceAccessError(f"HTTP {status}") from exc
                    limited = status in (429, 514) or bool(retry_after_seconds(response))
                    if not limited and status in (400, 404, 410, 422):
                        self.page_gap(kind, symbol, exc)
                        break
                    if not limited and not 500 <= status < 600:
                        raise
                except requests.exceptions.SSLError as exc:
                    # A peer closing TLS early is a retryable transport failure.
                    # Certificate and other TLS failures remain fatal.
                    if "UNEXPECTED_EOF_WHILE_READING" not in str(exc) and "SSLEOFError" not in str(exc):
                        self.source_policy.blocked = True
                        raise
                    limited = False
                except requests.exceptions.ProxyError:
                    self.source_policy.blocked = True
                    raise
                except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                    limited = False
                except (ValueError, IndexError) as exc:
                    self.page_gap(kind, symbol, exc)
                    break
                else:
                    self.transport_gaps = 0
                    self.good_pages += 1
                    if self.good_pages >= 150 and self.api.request_interval > self.floor:
                        self.api.request_interval = max(self.floor, round(self.api.request_interval * 0.85, 2))
                        self.record("pace", interval=self.api.request_interval)
                        self.good_pages = 0
                    return data
                failures += 1
                self.good_pages = 0
                if not limited and failures >= 2:
                    self.transport_gaps += 1
                    if self.transport_gaps >= 3:
                        self.record("source_backoff", limited=False, seconds=900, reason="consecutive transport errors")
                        await self._backoff(900, stop_event)
                        self.transport_gaps = 0
                    self.page_gap(kind, symbol, "Repeated transport or server error")
                    break
                delay = min(3600, (900 if limited else 30) * 2 ** min(failures - 1, 7))
                delay = max(delay, retry_after_seconds(response))
                self.api.request_interval = max(self.floor, min(6, max(1.5, self.api.request_interval * 1.5)))
                if limited:
                    self.floor = max(self.floor, self.api.request_interval)
                    self.source_policy.floor = self.floor
                self.record("source_backoff", kind=kind, fund_code=symbol, limited=limited,
                            seconds=delay, interval=self.api.request_interval)
                await self._backoff(delay, stop_event)
                self.blocked = False
            return {} if kind == "jjfl" else pd.DataFrame()
