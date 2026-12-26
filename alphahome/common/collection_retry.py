"""Classify known transient collection failures and keep retry waits cancellable."""

from __future__ import annotations

import asyncio
import ssl

import aiohttp
import requests


class TransientCollectionError(RuntimeError):
    """A provider or pre-write batch operation can be attempted again."""


class NonRetryableCollectionError(RuntimeError):
    """A permanent failure or consumed claim/quota that must never be retried."""


def is_transient_collection_error(error: BaseException) -> bool:
    tls_errors = (ssl.SSLError, aiohttp.ClientSSLError, requests.exceptions.SSLError)
    if isinstance(error, (NonRetryableCollectionError, *tls_errors)):
        return False
    if isinstance(getattr(error, "__cause__", None), tls_errors):
        return False
    status = getattr(error, "status", None)
    response = getattr(error, "response", None)
    if response is not None:
        status = getattr(response, "status_code", status)
    if isinstance(status, int) and status:
        return status in (408, 429) or 500 <= status < 600
    return isinstance(error, (
        TransientCollectionError, TimeoutError, ConnectionError,
        aiohttp.ClientConnectionError, aiohttp.ClientPayloadError,
        requests.exceptions.ConnectionError, requests.exceptions.Timeout,
    ))


async def wait_for_collection_retry(delay: float, stop_event: asyncio.Event | None) -> bool:
    """Return false if cancellation arrives before the next attempt."""
    if stop_event is None:
        await asyncio.sleep(delay)
        return True
    if stop_event.is_set():
        return False
    if delay:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
        except TimeoutError:
            return not stop_event.is_set()
        return False
    await asyncio.sleep(0)
    return not stop_event.is_set()
