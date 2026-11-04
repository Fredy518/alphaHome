import json

import pytest
import requests

from alphahome.fetchers.tasks.fund import eastmoney_fund_pages as pages
from alphahome.fetchers.tasks.fund import adaptive_fund_pages as adaptive


class Api:
    async def _wait_for_rate_limit(self):
        pass


def ok_page():
    html = '<h4 class="t">交易状态</h4>'
    import hashlib
    return html, {"sha256": hashlib.sha256(html.encode()).hexdigest()}


@pytest.mark.asyncio
async def test_wrong_fund_is_logged_once_and_next_page_runs(tmp_path, monkeypatch):
    calls = []
    def download(kind, code):
        calls.append(code)
        if code == "006050":
            raise pages.FundPageError("wrong fund")
        return ok_page()
    monkeypatch.setattr(pages, "download_fund_page", download)
    client = adaptive.AdaptiveFundPageClient(Api(), tmp_path)
    for code in ("006050", "006050", "006051"):
        await client.get("jjfl", code)
    assert calls == ["006050", "006051"]
    assert json.loads((tmp_path / "collection_events.jsonl").read_text())["event"] == "page_gap"
    assert len((tmp_path / "observations.jsonl").read_text().splitlines()) == 1


@pytest.mark.asyncio
async def test_limit_honors_retry_after_and_retries_same_fund_without_counting_gap(tmp_path, monkeypatch):
    calls, waits = [], []
    def download(kind, code):
        calls.append(code)
        if len(calls) == 1:
            response = requests.Response()
            response.status_code = 429
            response.headers["Retry-After"] = "1800"
            response.raise_for_status()
        return ok_page()
    async def sleep(seconds):
        waits.append(seconds)
    monkeypatch.setattr(pages, "download_fund_page", download)
    monkeypatch.setattr(adaptive.asyncio, "sleep", sleep)
    client = adaptive.AdaptiveFundPageClient(Api(), tmp_path)
    await client.get("jjfl", "000001")
    assert calls == ["000001", "000001"] and waits == [1800]
    assert not client.failed_pages and client.floor > 1.25


@pytest.mark.asyncio
async def test_forbidden_response_is_not_treated_as_a_fund_gap(tmp_path, monkeypatch):
    def forbidden(*_):
        response = requests.Response()
        response.status_code = 403
        response.raise_for_status()
    monkeypatch.setattr(pages, "download_fund_page", forbidden)
    client = adaptive.AdaptiveFundPageClient(Api(), tmp_path)
    with pytest.raises(pages.FundSourceAccessError):
        await client.get("jjfl", "000001")
    assert not client.failed_pages


@pytest.mark.asyncio
async def test_tls_peer_eof_retries_but_certificate_errors_stop(tmp_path, monkeypatch):
    calls, waits = [], []
    def download(kind, code):
        calls.append(code)
        if len(calls) == 1:
            raise requests.exceptions.SSLError("[SSL: UNEXPECTED_EOF_WHILE_READING]")
        return ok_page()
    async def sleep(seconds):
        waits.append(seconds)
    monkeypatch.setattr(pages, "download_fund_page", download)
    monkeypatch.setattr(adaptive.asyncio, "sleep", sleep)
    client = adaptive.AdaptiveFundPageClient(Api(), tmp_path)
    await client.get("jjfl", "000001")
    assert calls == ["000001", "000001"] and waits == [30]
    assert not client.failed_pages
    def bad_certificate(*args):
        raise requests.exceptions.SSLError("[SSL: CERTIFICATE_VERIFY_FAILED]")
    monkeypatch.setattr(pages, "download_fund_page", bad_certificate)
    with pytest.raises(requests.exceptions.SSLError, match="CERTIFICATE_VERIFY_FAILED"):
        await client.get("jjfl", "000002")
