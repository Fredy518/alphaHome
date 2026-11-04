import asyncio
import json

import pytest
import requests
import time_machine

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.tasks.fund import eastmoney_fund_pages as pages
from alphahome.fetchers.tasks.fund import fund_page_updates as updates
from alphahome.fetchers.tasks.fund.akshare_fund_fee_em import AkShareFundFeeEmTask
from alphahome.fetchers.tasks.fund.akshare_fund_overview_em import AkShareFundOverviewEmTask


class DB:
    async def table_exists(self, target):
        return False

    async def get_latest_date(self, *args):
        return None

    async def get_latest_update_time(self, *args):
        return None

    async def get_column_names(self, *args):
        return []


class Api:
    request_interval = 1.25

    async def _wait_for_rate_limit(self):
        pass


def fee_html(code, *, empty_redemption=True):
    redemption = ('<label class="tbnull">暂无数据!</label>' if empty_redemption else
                  '<table><tr><th>适用期限</th><th>赎回费率</th></tr><tr><td>小于7天</td><td>1.50%</td></tr></table>')
    return (f'<title>示例({code})基金费率</title>'
            '<div class="boxitem"><h4 class="t">运作费用</h4>'
            '<table><tr><td>管理费率</td><td>0.15%（每年）</td><td>托管费率</td><td>0.05%（每年）</td></tr></table></div>'
            '<div class="boxitem"><h4 class="t">申购费率（前端）</h4>'
            '<table><tr><th>适用金额</th><th>费率</th></tr><tr><td>小于100万元</td><td>1.00%</td></tr></table></div>'
            '<div class="boxitem"><h4 class="t">申购费率（后端）</h4>'
            '<table><tr><th>适用期限</th><th>费率</th></tr><tr><td>小于1年</td><td>2.00%</td></tr></table></div>'
            f'<div class="boxitem"><h4 class="t">赎回费率</h4>{redemption}</div>')


def overview_html(code, pair, name="示例证券投资基金"):
    return (f'<title>({code})基金基本概况</title><table><tr><td>基金全称</td>'
            f'<td>{name}</td><td>基金代码</td><td>{pair}</td></tr></table>')


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(updates, "DEFAULT_EVIDENCE_ROOT", tmp_path)


def make_task(tmp_path, codes, **config):
    return AkShareFundFeeEmTask(db_connection=DB(), api=Api(), update_type=UpdateTypes.SMART,
                               task_config={"fund_codes": codes, "page_evidence_dir": str(tmp_path), **config})


@pytest.mark.asyncio
@pytest.mark.parametrize("back,front", list(pages.BACKEND_FUND_CODES.items()))
async def test_regular_task_verifies_each_backend_pair_and_never_copies_front_fee(tmp_path, monkeypatch, back, front):
    pair = f"{front}（前端）、{back}（后端）"
    requested = []

    def get(url, **kwargs):
        requested.append(url)
        kind, code = url.rsplit("/", 1)[-1].removesuffix(".html").split("_")
        html = fee_html(front) if kind == "jjfl" else overview_html(code, pair)
        response = requests.Response()
        response.status_code, response.url, response._content = 200, url, html.encode()
        return response

    monkeypatch.setattr(pages.requests, "get", get)
    task = make_task(tmp_path, [back])
    batches = await task.get_batch_list()
    assert {b["indicator"] for b in batches} == {pages.BACK_PURCHASE, "赎回费率", "运作费用"}
    frames = [await task.fetch_batch(b) for b in batches]
    assert frames[0].iloc[0]["fee_rate_pct"] == 2.0
    assert frames[0].iloc[0]["indicator"] == pages.BACK_PURCHASE
    assert frames[1] is None and len(frames[2]) == 2
    source = json.loads(frames[0].iloc[0]["raw_json"])["_source"]
    assert source["verified_backend_mapping"]["code_pair"] == pair
    assert source["page_fund_code"] == front
    assert len(requested) == 3  # Fee plus two independent overview proofs, shared across sections.
    resumed = make_task(tmp_path, [back])
    assert {b["indicator"] for b in await resumed.get_batch_list()} == {pages.BACK_PURCHASE, "运作费用"}
    # Available observations do not prove that the corresponding DB rows were committed.
    assert pages.FRONT_PURCHASE not in task._fund_pages.cache[("jjfl", back)]


@pytest.mark.asyncio
async def test_changed_backend_proof_stays_retryable_and_next_fund_runs(tmp_path, monkeypatch):
    calls = []
    def download(kind, code):
        calls.append((kind, code))
        if kind == "jjfl":
            return fee_html("006049" if code == "006050" else code), {}
        name = "不同基金" if code == "006050" else "示例证券投资基金"
        return overview_html(code, "006049（前端）、006050（后端）", name), {}
    monkeypatch.setattr(pages, "download_fund_page", download)
    task = make_task(tmp_path, ["006050", "000001"])
    batches = await task.get_batch_list()
    assert all([await task.fetch_batch(b) is None for b in batches[:3]])
    assert await task.fetch_batch(batches[3]) is not None
    assert calls.count(("jjfl", "006050")) == 1
    assert len([b for b in await make_task(tmp_path, ["006050"]).get_batch_list()]) == 3
    result = {"status": "success", "rows": 1}
    await task._post_execute(result)
    assert result["status"] == "partial_success" and result["fund_page_outcomes"]["page_error"] == 3


@pytest.mark.asyncio
async def test_source_gap_retry_override_month_rollover_and_resolution(tmp_path, monkeypatch):
    monkeypatch.setattr(pages, "download_fund_page", lambda kind, code: (fee_html(code), {}))
    with time_machine.travel("2026-11-04 12:00:00", tick=False):
        task = make_task(tmp_path, ["000001"])
        batches = await task.get_batch_list()
        await task.fetch_batch(next(b for b in batches if b["indicator"] == "赎回费率"))
        assert len(await make_task(tmp_path, ["000001"]).get_batch_list()) == 2
        assert len(await make_task(tmp_path, ["000001"], retry_source_gaps=True).get_batch_list()) == 3
        assert len(await make_task(tmp_path, ["000001"], force_refresh=True).get_batch_list()) == 3
        assert len(await make_task(tmp_path, ["000001"]).get_batch_list(force_refresh=True)) == 3
    with time_machine.travel("2026-12-01 12:00:00", tick=False):
        assert len(await make_task(tmp_path, ["000001"]).get_batch_list()) == 3
    with time_machine.travel("2026-11-05 12:00:00", tick=False):
        monkeypatch.setattr(pages, "download_fund_page", lambda kind, code: (fee_html(code, empty_redemption=False), {}))
        task = make_task(tmp_path, ["000001"], retry_source_gaps=True)
        batch = next(b for b in await task.get_batch_list() if b["indicator"] == "赎回费率")
        assert await task.fetch_batch(batch) is not None
        assert len(await make_task(tmp_path, ["000001"]).get_batch_list()) == 3


@pytest.mark.asyncio
async def test_broken_gap_evidence_or_contract_never_suppresses_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(pages, "download_fund_page", lambda kind, code: (fee_html(code), {}))
    task = make_task(tmp_path, ["000001"])
    batch = next(b for b in await task.get_batch_list() if b["indicator"] == "赎回费率")
    await task.fetch_batch(batch)
    page = next(tmp_path.glob("jjfl_*.gz"))
    original = page.read_bytes()
    page.write_bytes(b"broken gzip")
    assert len(await make_task(tmp_path, ["000001"]).get_batch_list()) == 3
    page.write_bytes(original)
    path = tmp_path / "source_gaps.jsonl"
    record = json.loads(path.read_text("utf-8"))
    record["contract_version"] = "old"
    path.write_text(json.dumps(record) + "\n", encoding="utf-8")
    assert len(await make_task(tmp_path, ["000001"]).get_batch_list()) == 3
    record["contract_version"] = pages.FUND_PAGE_CONTRACT_VERSION
    path.write_text(json.dumps(record) + '\n{"status":"avail', encoding="utf-8")
    assert len(await make_task(tmp_path, ["000001"]).get_batch_list()) == 3


@pytest.mark.asyncio
async def test_access_failure_stops_requests_even_when_continue_requested(tmp_path, monkeypatch):
    calls = []
    def forbidden(kind, code):
        calls.append(code)
        response = requests.Response()
        response.status_code = 403
        response.raise_for_status()
    monkeypatch.setattr(pages, "download_fund_page", forbidden)
    task = make_task(tmp_path, ["000001", "000002"], continue_on_stream_batch_failure=True)
    assert not task._continue_on_stream_batch_failure({"continue_on_stream_batch_failure": True})
    batches = await task.get_batch_list()
    for batch in (batches[0], batches[3]):
        with pytest.raises(pages.FundSourceAccessError):
            await task.fetch_batch(batch)
    assert calls == ["000001"]
    assert not (tmp_path / "source_gaps.jsonl").exists()


@pytest.mark.asyncio
async def test_backoff_cancellation_is_prompt_and_not_a_gap(tmp_path):
    client = updates.AdaptiveFundPageClient(Api(), tmp_path)
    stop = asyncio.Event()
    waiting = asyncio.create_task(client._backoff(900, stop))
    stop.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(waiting, timeout=1)
    assert not client.failed_pages


@pytest.mark.asyncio
async def test_fee_and_overview_share_source_pacing_and_access_stop(tmp_path, monkeypatch):
    fee = make_task(tmp_path / "fees", ["000001"])
    overview = AkShareFundOverviewEmTask(db_connection=DB(), api=Api(), update_type=UpdateTypes.SMART,
        task_config={"fund_codes": ["000001"], "page_evidence_dir": str(tmp_path / "overview")})
    left, right = fee._page_client(), overview._page_client()
    assert left.policy_lock is right.policy_lock and left.api is right.api
    def denied(*args):
        raise pages.FundSourceAccessError("captcha")
    monkeypatch.setattr(pages, "download_fund_page", denied)
    with pytest.raises(pages.FundSourceAccessError):
        await left.get("jjfl", "000001")
    monkeypatch.setattr(pages, "download_fund_page", lambda *args: pytest.fail("must not request after source stop"))
    with pytest.raises(pages.FundSourceAccessError):
        await right.get("jbgk", "000001")


@pytest.mark.asyncio
async def test_regular_execute_only_source_gaps_is_expected_and_resumable(tmp_path, monkeypatch):
    code = "000353"
    html = f'<title>({code})基金费率</title><div class="detail">其他基金基金费率查询：</div>'
    monkeypatch.setattr(pages, "download_fund_page", lambda *args: (html, {}))
    result = await make_task(tmp_path, [code]).execute()
    assert result["status"] == "expected_no_data" and result["reason"]
    assert result["fund_page_outcomes"] == {"source_empty_page": 3}
    monkeypatch.setattr(pages, "download_fund_page", lambda *args: pytest.fail("same-month gap must not be requested"))
    result = await make_task(tmp_path, [code]).execute()
    assert result["status"] == "expected_no_data" and result["reason"]


@pytest.mark.asyncio
async def test_regular_execute_preserves_good_rows_and_reports_bad_page(tmp_path, monkeypatch):
    def download(kind, code):
        return ("unknown layout", {}) if code == "000001" else (fee_html(code), {})
    monkeypatch.setattr(pages, "download_fund_page", download)
    task = make_task(tmp_path, ["000001", "000002"])
    saved = []
    async def save(frames, **kwargs):
        saved.extend(frames)
        return {"rows": sum(len(f) for f in frames), "table_checked": True}
    monkeypatch.setattr(task, "_save_stream_buffer", save)
    result = await task.execute()
    assert result["status"] == "partial_success" and result["rows"] == 3
    assert result["fund_page_outcomes"]["page_error"] == 3
    assert {code for frame in saved for code in frame.fund_code} == {"000002"}


@pytest.mark.asyncio
async def test_regular_execute_stops_at_access_restriction(tmp_path, monkeypatch):
    calls = []
    def download(kind, code):
        calls.append(code)
        raise pages.FundSourceAccessError("captcha")
    monkeypatch.setattr(pages, "download_fund_page", download)
    result = await make_task(tmp_path, ["000001", "000002"]).execute()
    assert result["status"] == "error" and calls == ["000001"]


@pytest.mark.asyncio
async def test_source_stop_survives_finished_task_and_resets_only_in_next_collection():
    from alphahome.fetchers.tasks.fund.adaptive_fund_pages import fund_page_collection_scope, shared_fund_source_policy
    with fund_page_collection_scope():
        first = shared_fund_source_policy(Api())
        first.blocked = True
        del first
        assert shared_fund_source_policy(Api()).blocked
    with fund_page_collection_scope():
        assert not shared_fund_source_policy(Api()).blocked
