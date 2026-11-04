import asyncio

import pytest
import requests

from alphahome.fetchers.tasks.fund import eastmoney_fund_pages as pages


def response(status, html):
    result = requests.Response()
    result.status_code = status
    result._content = html.encode("utf-8")
    result.url = "https://fundf10.eastmoney.com/jjfl_000001.html"
    return result


@pytest.mark.parametrize("status,html", [
    (514, "Frequency Capped"), (429, "Too many requests"),
    (200, "Frequency Capped"), (200, "<title>登录</title>"),
    (200, "<title>华夏成长混合(000002)基金费率</title>"),
])
def test_download_rejects_rate_limit_and_wrong_identity(monkeypatch, status, html):
    monkeypatch.setattr(pages.requests, "get", lambda *a, **kw: response(status, html))
    with pytest.raises((requests.HTTPError, pages.FundPageError)):
        pages.download_fund_page("jjfl", "000001")


@pytest.mark.parametrize("kind,title", [("jjfl", "基金费率"), ("jbgk", "基金基本概况")])
def test_download_valid_identity_and_receipt(monkeypatch, kind, title):
    html = f"<title>华夏成长混合(000001){title} _ 基金档案</title>"
    monkeypatch.setattr(pages.requests, "get", lambda *a, **kw: response(200, html))
    text, receipt = pages.download_fund_page(kind, "000001")
    assert text == html
    assert len(receipt["sha256"]) == 64
    assert receipt["observed_at"]


@pytest.mark.parametrize("html", [
    "<title>empty</title>",
    '<h4 class="t">运作费用</h4>',
    '<h4 class="t">运作费用</h4><h4 class="t">赎回费率</h4><table><tr><td>1%</td></tr></table>',
])
def test_fee_missing_structure_or_present_broken_section_is_error(html):
    with pytest.raises(pages.FundPageError):
        pages.parse_fee_page(html)


def test_overview_validates_embedded_fund_identity():
    html = '<table><tr><td>基金全称</td><td>华夏成长</td><td>基金代码</td><td>000001（前端）</td></tr></table>'
    assert pages.parse_overview_page(html, "000001").iloc[0]["基金全称"] == "华夏成长"
    with pytest.raises(pages.FundPageError):
        pages.parse_overview_page(html, "000002")


def test_empty_provider_templates_are_unavailable_but_mismatched_nonempty_pages_still_fail():
    overview = ("<title>(000353)基金基本概况</title><table><tr><td>基金全称</td><td>---</td>"
                "<td>基金简称</td><td>---</td></tr><tr><td>基金代码</td><td>&gt;---</td>"
                "<td>基金类型</td><td>---</td></tr></table>")
    assert pages.parse_overview_page(overview, "000353").empty
    with pytest.raises(pages.FundPageError):
        pages.parse_overview_page(overview.replace("&gt;---", "000352（前端）"), "000353")
    fees = '<title>(000353)基金费率</title><div class="detail">其他基金基金费率查询：</div>'
    assert pages.parse_fee_page(fees) == {}
    with pytest.raises(pages.FundPageError):
        pages.parse_fee_page(fees.replace("其他基金基金费率查询：", "未知页面"))


def test_explicit_empty_fee_section_preserves_other_sections():
    html = ('<div class="boxitem"><h4 class="t">赎回费率</h4>'
            '<label class="tbnull">暂无数据!</label></div>'
            '<div class="boxitem"><h4 class="t">运作费用</h4>'
            '<table><tr><td>管理费率</td><td>0.15%（每年）</td></tr></table></div>')
    tables, unavailable = pages.parse_fee_sections(html)
    assert set(tables) == {"运作费用"}
    assert tables["运作费用"].iloc[0, 1] == "0.15%（每年）"
    assert unavailable == {"赎回费率": "source_explicit_no_data"}
    with pytest.raises(pages.FundPageError):
        pages.parse_fee_sections(html.replace("暂无数据!", "无法加载"))


def test_named_fund_with_empty_purchase_template_is_source_gap():
    html = '<title>兴银瑞升增利债券发起A(028660)基金费率</title><div class="detail">其他基金基金费率查询：</div>'
    assert pages.parse_fee_sections(html) == ({}, {"page": "source_empty_template"})


def test_front_and_back_purchase_schedules_remain_distinct():
    html = '<h4 class="t">交易状态</h4>'
    for title, condition, value in [("申购费率（前端）", "适用金额", "1.50%"),
                                    ("申购费率（后端）", "适用期限", "2.00%")]:
        html += (f'<div class="boxitem"><h4 class="t">{title}</h4><table><tr>'
                 f'<th>{condition}</th><th>申购费率</th></tr><tr><td>条件</td><td>{value}</td>'
                 '</tr></table></div>')
    tables, missing = pages.parse_fee_sections(html)
    assert tables["申购费率（前端）"].iloc[0, 1] == "1.50%"
    assert tables["申购费率（后端）"].iloc[0, 1] == "2.00%"
    assert not missing


@pytest.mark.asyncio
async def test_blocked_source_latches_and_does_not_retry(monkeypatch):
    class Api:
        async def _wait_for_rate_limit(self):
            pass

    calls = []
    def download(*args):
        calls.append(args)
        response(514, "Frequency Capped").raise_for_status()
    monkeypatch.setattr(pages, "download_fund_page", download)
    client = pages.FundPageClient(Api())
    results = await asyncio.gather(client.get("jjfl", "000001"), client.get("jjfl", "000002"), return_exceptions=True)
    assert all(isinstance(r, Exception) for r in results)
    assert client.blocked
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_concurrent_fee_reads_share_validated_observation(monkeypatch):
    class Api:
        async def _wait_for_rate_limit(self):
            pass
    calls = []
    def download(*args):
        calls.append(args)
        return '<h4 class="t">交易状态</h4>', {}
    monkeypatch.setattr(pages, "download_fund_page", download)
    client = pages.FundPageClient(Api())
    assert await asyncio.gather(*(client.get("jjfl", "000001") for _ in range(3))) == [{}, {}, {}]
    assert len(calls) == 1
