"""Validated current fund pages; fee sections share one source observation."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import re
from collections import OrderedDict
from datetime import datetime
from io import StringIO
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

FRONT_PURCHASE = "申购费率（前端）"
BACK_PURCHASE = "申购费率（后端）"
# Candidates only: both current overview pages must confirm the pair and name.
BACKEND_FUND_CODES = {
    "006050": "006049", "051011": "050011", "100036": "100035",
    "519681": "519680", "519994": "519995", "519996": "519997",
}
FUND_PAGE_CONTRACT_VERSION = "20261104-v1"


def fee_indicator_for_code(symbol, indicator):
    return BACK_PURCHASE if symbol in BACKEND_FUND_CODES and indicator == FRONT_PURCHASE else indicator


class FundPageError(ValueError):
    """A response cannot be accepted as a fund source observation."""


class FundSourceRateLimit(FundPageError):
    """The provider requested a source-wide pause."""


class FundSourceAccessError(FundPageError):
    """The provider requires access or verification."""


def download_fund_page(kind: str, symbol: str):
    if kind not in {"jjfl", "jbgk"} or not re.fullmatch(r"\d{6}", symbol):
        raise FundPageError("Invalid fund page identity")
    url = f"https://fundf10.eastmoney.com/{kind}_{symbol}.html"
    response = requests.get(url, timeout=(10, 30))
    response.raise_for_status()
    html = response.content.decode("utf-8", errors="strict")
    if re.search(r"frequency\s*capped|too many requests|访问过于频繁|访问频率限制", html, re.I):
        raise FundSourceRateLimit("Fund source rate limit page")
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(strip=True) if soup.title else ""
    if re.search(r"验证码|安全验证|访问验证|登录|登入|access denied|captcha|verify you are human|sign in|log in", title, re.I):
        raise FundSourceAccessError("Fund source requires verification")
    expected = "基金费率" if kind == "jjfl" else "基金基本概况"
    page_code = re.search(r"[（(](\d{6})[）)]", title)
    allowed = {symbol}
    if kind == "jjfl" and symbol in BACKEND_FUND_CODES:
        allowed.add(BACKEND_FUND_CODES[symbol])
    if not page_code or page_code[1] not in allowed or expected not in title:
        raise FundPageError(f"Fund page identity mismatch: {kind}/{symbol}, title={title[:120]!r}")
    return html, {
        "url": url,
        "fund_code": symbol,
        "kind": kind,
        "observed_at": datetime.now().astimezone().isoformat(),
        "sha256": hashlib.sha256(response.content).hexdigest(),
        "bytes": len(response.content),
        "page_fund_code": page_code[1],
    }


def parse_fee_sections(html: str):
    soup = BeautifulSoup(html, "html.parser")
    headings = soup.select("h4.t")
    names = [re.sub(r"\s+", "", h.get_text()) for h in headings]
    if not names and soup.title and re.search(r"\(\d{6}\)基金费率", soup.title.get_text(strip=True)):
        detail = soup.select_one(".detail")
        if detail and "其他基金基金费率查询" in detail.get_text() and not detail.select("table"):
            return {}, {"page": "source_empty_template"}
    if not {"交易状态", "申购与赎回金额", "运作费用"}.intersection(names):
        raise FundPageError("Missing fund fee page structure")
    tables = {}
    unavailable = {}
    for heading, name in zip(headings, names):
        # Ignore tooltips appended to the heading itself.
        name = name.split("◆", 1)[0]
        if name not in {"申购费率", "申购费率（前端）", "申购费率（后端）", "赎回费率", "运作费用"}:
            continue
        table = heading.find_next("table")
        if table is None or table.find_previous("h4", class_="t") is not heading:
            section = heading.find_parent("div", class_="boxitem")
            labels = section.select(".tbnull") if section else []
            if section is not None and len(section.select("h4.t")) == 1 and labels and all(
                re.fullmatch(r"暂无数据[!！。]?", label.get_text(strip=True)) for label in labels
            ):
                unavailable[name] = "source_explicit_no_data"
                continue
            raise FundPageError(f"Missing table for present fee section: {name}")
        frames = pd.read_html(StringIO(str(table)))
        if len(frames) != 1 or frames[0].empty or name in tables:
            raise FundPageError(f"Invalid or duplicate fee table: {name}")
        tables[name] = frames[0]
    if "申购费率（前端）" not in tables and "申购费率" in tables:
        tables["申购费率（前端）"] = tables["申购费率"]
    if "申购费率" in unavailable:
        unavailable.setdefault(FRONT_PURCHASE, unavailable["申购费率"])
    return tables, unavailable


def parse_fee_page(html: str):
    return parse_fee_sections(html)[0]


def parse_overview_page(html: str, symbol: str):
    soup = BeautifulSoup(html, "html.parser")
    for table in soup.find_all("table"):
        if "基金全称" not in table.get_text() or "基金代码" not in table.get_text():
            continue
        frame = pd.read_html(StringIO(str(table)))[0]
        if len(frame.columns) != 4:
            raise FundPageError("Unexpected overview table shape")
        result = {}
        for row in frame.itertuples(index=False, name=None):
            for i in (0, 2):
                if pd.notna(row[i]):
                    result[str(row[i]).strip()] = row[i + 1]
        if not re.search(rf"(?<!\d){symbol}(?!\d)", str(result.get("基金代码", ""))):
            if (soup.title and soup.title.get_text(strip=True).startswith(f"({symbol})基金基本概况")
                    and {"基金代码", "基金全称", "基金简称", "基金类型"} <= result.keys()
                    and all(pd.isna(v) or re.fullmatch(r">?\s*-{2,3}", str(v).strip()) for v in result.values())):
                return pd.DataFrame()
            raise FundPageError("Overview fund code mismatch")
        if not result.get("基金全称") or pd.isna(result["基金全称"]):
            raise FundPageError("Missing fund name")
        return pd.DataFrame([result])
    raise FundPageError("Missing fund overview table")


class FundPageClient:
    """A bounded, per-run cache with serialized requests and optional receipts.

    Only a validated page can establish that an optional fee section is absent.
    Failed downloads/parses are never cached as an empty result.
    """

    def __init__(self, api, evidence_dir=None):
        self.api = api
        self.lock = asyncio.Lock()
        self.cache = OrderedDict()
        self.receipts = OrderedDict()
        self.evidence_dir = Path(evidence_dir) if evidence_dir else None
        self.blocked = False

    async def get(self, kind, symbol, stop_event=None):
        async with self.lock:
            return await self._load(kind, symbol, stop_event)

    async def _load(self, kind, symbol, stop_event=None):
        """Called with the lock held, including the two alias-proof pages."""
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError()
        if self.blocked:
            raise FundSourceAccessError("Fund source stopped after access/rate limit response")
        key = (kind, symbol)
        if key in self.cache:
            self.cache.move_to_end(key)
            return self.cache[key]
        await self.api._wait_for_rate_limit()
        try:
            html, receipt = await asyncio.to_thread(download_fund_page, kind, symbol)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code in {401, 403, 407, 429, 514}:
                self.blocked = True
            raise
        except (FundSourceRateLimit, FundSourceAccessError):
            self.blocked = True
            raise
        receipt = dict(receipt)
        receipt.update(kind=kind, fund_code=symbol)
        receipt.setdefault("url", f"https://fundf10.eastmoney.com/{kind}_{symbol}.html")
        receipt.setdefault("sha256", hashlib.sha256(html.encode("utf-8")).hexdigest())
        receipt.setdefault("observed_at", datetime.now().astimezone().isoformat())
        receipt["contract_version"] = FUND_PAGE_CONTRACT_VERSION
        if self.evidence_dir:
            self.evidence_dir.mkdir(parents=True, exist_ok=True)
            path = self.evidence_dir / f"{kind}_{symbol}_{receipt['sha256']}.html.gz"
            if not path.exists():
                path.write_bytes(gzip.compress(html.encode("utf-8")))
        if kind == "jjfl":
            if symbol in BACKEND_FUND_CODES:
                receipt["verified_backend_mapping"] = await self._verify_backend(symbol, stop_event)
            parsed, unavailable = parse_fee_sections(html)
            if symbol in BACKEND_FUND_CODES:
                parsed.pop(FRONT_PURCHASE, None)
                parsed.pop("申购费率", None)
                unavailable[FRONT_PURCHASE] = "not_applicable_backend"
            receipt["unavailable_sections"] = unavailable
        else:
            parsed = parse_overview_page(html, symbol)
        receipt["sections"] = list(parsed) if kind == "jjfl" else list(parsed.columns)
        receipt["observation_status"] = "source_unavailable" if not len(parsed) else "data"
        if self.evidence_dir:
            with (self.evidence_dir / "observations.jsonl").open("a", encoding="utf-8") as out:
                out.write(json.dumps(receipt, ensure_ascii=False) + "\n")
        self.cache[key] = parsed
        self.receipts[key] = receipt
        while len(self.cache) > 32:
            old_key, _ = self.cache.popitem(last=False)
            self.receipts.pop(old_key, None)
        return parsed

    async def _verify_backend(self, symbol, stop_event):
        front = BACKEND_FUND_CODES[symbol]
        donor = await self._load("jbgk", front, stop_event)
        recipient = await self._load("jbgk", symbol, stop_event)
        pair = f"{front}（前端）、{symbol}（后端）"
        if donor.empty or recipient.empty:
            raise FundPageError(f"Missing backend mapping proof: {symbol}")
        left, right = donor.iloc[0], recipient.iloc[0]
        normalize = lambda value: re.sub(r"\s+", "", str(value))
        if (normalize(left["基金代码"]) != pair or normalize(right["基金代码"]) != pair
                or re.fullmatch(r"[-—>\s]*", normalize(left["基金全称"]))
                or normalize(left["基金全称"]) != normalize(right["基金全称"])):
            raise FundPageError(f"Backend mapping changed or disagrees: {symbol}/{front}")
        return {"front_code": front, "back_code": symbol, "code_pair": pair,
                "fund_full_name": str(left["基金全称"]),
                "front_overview": self.receipts[("jbgk", front)],
                "back_overview": self.receipts[("jbgk", symbol)]}
