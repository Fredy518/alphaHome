"""All US listed securities, one complete date per request; raw share basis."""

import asyncio
from datetime import timedelta

import pandas as pd
import requests

from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.massive import MassiveAPI, MassiveAPIError, MassiveTask
from alphahome.fetchers.sources.massive.equity_test_issues import (
    REVIEWED,
    download_directory,
)
from alphahome.fetchers.sources.massive.massive_task import NEW_YORK


@task_register()
class MassiveStockUsDailyTask(MassiveTask):
    name = "massive_stock_us_daily"
    description = "美股全市场日线（Massive，未复权，不含 OTC）"
    table_name = "stock_us_daily"
    primary_keys = ["ticker", "trade_date"]
    date_column = "trade_date"
    replace_date_snapshots = True
    schema_def = {
        "ticker": {"type": "VARCHAR(64)", "constraints": "NOT NULL"},
        "trade_date": {"type": "DATE", "constraints": "NOT NULL"},
        **{
            field: {"type": "DOUBLE PRECISION", "constraints": "NOT NULL"}
            for field in ("open", "high", "low", "close", "volume")
        },
        "vwap": {"type": "DOUBLE PRECISION"},
        "transactions": {"type": "BIGINT"},
        "bar_timestamp": {"type": "BIGINT", "constraints": "NOT NULL"},
        "adjusted": {"type": "BOOLEAN", "constraints": "NOT NULL"},
        "observed_at": {"type": "TIMESTAMPTZ", "constraints": "NOT NULL"},
    }
    indexes = [{"name": "idx_stock_us_daily_date", "columns": "trade_date"}]

    async def _refresh_test_issues(self, day):
        today = self.now().astimezone(NEW_YORK).date()
        if (
            not isinstance(self.api, MassiveAPI)
            or day < today - timedelta(days=7)
            or getattr(self, "_directory_checked", None) == today
        ):
            return
        # Concurrent batches for adjacent sessions must use the same decision.
        if not hasattr(self, "_directory_lock"):
            self._directory_lock = asyncio.Lock()
        async with self._directory_lock:
            if getattr(self, "_directory_checked", None) == today:
                return
            try:
                self._directory = await asyncio.to_thread(download_directory, today)
            except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
                self._directory = None
                self.logger.warning(
                    "Nasdaq 测试标识刷新失败，沿用已核实清单 (%s)", type(exc).__name__
                )
            self._directory_checked = today

    def _test_mask(self, data):
        mask = data["ticker"].isin(REVIEWED)
        current = getattr(self, "_directory", None)
        if current:
            asof, tests, conflicts = current
            recent = pd.to_datetime(data["trade_date"]).dt.date.between(
                asof - timedelta(days=7), asof + timedelta(days=7)
            )
            if (recent & data["ticker"].isin(conflicts)).any():
                raise MassiveAPIError("测试证券代码可能被正式证券复用，停止替换并复核")
            mask |= recent & data["ticker"].isin(tests)
        return mask

    def _require_coverage(self, data):
        minimum = max(1, int(self.task_specific_config.get("min_daily_records", 1000)))
        if (
            data.empty
            or data["trade_date"].isna().any()
            or (data.groupby("trade_date").size() < minimum).any()
        ):
            raise MassiveAPIError(f"剔除测试证券后，单日记录不足 {minimum}，停止替换")

    def _exclude_test_issues(self, data):
        mask = self._test_mask(data)
        if mask.any():
            rejected = data.loc[mask, "ticker"]
            if set(data.loc[mask, "trade_date"]) - set(data.loc[~mask, "trade_date"]):
                raise MassiveAPIError("交易日仅含测试证券，停止替换")
            data = data.loc[~mask].copy()
            self.logger.info(
                "Massive 日线剔除 %d 条测试证券记录 %s",
                len(rejected),
                sorted(set(rejected)),
            )
        self._require_coverage(data)
        return data

    async def fetch_batch(self, params, stop_event=None):
        day = params["date"]
        payload = await self.api.request(
            f"/v2/aggs/grouped/locale/us/market/stocks/{day}",
            {"adjusted": "false", "include_otc": "false"},
            stop_event,
            # Grouped bars can carry the subscription delay label after day-end.
            # Only completed NY sessions qualify; all snapshot checks still apply.
            allow_delayed=pd.Timestamp(day).date() <= self.latest_complete_session(),
        )
        if payload.get("adjusted") is not False or payload.get("next_url"):
            raise MassiveAPIError("全市场日线必须是完整的未复权响应")
        rows = payload["results"]
        data = pd.DataFrame(rows).rename(
            columns={
                "T": "ticker",
                "o": "open",
                "h": "high",
                "l": "low",
                "c": "close",
                "v": "volume",
                "vw": "vwap",
                "n": "transactions",
                "t": "bar_timestamp",
            }
        )
        required = ["ticker", "open", "high", "low", "close", "volume", "bar_timestamp"]
        if any(field not in data for field in required):
            raise MassiveAPIError("全市场日线缺少必需字段")
        if "otc" in data and data["otc"].fillna(False).any():
            raise MassiveAPIError("未包含 OTC 的请求返回了 OTC 记录")
        dates = (
            pd.to_datetime(data["bar_timestamp"], unit="ms", utc=True, errors="coerce")
            .dt.tz_convert("America/New_York")
            .dt.date
        )
        if not dates.eq(pd.Timestamp(day).date()).all():
            raise MassiveAPIError("行情时间戳与请求的美股交易日不一致")
        data["trade_date"] = dates
        data["adjusted"] = False
        data["observed_at"] = self.now()
        for field in ("vwap", "transactions"):
            if field not in data:
                data[field] = None
        await self._refresh_test_issues(pd.Timestamp(day).date())
        return self._exclude_test_issues(data[list(self.schema_def)])

    def process_data(self, data, **kwargs):
        if (
            data is not None
            and not data.empty
            and {"trade_date", "ticker"} <= set(data)
        ):
            data = self._exclude_test_issues(data)
        data = super().process_data(data, **kwargs)
        if data is None or data.empty:
            return data
        self.require_numbers(data, ("open", "high", "low", "close"))
        self.require_numbers(data, ("volume",), allow_zero=True)
        self.require_numbers(data, ("vwap",), optional=True)
        self.require_numbers(data, ("transactions",), allow_zero=True, optional=True)
        valid = (data["low"] <= data[["open", "close"]].min(axis=1)) & (
            data["high"] >= data[["open", "close"]].max(axis=1)
        )
        if not valid.all():
            raise MassiveAPIError("日线 OHLC 价格关系异常，拒绝保存整个交易日")
        if (data["transactions"].dropna() % 1 != 0).any():
            raise MassiveAPIError("transactions 必须是整数")
        data["transactions"] = data["transactions"].astype("Int64")
        return data

    async def _save_to_database(self, data, stop_event=None, **kwargs):
        # A replay or direct caller must not bypass filtering before DELETE + COPY.
        self._require_coverage(data)
        if self._test_mask(data).any():
            raise MassiveAPIError("待写入日线仍包含测试证券，停止替换")
        return await super()._save_to_database(data, stop_event=stop_event, **kwargs)
