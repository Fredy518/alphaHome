import asyncio
import collections
import logging
import os
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

import pandas as pd
from aiolimiter import AsyncLimiter

from alphahome.common.config_manager import redact_sensitive_config
from alphahome.common.collection_retry import TransientCollectionError
from alphahome.fetchers.exceptions import TushareAuthError

if TYPE_CHECKING:
    import aiohttp


_AIOHTTP_MODULE = None


class _LazyAiohttpProxy:
    def __getattr__(self, name: str):
        return getattr(_get_aiohttp_module(), name)


def _get_aiohttp_module():
    global _AIOHTTP_MODULE
    if _AIOHTTP_MODULE is None:
        import aiohttp as aiohttp_module

        _AIOHTTP_MODULE = aiohttp_module
    return _AIOHTTP_MODULE


aiohttp = _LazyAiohttpProxy()


def _concat_dataframes(frames: List[pd.DataFrame]) -> pd.DataFrame:
    nonempty_frames = [df for df in frames if df is not None and not df.empty]
    if not nonempty_frames:
        return pd.DataFrame()

    columns = list(dict.fromkeys(col for df in nonempty_frames for col in df.columns))
    cleaned_frames = []
    for df in nonempty_frames:
        usable_columns = [col for col in df.columns if not df[col].isna().all()]
        if usable_columns:
            cleaned_frames.append(df[usable_columns])

    if not cleaned_frames:
        return pd.DataFrame(columns=columns)

    return pd.concat(cleaned_frames, ignore_index=True, sort=False).reindex(columns=columns)


class TushareAPI:
    """Tushare API 客户端，负责处理与 Tushare 的 HTTP 通信"""

    # --- 新的速率和并发控制配置 ---
    # 1. 每分钟最大请求数 (用于滑动窗口速率控制)
    _api_max_requests_per_minute: Dict[str, int] = {
        "daily": 800,  # 股票日线数据 (示例值，请根据Tushare文档调整)
        "stock_basic": 200,  # 股票基本信息 (示例值)
        "trade_cal": 100,  # 交易日历 (示例值)
        "index_weight": 500,  # 指数成分和权重 (明确设为每分钟500次)
        "ts_member": 300,  # Large cross-sections require one history request per board.
        "eco_cal": 20,  # 财经日历 (每分钟最多20次)
        # ... 其他API ...
    }
    _default_max_requests_per_minute: int = 100  # 未指定API的默认每分钟请求数

    # 2. 并发请求数上限 (用于 asyncio.Semaphore)
    _api_concurrency_limits: Dict[str, int] = {
        "daily": 80,  # 示例并发
        "stock_basic": 20,  # 示例并发
        "trade_cal": 10,
        "index_weight": 50,  # 示例并发 (例如，设为50，而不是速率的500)
        "eco_cal": 1,  # 财经日历 (并发限制为1，避免速率限制冲突)
        # ... 其他API ...
    }
    _default_concurrency_limit: int = 20  # 未指定API的默认并发数

    _rate_limit_window_seconds: int = 60  # 速率控制的时间窗口 (60秒 = 1分钟)

    # --- 运行时实例存储 ---
    _api_semaphores: Dict[str, asyncio.Semaphore] = {}  # 并发信号量实例
    _api_request_timestamps: Dict[str, collections.deque] = {}  # 滑动窗口时间戳记录
    _api_rate_limit_locks: Dict[str, asyncio.Lock] = {}  # 新增：用于速率控制的锁

    # 旧的配置 (将被上面的新配置取代或整合)
    # _api_rate_limits = { ... } # 将被 _api_max_requests_per_minute 和 _api_concurrency_limits 取代
    # _default_limit = 50        # 将被 _default_max_requests_per_minute 和 _default_concurrency_limit 取代

    def __init__(
        self,
        token: str,
        logger: Optional[logging.Logger] = None,
        rate_limit_delay: int = 65,
    ):
        """
        初始化 TushareAPI 客户端。

        Args:
            token (str): 你的 Tushare token。
            logger (Optional[logging.Logger]): 日志记录器实例。
            rate_limit_delay (int): 触发速率限制后的等待时间（秒）。
        """
        self.token = token
        self.http_url = "https://api.tushare.pro"
        self.logger = logger or logging.getLogger(__name__)
        self._session = None  # aiohttp.ClientSession
        self._rate_limiter = AsyncLimiter(
            120, 60
        )  # Tushare pro版限制，每分钟120次
        self._api_rate_limits = {}  # 用于存储特定API的限制
        self.rate_limit_delay = rate_limit_delay

        # 为所有预定义的API初始化信号量和时间戳队列 (类级别共享，但在此确保实例创建)
        # 合并已知API列表，避免重复
        all_known_apis = set(self._api_max_requests_per_minute.keys()) | set(
            self._api_concurrency_limits.keys()
        )

        for api_name in all_known_apis:
            # 初始化信号量
            if api_name not in TushareAPI._api_semaphores:
                limit = self._api_concurrency_limits.get(
                    api_name, self._default_concurrency_limit
                )
                TushareAPI._api_semaphores[api_name] = asyncio.Semaphore(limit)
                if self.logger:
                    self.logger.debug(
                        f"为 API {api_name} 创建并发信号量，限制: {limit}"
                    )

            # 初始化速率限制锁
            if api_name not in TushareAPI._api_rate_limit_locks:
                TushareAPI._api_rate_limit_locks[api_name] = asyncio.Lock()
                if self.logger:
                    self.logger.debug(f"为 API {api_name} 创建速率控制锁")

            # 初始化时间戳队列
            if api_name not in TushareAPI._api_request_timestamps:
                TushareAPI._api_request_timestamps[api_name] = collections.deque()
                if self.logger:
                    self.logger.debug(f"为 API {api_name} 创建速率控制时间戳队列")

    # @classmethod (set_api_rate_limit, set_default_rate_limit) 需要更新以适应新配置结构
    # 例如: set_api_max_requests(api_name, count_per_minute) 和 set_api_concurrency(api_name, count)

    async def _wait_for_rate_limit_slot(self, api_name: str):
        """使用滑动窗口日志算法等待速率限制的空位，并使用锁确保原子性。"""
        lock = self._get_rate_limit_lock_for_api(api_name)

        while True:
            time_to_wait = 0
            # 在循环的每次迭代开始时，进入一个受锁保护的临界区
            async with lock:
                # 动态创建时间戳队列（如果需要）
                if api_name not in TushareAPI._api_request_timestamps:
                    TushareAPI._api_request_timestamps[api_name] = collections.deque()
                    if self.logger:
                        self.logger.debug(
                            f"动态为 API {api_name} 创建速率控制时间戳队列 (使用默认速率)"
                        )

                timestamps_deque = TushareAPI._api_request_timestamps[api_name]
                limit_per_window = self._api_max_requests_per_minute.get(
                    api_name, self._default_max_requests_per_minute
                )

                current_time = time.monotonic()

                # 清理窗口外的旧时间戳
                while (
                    timestamps_deque
                    and timestamps_deque[0]
                    <= current_time - self._rate_limit_window_seconds
                ):
                    timestamps_deque.popleft()

                # 检查是否还有空位
                if len(timestamps_deque) < limit_per_window:
                    timestamps_deque.append(current_time)
                    self.logger.debug(
                        f"速率控制 ({api_name}): 允许请求。窗口内 {self._rate_limit_window_seconds}s 请求数: {len(timestamps_deque)}/{limit_per_window}"
                    )
                    # 成功获取槽位，可以退出循环并执行请求
                    break
                else:
                    # 没有空位，计算需要等待的时间
                    # 这个计算在锁内完成是安全的
                    time_to_wait = (
                        (timestamps_deque[0] + self._rate_limit_window_seconds)
                        - current_time
                        + 0.01  # 添加一个微小的时间以确保我们等待到槽位释放之后
                    )
                    if time_to_wait <= 0:
                        # 最小等待时间，避免潜在的CPU空转或时间计算不精确导致负数
                        time_to_wait = 0.05

            # **重要**: 在锁之外执行等待
            # 这样，当一个协程在等待时，其他协程可以获取锁并检查队列
            if time_to_wait > 0:
                self.logger.debug(
                    f"速率控制 ({api_name}): 超出限制 ({len(timestamps_deque) if api_name in TushareAPI._api_request_timestamps else 'N/A'}/{limit_per_window})。将在锁外等待 {time_to_wait:.2f} 秒..."
                )
                await asyncio.sleep(time_to_wait)

    def _get_semaphore_for_api(self, api_name: str) -> asyncio.Semaphore:
        """获取或创建指定API的并发信号量"""
        if api_name not in TushareAPI._api_semaphores:
            limit = self._api_concurrency_limits.get(
                api_name, self._default_concurrency_limit
            )
            TushareAPI._api_semaphores[api_name] = asyncio.Semaphore(limit)
            if self.logger:
                self.logger.debug(
                    f"动态为 API {api_name} 创建并发信号量，限制: {limit}"
                )
        return TushareAPI._api_semaphores[api_name]

    def _get_rate_limit_lock_for_api(self, api_name: str) -> asyncio.Lock:
        """获取或创建指定API的速率限制锁"""
        if api_name not in TushareAPI._api_rate_limit_locks:
            TushareAPI._api_rate_limit_locks[api_name] = asyncio.Lock()
            if self.logger:
                self.logger.debug(f"动态为 API {api_name} 创建速率控制锁")
        return TushareAPI._api_rate_limit_locks[api_name]

    @staticmethod
    def _redact_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
        """Return a log-safe payload copy without exposing API credentials."""
        return redact_sensitive_config(payload)

    @staticmethod
    def _error_code(result):
        code = result.get("code")
        return code if isinstance(code, int) else "unknown"

    def _post(self, session, payload):
        if self.http_url != "https://api.tushare.pro":
            raise ValueError("Unexpected Tushare endpoint")
        return session.post(self.http_url, json=payload, allow_redirects=False)

    async def query(
        self,
        api_name: str,
        fields: Optional[Union[str, List[str]]] = None,
        max_retries: int = 3,
        stop_event: Optional[asyncio.Event] = None,
        max_pages: Optional[int] = None,
        **params,
    ) -> Optional[pd.DataFrame]:
        """
        执行查询，自动处理分页。这是外部调用的主要方法。
        """
        return await self._fetch_with_pagination(
            api_name=api_name,
            fields=fields,
            max_retries=max_retries,
            max_pages=max_pages,
            stop_event=stop_event,
            **params,
        )

    async def _fetch_with_pagination(
        self,
        api_name: str,
        fields: Optional[Union[str, List[str]]],
        max_retries: int,
        stop_event: Optional[asyncio.Event] = None,
        max_pages: Optional[int] = None,
        **params,
    ) -> Optional[pd.DataFrame]:
        """
        执行查询并自动处理分页（增强版）：
        - 复用单个 aiohttp session 覆盖整个分页过程
        - 针对 `ServerDisconnectedError`/连接异常/超时等做页内重试
        """

        def _fields_to_str(value: Optional[Union[str, List[str]]]) -> str:
            if not value:
                return ""
            if isinstance(value, list):
                return ",".join(value)
            return value

        def _retry_delay_seconds(attempt: int) -> float:
            # 指数退避：1s, 2s, 4s... 上限 30s（不加抖动，便于可预测与测试）
            return min(2 ** (attempt - 1), 30)

        async def _sleep_with_stop(seconds: float):
            end_time = time.monotonic() + seconds
            while True:
                if stop_event and stop_event.is_set():
                    raise asyncio.CancelledError
                remaining = end_time - time.monotonic()
                if remaining <= 0:
                    return
                await asyncio.sleep(min(1.0, remaining))

        all_data: List[pd.DataFrame] = []
        offset = 0
        receipts = params.pop("financial_page_receipts", None)
        financial = api_name in {"income_vip", "balancesheet_vip", "cashflow_vip"}

        if max_pages is not None and max_pages < 1:
            raise ValueError("max_pages must be at least 1 when provided")

        limit = params.get("limit")
        effective_page_size = limit if limit is not None and limit > 0 else 5000

        has_more = True
        consecutive_empty_pages = 0
        max_consecutive_empty_before_stop = 3
        request_count = 0

        fields_str = _fields_to_str(fields)
        timeout = aiohttp.ClientTimeout(
            total=120,
            connect=30,
            sock_read=90,
        )

        async with aiohttp.ClientSession(timeout=timeout) as session:
            while has_more:
                request_count += 1
                self.logger.debug(
                    f"TushareAPI.query ({api_name}): 开始第 {request_count} 次分页请求. Offset: {offset}, EffectivePageSize: {effective_page_size}, Params: {self._redact_payload(params)}"
                )

                page_params = params.copy()
                if "limit" not in page_params:
                    page_params["limit"] = effective_page_size
                if "offset" not in page_params:
                    page_params["offset"] = offset

                payload = {
                    "api_name": api_name,
                    "token": self.token,
                    "params": page_params,
                    "fields": fields_str,
                }

                result: Optional[Dict[str, Any]] = None
                last_error: Optional[BaseException] = None

                rate_limit_retries = 0
                for attempt in range(1, max_retries + 1):
                    if stop_event and stop_event.is_set():
                        raise asyncio.CancelledError

                    try:
                        retry_http_error = False
                        # Bound provider throttling separately for each page.
                        while True:
                            await self._wait_for_rate_limit_slot(api_name)
                            current_semaphore = self._get_semaphore_for_api(api_name)
                            async with current_semaphore:
                                if self.logger:
                                    self.logger.debug(
                                        f"并发控制 ({api_name}): 获取 Semaphore 许可 (当前并发上限: {current_semaphore._value if hasattr(current_semaphore, '_value') else 'N/A'})"
                                    )

                                async with self._post(session, payload) as response:
                                    if response.status != 200:
                                        self.logger.error(
                                            f"Tushare API 请求失败 ({api_name}): 状态码: {response.status}"
                                        )
                                        if 500 <= response.status < 600 and attempt < max_retries:
                                            delay = _retry_delay_seconds(attempt)
                                            self.logger.warning(
                                                f"Tushare API 服务器错误 ({api_name})，将重试 {attempt}/{max_retries}，等待 {delay:.1f}s。状态码: {response.status}"
                                            )
                                            await _sleep_with_stop(delay)
                                            retry_http_error = True
                                            break
                                        if response.status in (401, 403):
                                            raise TushareAuthError(f"Tushare HTTP {response.status}")
                                        if response.status in (408, 429) or 500 <= response.status < 600:
                                            raise TransientCollectionError(f"Tushare HTTP {response.status}")
                                        raise ValueError(
                                            f"Tushare API 请求失败({api_name})，状态码: {response.status}"
                                        )

                                    result = await response.json()

                            if retry_http_error:
                                break

                            if result.get("code") == 40203:
                                rate_limit_retries += 1
                                if rate_limit_retries >= max_retries:
                                    raise TransientCollectionError("Tushare provider rate limit exhausted (40203)")
                                self.logger.warning(
                                    f"Tushare API 返回速率限制错误 ({api_name})。将等待 {self.rate_limit_delay} 秒后重试当前页面的请求。"
                                )
                                await _sleep_with_stop(float(self.rate_limit_delay))
                                result = None
                                continue

                            break

                        if retry_http_error:
                            continue

                        if result is None:
                            raise RuntimeError(f"Tushare API ({api_name}) 未获得有效响应。参数: {self._redact_payload(params)}")

                        if result.get("code") != 0:
                            error_msg = result.get("msg", "未知错误")
                            self.logger.error(
                                f"Tushare API 返回错误 ({api_name}): Code: {self._error_code(result)}"
                            )
                            if result.get("code") == 50101 and self._is_offset_limit_50101(error_msg, params):
                                self.logger.warning(
                                    f"Tushare API 返回offset限制错误 ({api_name})。将启动智能时间拆分处理。"
                                )
                                try:
                                    split_result = await self._handle_offset_limit_error(
                                        api_name=api_name,
                                        fields=fields,
                                        max_retries=max_retries,
                                        stop_event=stop_event,
                                        **params,
                                    )
                                    return split_result
                                except Exception as split_error:
                                    self.logger.error(
                                        f"智能时间拆分处理失败 ({api_name}): {split_error}"
                                    )
                                    raise ValueError(
                                        f"Tushare API 50101错误且智能拆分失败 ({api_name}): {split_error}"
                                    )
                            raise ValueError(
                                f"Tushare API 返回错误 ({api_name}): Code: {self._error_code(result)}"
                            )

                        break

                    except aiohttp.ClientSSLError:
                        raise ValueError("Tushare TLS verification failed") from None
                    except (
                        aiohttp.client_exceptions.ServerDisconnectedError,
                        aiohttp.ClientConnectionError,
                        aiohttp.ClientPayloadError,
                        aiohttp.ClientOSError,
                        asyncio.TimeoutError,
                    ) as e:
                        if isinstance(e, aiohttp.ServerDisconnectedError):
                            last_error = aiohttp.ServerDisconnectedError("Tushare disconnected")
                        elif isinstance(e, asyncio.TimeoutError):
                            last_error = asyncio.TimeoutError("Tushare timeout")
                        else:
                            last_error = aiohttp.ClientConnectionError("Tushare transport failure")
                        if attempt >= max_retries:
                            raise last_error from None
                        delay = _retry_delay_seconds(attempt)
                        self.logger.warning(
                            f"Tushare API 连接异常 ({api_name})，将重试 {attempt}/{max_retries}，等待 {delay:.1f}s。错误类型: {type(e).__name__}"
                        )
                        await _sleep_with_stop(delay)
                        continue

                if result is None and last_error is not None:
                    raise last_error

                if result is None:
                    return pd.DataFrame()

                data = result.get("data", {})
                if not data:
                    break

                columns = data.get("fields", [])
                items = data.get("items", [])
                if financial:
                    keys = ["ts_code", "end_date", "f_ann_date"]
                    page = pd.DataFrame(items, columns=columns)
                    receipt = {
                        "api": api_name, "offset": offset, "limit": effective_page_size,
                        "rows": len(page), "page": request_count,
                        **{k: params[k] for k in ("period", "start_date", "end_date",
                                                  "ts_code", "report_type") if k in params},
                    }
                    if not page.empty and set(keys) <= set(page.columns):
                        ids = page[keys]
                        unique = len(ids.drop_duplicates())
                        receipt.update(unique=unique, repeated=len(page) - unique,
                                       first=ids.iloc[0].tolist(), last=ids.iloc[-1].tolist())
                    self.logger.info("financial_page %s", receipt)
                    if receipts is not None:
                        receipts.append(receipt)

                self.logger.debug(
                    f"TushareAPI.query ({api_name}): 第 {request_count} 次分页请求返回 {len(items)} 条记录."
                )

                if not items:
                    consecutive_empty_pages += 1
                    self.logger.debug(
                        f"({api_name}) 本次分页获取 0 条记录. Offset: {offset}. 已连续空页: {consecutive_empty_pages}"
                    )
                    if not all_data and consecutive_empty_pages >= 1:
                        has_more = False
                    elif consecutive_empty_pages >= max_consecutive_empty_before_stop:
                        has_more = False

                    if not has_more:
                        break
                else:
                    consecutive_empty_pages = 0
                    all_data.append(pd.DataFrame(items, columns=columns))

                if len(items) < effective_page_size:
                    has_more = False
                else:
                    if max_pages is not None and request_count >= max_pages:
                        raise RuntimeError(
                            f"Tushare API pagination guard reached for {api_name}: "
                            f"page {request_count} was full ({len(items)} rows), "
                            "so the request may be missing an effective filter."
                        )
                    offset += len(items)

        if not all_data:
            return pd.DataFrame()

        combined_data = _concat_dataframes(all_data)
        if combined_data.empty:
            return pd.DataFrame()
        self.logger.debug(
            f"API {api_name} (参数: {self._redact_payload(params)}) 通过分页共获取 {len(combined_data)} 条记录。"
        )
        return combined_data

    async def _fetch_with_pagination_legacy(
        self,
        api_name: str,
        fields: Optional[Union[str, List[str]]],
        max_retries: int,
        stop_event: Optional[asyncio.Event] = None,
        **params,
    ) -> Optional[pd.DataFrame]:
        """
        包含重试逻辑的底层API请求方法。
        """
        all_data = []
        offset = 0

        # 确保 page_size 有一个值
        limit = params.get("limit")
        effective_page_size = (
            limit if limit is not None and limit > 0 else 5000
        )

        has_more = True
        consecutive_empty_pages = 0  # 新增：连续空页计数器
        max_consecutive_empty_before_stop = 3  # 新增：连续多少次空页后停止的阈值
        request_count = 0  # 用于日志记录分页次数
        # 分页循环
        rate_limit_retries = 0
        while has_more:
            request_count += 1
            self.logger.debug(
                f"TushareAPI.query ({api_name}): 开始第 {request_count} 次分页请求. Offset: {offset}, EffectivePageSize: {effective_page_size}, Params: {self._redact_payload(params)}"
            )  # 新增日志

            # 1. 等待速率限制槽位 (针对本次分页的HTTP请求)
            await self._wait_for_rate_limit_slot(api_name)

            # 2. 获取并发信号量 (针对本次分页的HTTP请求)
            current_semaphore = self._get_semaphore_for_api(
                api_name
            )  # 获取/创建当前API的信号量

            # 使用信号量控制并发
            async with current_semaphore:
                if self.logger:  # 避免在非debug模式下过于频繁的日志
                    self.logger.debug(
                        f"并发控制 ({api_name}): 获取 Semaphore 许可 (当前并发上限: {current_semaphore._value if hasattr(current_semaphore, '_value') else 'N/A'})"
                    )

                try:
                    page_params = params.copy()
                    if "limit" not in page_params:  # API可能用 'limit'
                        page_params["limit"] = effective_page_size
                    if "offset" not in page_params:  # API可能用 'offset'
                        page_params["offset"] = offset

                    if offset > 0:
                        self.logger.debug(
                            f"分页请求 ({api_name}): offset={offset}, limit={page_params['limit']}, params={self._redact_payload(params)}"
                        )
                    else:
                        self.logger.debug(
                            f"首次请求 ({api_name}): offset={offset}, limit={page_params['limit']}, params={self._redact_payload(params)}"
                        )

                    payload = {
                        "api_name": api_name,
                        "token": self.token,
                        "params": page_params,
                        "fields": fields or "",
                    }

                    # 设置合理的超时时间，避免 Windows 信号灯超时错误
                    timeout = aiohttp.ClientTimeout(
                        total=120,      # 总超时 120 秒
                        connect=30,     # 连接超时 30 秒
                        sock_read=90    # 读取超时 90 秒
                    )
                    async with aiohttp.ClientSession(timeout=timeout) as session:
                        async with self._post(session, payload) as response:
                            if response.status != 200:
                                self.logger.error(
                                    f"Tushare API 请求失败 ({api_name}): 状态码: {response.status}"
                                )
                                raise ValueError(
                                    f"Tushare API 请求失败({api_name})，状态码: {response.status}"
                                )

                            result = await response.json()
                            if result.get("code") != 0:
                                error_msg = result.get("msg", "未知错误")
                                self.logger.error(
                                    f"Tushare API 返回错误 ({api_name}): Code: {self._error_code(result)}"
                                )
                                if result.get("code") == 40203:
                                    rate_limit_retries += 1
                                    if rate_limit_retries >= max_retries:
                                        raise TransientCollectionError("Tushare provider rate limit exhausted (40203)")
                                    self.logger.warning(
                                        f"Tushare API 返回速率限制错误 ({api_name})。"
                                        f"将等待 {self.rate_limit_delay} 秒后重试当前页面的请求。"
                                    )
                                    # 使用循环来优雅地处理取消
                                    for _ in range(self.rate_limit_delay):
                                        if stop_event and stop_event.is_set():
                                            self.logger.warning(f"'{api_name}' - 在速率限制等待期间检测到停止信号。正在取消...")
                                            raise asyncio.CancelledError
                                        await asyncio.sleep(1)
                                    continue  # 继续外层循环以重试
                                elif result.get("code") == 50101 and self._is_offset_limit_50101(error_msg, params):
                                    self.logger.warning(
                                        f"Tushare API 返回offset限制错误 ({api_name})。"
                                        f"将启动智能时间拆分处理。"
                                    )
                                    # 调用智能时间拆分处理方法
                                    try:
                                        split_result = await self._handle_offset_limit_error(
                                            api_name=api_name,
                                            fields=fields,
                                            max_retries=max_retries,
                                            stop_event=stop_event,
                                            **params
                                        )
                                        return split_result
                                    except Exception as split_error:
                                        self.logger.error(
                                            f"智能时间拆分处理失败 ({api_name}): {split_error}"
                                        )
                                        raise ValueError(
                                            f"Tushare API 50101错误且智能拆分失败 ({api_name}): {split_error}"
                                        )
                                raise ValueError(
                                    f"Tushare API 返回错误 ({api_name}): Code: {self._error_code(result)}"
                                )

                            data = result.get("data", {})
                            if not data:
                                break  # 无数据则终止分页

                            columns = data.get("fields", [])
                            items = data.get("items", [])

                            self.logger.debug(
                                f"TushareAPI.query ({api_name}): 第 {request_count} 次分页请求返回 {len(items)} 条记录."
                            )  # 新增日志

                            if not items:  # 如果本次分页未获取到任何条目
                                consecutive_empty_pages += 1
                                self.logger.debug(
                                    f"({api_name}) 本次分页获取 0 条记录. Offset: {offset}. 已连续空页: {consecutive_empty_pages}"
                                )
                                if (
                                    not all_data and consecutive_empty_pages >= 1
                                ):  # 如果一开始就没数据，且已尝试1次以上空页
                                    self.logger.debug(
                                        f"({api_name}) 首次/早期分页即连续 {consecutive_empty_pages} 次返回空数据，提前结束分页。Params: {self._redact_payload(params)}"
                                    )
                                    has_more = False  # 强制结束
                                elif (
                                    consecutive_empty_pages
                                    >= max_consecutive_empty_before_stop
                                ):
                                    self.logger.debug(
                                        f"({api_name}) 连续 {consecutive_empty_pages} 次分页返回空数据，提前结束分页。Offset: {offset}, Params: {self._redact_payload(params)}"
                                    )
                                    has_more = False  # 强制结束

                                if not has_more:  # 如果决定要结束了
                                    break  # 跳出 while has_more 循环
                                # 如果只是单次空页，但未达到退出条件，循环会继续（除非下面 len(items) < effective_page_size 也为真）
                            else:  # 本次分页获取到数据
                                consecutive_empty_pages = 0  # 重置计数器
                                df = pd.DataFrame(items, columns=columns)
                                all_data.append(df)
                                self.logger.debug(
                                    f"({api_name}) 本次分页获取 {len(items)} 条记录. Offset: {offset}, PageSize requested: {page_params['limit']}"
                                )

                            # 判断是否还有更多数据的标准逻辑 (基于Tushare分页行为)
                            if len(items) < effective_page_size:
                                has_more = False  # 这是最后一页了
                                self.logger.debug(
                                    f"TushareAPI.query ({api_name}): 第 {request_count} 次分页判断为最后一页 (items: {len(items)} < effective_page_size: {effective_page_size})."
                                )  # 新增日志
                            else:
                                rate_limit_retries = 0
                                offset += len(
                                    items
                                )  #  Tushare的offset是基于条目数，不是页数
                                self.logger.debug(
                                    f"TushareAPI.query ({api_name}): 第 {request_count} 次分页后，仍有数据。新 offset: {offset}. (items: {len(items)} == effective_page_size: {effective_page_size})"
                                )  # 新增日志

                finally:  # 确保信号量被释放
                    if self.logger:  # 避免在非debug模式下过于频繁的日志
                        self.logger.debug(
                            f"并发控制 ({api_name}): 已释放 Semaphore 许可"
                        )

        if not all_data:
            return pd.DataFrame()
        combined_data = _concat_dataframes(all_data)
        if combined_data.empty:
            return pd.DataFrame()
        self.logger.debug(
            f"API {api_name} (参数: {self._redact_payload(params)}) 通过分页共获取 {len(combined_data)} 条记录。"
        )
        return combined_data

    def _is_offset_limit_50101(self, error_msg: str, params: Dict[str, Any]) -> bool:
        """判断 50101 是否确实适合按时间范围拆分处理。"""
        if "start_date" not in params or "end_date" not in params:
            return False

        normalized_msg = str(error_msg or "").lower()
        offset_markers = (
            "offset",
            "100000",
            "limit",
            "分页",
            "超过",
            "上限",
            "限制",
        )
        return any(marker in normalized_msg for marker in offset_markers)

    async def _handle_offset_limit_error(
        self,
        api_name: str,
        fields: Optional[Union[str, List[str]]],
        max_retries: int,
        stop_event: Optional[asyncio.Event],
        **params,
    ) -> Optional[pd.DataFrame]:
        """
        处理50101错误（offset不能大于100000）的智能时间拆分逻辑。

        当检测到50101错误时，自动将当前查询批次按时间维度拆分为更小的子批次，
        递归执行相同的查询逻辑，直到成功或达到最小时间粒度。

        Args:
            api_name: API名称
            fields: 查询字段列表
            max_retries: 最大重试次数
            stop_event: 停止事件
            **params: 查询参数，必须包含start_date和end_date

        Returns:
            合并后的DataFrame结果，如果失败则返回None

        Raises:
            ValueError: 当缺少时间参数或已达到最小时间粒度时
        """
        self.logger.warning(
            f"Tushare API ({api_name}) 触发50101错误，开始智能时间拆分处理。"
            f"原始参数: {self._redact_payload(params)}"
        )

        # 1. 检查参数类型，根据不同API采用不同策略
        if api_name == "fund_portfolio":
            # fund_portfolio API 的特殊处理：抛出特定异常，让任务层处理基金代码分批
            error_msg = (
                f"fund_portfolio 遇到 50101 错误，建议按基金代码分批重试。 "
                f"ann_date: {params.get('ann_date', 'N/A')}"
            )
            self.logger.warning(error_msg)
            raise ValueError(f"FUND_PORTFOLIO_50101_NEEDS_FUND_CODE_BATCH: {error_msg}")
        else:
            # 其他API的原有时间拆分逻辑
            if 'start_date' not in params or 'end_date' not in params:
                error_msg = f"50101错误但无法拆分：缺少时间范围参数 (start_date/end_date)。参数: {self._redact_payload(params)}"
                self.logger.error(error_msg)
                raise ValueError(error_msg)

        start_date = params['start_date']
        end_date = params['end_date']

        # 2. 检查是否已达到最小粒度（1个月）

        if self._is_minimal_date_range(start_date, end_date):
            error_msg = (
                f"50101错误且已达到最小时间粒度（1个月），无法继续拆分。"
                f"时间范围: {start_date} 到 {end_date}"
            )
            self.logger.error(error_msg)
            raise ValueError(error_msg)

        # 3. 拆分时间范围为两个子区间
        try:
            sub_ranges = self._split_date_range(start_date, end_date)
            self.logger.info(
                f"时间范围拆分成功: {start_date}-{end_date} → "
                f"{sub_ranges[0]['start_date']}-{sub_ranges[0]['end_date']} 和 "
                f"{sub_ranges[1]['start_date']}-{sub_ranges[1]['end_date']}"
            )
        except Exception as e:
            error_msg = f"时间范围拆分失败: {e}"
            self.logger.error(error_msg)
            raise ValueError(error_msg)

        # 4. 递归处理每个子范围
        all_results = []
        for i, sub_range in enumerate(sub_ranges):
            sub_params = params.copy()
            sub_params.update(sub_range)

            self.logger.debug(
                f"处理子批次 {i+1}/{len(sub_ranges)}: "
                f"{sub_range['start_date']} 到 {sub_range['end_date']}"
            )

            try:
                result = await self._fetch_with_pagination(
                    api_name=api_name,
                    fields=fields,
                    max_retries=max_retries,
                    stop_event=stop_event,
                    **sub_params
                )

                if result is not None and not result.empty:
                    all_results.append(result)
                    self.logger.debug(
                        f"子批次 {i+1} 成功获取 {len(result)} 条记录"
                    )
                else:
                    self.logger.debug(f"子批次 {i+1} 无数据返回")

            except Exception as e:
                self.logger.error(
                    f"子批次 {i+1} 处理失败: {e}，中止智能时间拆分以避免返回部分数据。"
                )
                raise RuntimeError(
                    f"智能时间拆分子批次 {i+1}/{len(sub_ranges)} 失败: {e}"
                ) from e

        # 5. 合并结果
        if all_results:
            combined_result = _concat_dataframes(all_results)
            self.logger.info(
                f"智能时间拆分处理完成，共获取 {len(combined_result)} 条记录 "
                f"(来自 {len(all_results)} 个有效子批次)"
            )
            return combined_result
        else:
            self.logger.warning("所有子批次均无有效数据返回")
            return pd.DataFrame()

    def _split_date_range(self, start_date: str, end_date: str) -> List[Dict[str, str]]:
        """
        将日期范围拆分为两个相等的子区间。

        Args:
            start_date: 开始日期，YYYYMMDD格式
            end_date: 结束日期，YYYYMMDD格式

        Returns:
            包含两个子区间的列表，每个子区间包含start_date和end_date

        Raises:
            ValueError: 日期格式错误或逻辑错误时
        """
        try:
            # 解析日期
            start_dt = datetime.strptime(start_date, "%Y%m%d")
            end_dt = datetime.strptime(end_date, "%Y%m%d")

            if start_dt > end_dt:
                raise ValueError(f"开始日期 {start_date} 晚于结束日期 {end_date}")

            # 计算中点日期
            total_days = (end_dt - start_dt).days
            mid_days = total_days // 2
            mid_dt = start_dt + timedelta(days=mid_days)

            # 第二个区间的开始日期是中点的下一天
            second_start_dt = mid_dt + timedelta(days=1)

            # 构造两个子区间
            sub_ranges = [
                {
                    "start_date": start_dt.strftime("%Y%m%d"),
                    "end_date": mid_dt.strftime("%Y%m%d")
                },
                {
                    "start_date": second_start_dt.strftime("%Y%m%d"),
                    "end_date": end_dt.strftime("%Y%m%d")
                }
            ]

            # 验证第二个区间是否有效（开始日期不能晚于结束日期）
            if second_start_dt > end_dt:
                # 如果第二个区间无效，只返回第一个区间
                return [sub_ranges[0]]

            return sub_ranges

        except ValueError as e:
            if "time data" in str(e):
                raise ValueError(f"日期格式错误，期望YYYYMMDD格式: {e}")
            else:
                raise

    def _is_minimal_date_range(self, start_date: str, end_date: str) -> bool:
        """
        判断日期范围是否已达到最小粒度（1天）。

        对于数据量特别大的接口（如 share_float），即使按月查询也可能超出 offset 限制，
        因此将最小粒度设为1天，允许继续拆分到单日级别。

        Args:
            start_date: 开始日期，YYYYMMDD格式
            end_date: 结束日期，YYYYMMDD格式

        Returns:
            如果日期范围小于等于1天则返回True，否则返回False
        """
        try:
            start_dt = datetime.strptime(start_date, "%Y%m%d")
            end_dt = datetime.strptime(end_date, "%Y%m%d")

            # 计算天数差
            days_diff = (end_dt - start_dt).days

            # 如果小于等于1天，认为已达到最小粒度
            return days_diff <= 1

        except ValueError:
            # 如果日期格式错误，为了安全起见返回True，避免无限递归
            self.logger.warning(f"日期格式错误，无法判断最小粒度: {start_date}, {end_date}")
            return True

    def _calculate_date_range_days(self, start_date: str, end_date: str) -> int:
        """
        计算日期范围的天数。

        Args:
            start_date: 开始日期，YYYYMMDD格式
            end_date: 结束日期，YYYYMMDD格式

        Returns:
            日期范围的天数
        """
        try:
            start_dt = datetime.strptime(start_date, "%Y%m%d")
            end_dt = datetime.strptime(end_date, "%Y%m%d")
            return (end_dt - start_dt).days
        except ValueError:
            return 0

    # 旧的 set_api_rate_limit 和 set_default_rate_limit 需要更新或移除
    # @classmethod
    # def set_api_rate_limit(cls, api_name: str, limit: int): ...
    # @classmethod
    # def set_default_rate_limit(cls, limit: int): ...


# --- 使用示例 (辅助理解，非类一部分) ---
# async def main():
#     api = TushareAPI(token="YOUR_TOKEN", logger=logging.getLogger("test_api"))
#     logging.basicConfig(level=logging.DEBUG)

#     # 示例：获取某股票日线数据 (假设daily的每分钟请求数限制为800, 并发为80)
#     try:
#         # 启动多个并发请求来测试速率和并发控制
#         tasks = []
#         for i in range(10): # 尝试启动10个并发的 query 调用
#             # 每个 query 调用自身也可能分页
#             tasks.append(api.query(api_name="daily", params={"ts_code": "000001.SZ", "start_date": "20230101", "end_date": "20230110"}, page_size=3)) # 小page_size触发分页
#         results = await asyncio.gather(*tasks, return_exceptions=True)
#         for i, res in enumerate(results):
#             if isinstance(res, Exception):
#                 print(f"Task {i} failed: {res}")
#             # else:
#                 # print(f"Task {i} got data: \n{res.head()}")
#     except Exception as e:
#         print(f"Error: {e}")

# if __name__ == "__main__":
# asyncio.run(main())
