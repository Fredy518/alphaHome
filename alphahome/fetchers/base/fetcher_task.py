import asyncio
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, date
from typing import Any, Dict, List, Optional

import pandas as pd
from tqdm.asyncio import tqdm

from ...common.collection_retry import (
    TransientCollectionError,
    is_transient_collection_error,
    wait_for_collection_retry,
)
from ...common.task_system.base_task import BaseTask
from ...common.constants import UpdateTypes
from ...common.stream_commit import track_stream_write, transaction_verdict

logger = logging.getLogger(__name__)


class FetcherTask(BaseTask, ABC):
    """
    一个抽象基类，为所有数据获取任务提供通用框架。

    该类实现了 BaseTask 的 _fetch_data 方法，封装了数据采集的通用流程：
    - 管理不同的更新类型（manual, smart, full）来确定日期范围。
    - 调用 get_batch_list 生成批次。
    - 并发执行数据获取请求，并处理重试逻辑。
    - 聚合所有批次的结果并返回一个 DataFrame。

    子类需要实现 `get_batch_list`, `prepare_params` 和 `fetch_batch` 方法，
    以处理特定于数据源的批处理、API参数准备和数据获取逻辑。
    """

    task_type: str = "fetch"
    
    # --- 子类必须或建议定义的属性 ---
    api_name: Optional[str] = None  # API接口名称，对日志和调试很有用
    
    # --- 通用配置默认值 ---
    default_concurrent_limit = 5
    default_max_retries = 3
    default_retry_delay = 2
    default_stream_batches = False
    default_continue_on_stream_batch_failure = False
    default_stream_save_batch_size = BaseTask.default_save_batch_size
    default_stream_update_types = (UpdateTypes.FULL,)
    smart_lookback_days = 10
    smart_initial_lookback_days: Optional[int] = None
    smart_refresh_interval_days: Optional[int] = None
    smart_cutoff: Optional[date] = None

    def __init__(
        self,
        db_connection,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        update_type: str = UpdateTypes.SMART,
        task_config: Optional[Dict] = None,
        smart_cutoff: Optional[date] = None,
        **kwargs,
    ):
        """
        初始化 FetcherTask。
        """
        super().__init__(db_connection, **kwargs)

        # 规范化日期格式
        if start_date:
            try:
                self.start_date = pd.to_datetime(start_date).strftime('%Y%m%d')
            except (ValueError, TypeError) as e:
                self.logger.error(f"无效的 start_date 格式: {start_date}。错误: {e}")
                raise ValueError(f"无法解析 start_date: {start_date}") from e
        else:
            self.start_date = None

        if end_date:
            try:
                self.end_date = pd.to_datetime(end_date).strftime('%Y%m%d')
            except (ValueError, TypeError) as e:
                self.logger.error(f"无效的 end_date 格式: {end_date}。错误: {e}")
                raise ValueError(f"无法解析 end_date: {end_date}") from e
        else:
            self.end_date = None

        self.update_type = update_type
        if smart_cutoff is not None and type(smart_cutoff) is not date:
            raise ValueError("smart_cutoff must be a business date")
        self.smart_cutoff = smart_cutoff
        
        # 应用配置
        self.task_specific_config = task_config or {}
        self._apply_config(self.task_specific_config)

    @staticmethod
    def _parse_bool(value: Any, default: bool = False) -> bool:
        if isinstance(value, bool):
            return value
        if value is None:
            return default
        if isinstance(value, (int, float)):
            return bool(value)
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in {"1", "true", "yes", "y", "on"}:
                return True
            if normalized in {"0", "false", "no", "n", "off", ""}:
                return False
        return default

    @staticmethod
    def _parse_stream_update_types(value: Any, default: Any) -> set[str]:
        raw_value = default if value is None else value
        if isinstance(raw_value, str):
            values = [item.strip() for item in raw_value.replace(";", ",").split(",")]
        elif isinstance(raw_value, (list, tuple, set)):
            values = [str(item).strip() for item in raw_value]
        else:
            values = [str(raw_value).strip()]
        return {item.lower() for item in values if item}

    def _apply_config(self, task_config: Dict):
        """合并代码默认值和配置文件设置。"""
        cls = type(self)

        self.concurrent_limit = int(task_config.get("concurrent_limit", cls.default_concurrent_limit))
        self.max_retries = int(task_config.get("max_retries", cls.default_max_retries))
        self.retry_delay = int(task_config.get("retry_delay", cls.default_retry_delay))
        self.stream_batches = self._parse_bool(
            task_config.get("stream_batches", cls.default_stream_batches),
            cls.default_stream_batches,
        )
        self.continue_on_stream_batch_failure = self._parse_bool(
            task_config.get(
                "continue_on_stream_batch_failure",
                cls.default_continue_on_stream_batch_failure,
            ),
            cls.default_continue_on_stream_batch_failure,
        )
        self.stream_save_batch_size = int(
            task_config.get(
                "stream_save_batch_size",
                task_config.get(
                    "stream_flush_rows",
                    task_config.get(
                        "save_batch_size",
                        task_config.get("batch_size", cls.default_stream_save_batch_size),
                    ),
                ),
            )
        )
        self.stream_update_types = self._parse_stream_update_types(
            task_config.get("stream_update_types"),
            cls.default_stream_update_types,
        )
        self.smart_lookback_days = int(task_config.get("smart_lookback_days", cls.smart_lookback_days))
        raw_initial_lookback = task_config.get(
            "smart_initial_lookback_days",
            cls.smart_initial_lookback_days,
        )
        if raw_initial_lookback in (None, ""):
            self.smart_initial_lookback_days = None
        else:
            self.smart_initial_lookback_days = max(1, int(raw_initial_lookback))
        raw_refresh_interval = task_config.get(
            "smart_refresh_interval_days",
            cls.smart_refresh_interval_days,
        )
        if raw_refresh_interval in (None, ""):
            self.smart_refresh_interval_days = None
        else:
            self.smart_refresh_interval_days = int(raw_refresh_interval)

        # 处理数据保存批次大小配置 (优先使用save_batch_size，向后兼容batch_size)
        self.save_batch_size = int(
            task_config.get("save_batch_size",
                           task_config.get("batch_size", cls.default_save_batch_size))
        )

        self.logger.debug(
            f"'{self.name}': Applied config - concurrent_limit={self.concurrent_limit}, "
            f"max_retries={self.max_retries}, retry_delay={self.retry_delay}, "
            f"save_batch_size={self.save_batch_size}, stream_batches={self.stream_batches}"
        )

    def _should_stream_batches(self, kwargs: Optional[Dict[str, Any]] = None) -> bool:
        params = kwargs or {}
        stream_enabled = self._parse_bool(
            params.get(
                "stream_batches",
                self.task_specific_config.get("stream_batches", self.stream_batches),
            ),
            self.stream_batches,
        )
        if not stream_enabled:
            return False

        stream_update_types = self._parse_stream_update_types(
            params.get(
                "stream_update_types",
                self.task_specific_config.get(
                    "stream_update_types",
                    getattr(self, "stream_update_types", self.default_stream_update_types),
                ),
            ),
            getattr(self, "stream_update_types", self.default_stream_update_types),
        )
        if "*" in stream_update_types or "all" in stream_update_types:
            return True
        update_type = str(params.get("update_type") or self.update_type or "").strip().lower()
        return update_type in stream_update_types

    def _continue_on_stream_batch_failure(self, kwargs: Optional[Dict[str, Any]] = None) -> bool:
        params = kwargs or {}
        return self._parse_bool(
            params.get(
                "continue_on_stream_batch_failure",
                self.task_specific_config.get(
                    "continue_on_stream_batch_failure",
                    self.continue_on_stream_batch_failure,
                ),
            ),
            self.continue_on_stream_batch_failure,
        )

    def _resolve_stream_save_batch_size(self, kwargs: Optional[Dict[str, Any]] = None) -> int:
        params = kwargs or {}
        raw_value = params.get(
            "stream_save_batch_size",
            params.get(
                "stream_flush_rows",
                self.task_specific_config.get(
                    "stream_save_batch_size",
                    self.task_specific_config.get(
                        "stream_flush_rows",
                        self.task_specific_config.get(
                            "save_batch_size",
                            self.task_specific_config.get(
                                "batch_size",
                                getattr(self, "stream_save_batch_size", self.default_stream_save_batch_size),
                            ),
                        ),
                    ),
                ),
            ),
        )
        try:
            return max(1, int(raw_value))
        except (TypeError, ValueError):
            return max(1, int(self.default_stream_save_batch_size))

    @abstractmethod
    async def get_batch_list(self, **kwargs) -> List[Any]:
        """
        根据日期范围等参数生成批次列表 (子类必须实现)。
        """
        raise NotImplementedError

    @abstractmethod
    async def prepare_params(self, batch: Any) -> Dict[str, Any]:
        """为给定的批次准备API请求参数 (子类必须实现)。"""
        raise NotImplementedError

    @abstractmethod
    async def fetch_batch(self, params: Dict[str, Any], stop_event: Optional[asyncio.Event] = None) -> Optional[Any]:
        """获取单个批次的数据 (子类必须实现)。"""
        raise NotImplementedError

    async def _determine_date_range(self) -> Optional[Dict[str, str]]:
        """根据更新类型确定并返回开始和结束日期。"""
        self.logger.info(f"'{self.name}' - Determining date range for update_type='{self.update_type}'...")
        self._smart_skip_reason = None
        
        start, end = None, None
        
        if self.update_type == UpdateTypes.MANUAL:
            if not self.start_date or not self.end_date:
                raise ValueError("Manual update requires start_date and end_date.")
            start, end = self.start_date, self.end_date
            
        elif self.update_type == UpdateTypes.SMART:
            if await self._should_skip_smart_by_recent_update_time():
                return None

            latest_date_in_db = await self.get_latest_date_for_task()
            # 兼容 TIMESTAMP 类型日期列：统一转换为 date，避免 datetime/date 比较报错
            if isinstance(latest_date_in_db, datetime):
                latest_date_in_db = latest_date_in_db.date()

            end_dt = datetime.now().date()
            # Limit both the anchor and the batch end. Passing end_date to
            # execute() alone is ineffective: SMART rebuilds the date range.
            if self.smart_cutoff is not None:
                end_dt = min(end_dt, self.smart_cutoff)
            
            if latest_date_in_db:
                anchor_dt = latest_date_in_db
                if anchor_dt > end_dt:
                    self.logger.warning(
                        "'%s' - 数据库最新日期 %s 晚于当前日期 %s，SMART 将以当前日期作为回看锚点，避免跳过历史修订窗口。",
                        self.name,
                        anchor_dt.strftime("%Y%m%d"),
                        end_dt.strftime("%Y%m%d"),
                    )
                    anchor_dt = end_dt
                start_dt = anchor_dt + timedelta(days=1) - timedelta(days=self.smart_lookback_days)
                default_start_dt = datetime.strptime(self.default_start_date, "%Y%m%d").date()
                start_dt = max(start_dt, default_start_dt)
            else:
                default_start_dt = datetime.strptime(self.default_start_date, "%Y%m%d").date()
                if self.smart_initial_lookback_days:
                    start_dt = max(
                        end_dt - timedelta(days=self.smart_initial_lookback_days - 1),
                        default_start_dt,
                    )
                    self.logger.info(
                        "'%s' - 无历史数据，SMART 初始窗口限制为最近 %s 天，"
                        "显式 FULL 才从默认起点回填。",
                        self.name,
                        self.smart_initial_lookback_days,
                    )
                else:
                    start_dt = default_start_dt

            if start_dt > end_dt:
                self.logger.info(f"'{self.name}' - Data is already up to date. No batches to generate.")
                return None
            start, end = start_dt.strftime("%Y%m%d"), end_dt.strftime("%Y%m%d")
            self.logger.info(
                "'%s' - SMART date range: latest_date=%s, lookback_days=%s, start_date=%s, end_date=%s",
                self.name,
                latest_date_in_db.strftime("%Y%m%d") if latest_date_in_db else None,
                self.smart_lookback_days,
                start,
                end,
            )
            
        elif self.update_type == UpdateTypes.FULL:
            start, end = self.default_start_date, datetime.now().strftime("%Y%m%d")
            
        else:
            raise ValueError(f"Unsupported update_type: {self.update_type}")
            
        return {"start_date": start, "end_date": end}

    async def _should_skip_smart_by_recent_update_time(self) -> bool:
        """Skip SMART refreshes for tables that are intentionally low-frequency."""
        if self.update_type != UpdateTypes.SMART:
            return False

        interval_days = getattr(self, "smart_refresh_interval_days", None)
        if interval_days is None or interval_days <= 0:
            return False

        try:
            if not await self.db.table_exists(self):
                return False

            getter = getattr(self.db, "get_latest_update_time", None)
            if callable(getter):
                latest_update_time = await getter(self)
            else:
                latest_update_time = await self.db.get_latest_date(self, "update_time")
            if not latest_update_time:
                return False

            if not isinstance(latest_update_time, datetime):
                latest_update_time = pd.to_datetime(latest_update_time).to_pydatetime()
            latest_update_time = latest_update_time.replace(tzinfo=None)

            age = datetime.now() - latest_update_time
            if age <= timedelta(days=interval_days):
                self._smart_skip_reason = (
                    f"SMART 模式检测到表最近更新时间 {latest_update_time}，"
                    f"{interval_days} 天内无需重复拉取，自动跳过。"
                )
                self.logger.info("%s: %s", self.name, self._smart_skip_reason)
                return True
        except Exception as e:
            self.logger.warning(
                "%s: SMART 最近更新时间跳过判断失败，将继续执行: %s",
                self.name,
                e,
            )

        return False

    async def _execute_batches(self, batches: List[Any], stop_event: Optional[asyncio.Event] = None) -> List[Any]:
        """
        使用信号量并发执行所有批次的数据获取，并包含重试逻辑。
        """
        if not batches:
            return []
            
        semaphore = asyncio.Semaphore(self.concurrent_limit)
        progress_bar = tqdm(total=len(batches), desc=f"Executing {self.name}", unit="batch")
        failed_batches: List[Dict[str, Any]] = []
        
        async def process_batch_with_retry(batch):
            async with semaphore:
                return await self._fetch_batch_with_retry(batch, stop_event=stop_event)

        tasks = []
        for batch in batches:
            if stop_event and stop_event.is_set():
                self.logger.warning(f"'{self.name}' - Stop signal detected before creating all tasks. Halting batch creation.")
                break # 停止创建新的批处理任务
            tasks.append(asyncio.create_task(process_batch_with_retry(batch)))

        results = []
        for future in asyncio.as_completed(tasks):
            try:
                batch_result = await future
                if not batch_result:
                    continue
                if not batch_result.get("success"):
                    failed_batches.append(batch_result)
                    continue
                result = batch_result.get("data")
                if result is not None:
                    results.append(result)
            except asyncio.CancelledError:
                self.logger.warning(f"'{self.name}' - Batch processing was cancelled.")
                # Ensure remaining tasks are cancelled
                for t in tasks:
                    if not t.done():
                        t.cancel()
                raise # Re-raise the cancellation to be caught by the calling method
            finally:
                progress_bar.update(1)

        progress_bar.close()

        if failed_batches:
            sample_errors = "; ".join(
                f"batch={item.get('batch')}, error={item.get('error')}"
                for item in failed_batches[:3]
            )
            error_type = (TransientCollectionError if all(item.get("retryable") for item in failed_batches)
                          else RuntimeError)
            raise error_type(
                f"'{self.name}' - {len(failed_batches)}/{len(batches)} batches failed; "
                f"aborting save to avoid partial data. Sample errors: {sample_errors}"
            )

        return results

    async def _get_effective_batch_list(self, **kwargs: Any) -> List[Any]:
        date_range = await self._determine_date_range()
        if not date_range:
            return []

        start_date = date_range["start_date"]
        end_date = date_range["end_date"]
        self._effective_start_date = start_date
        self._effective_end_date = end_date

        if self.start_date:
            kwargs["start_date"] = self.start_date
        if self.end_date:
            kwargs["end_date"] = self.end_date
        kwargs["update_type"] = self.update_type

        batch_gen_params = {**kwargs, "start_date": start_date, "end_date": end_date}
        from ..tools.calendar import reset_calendar_db_manager, set_calendar_db_manager

        calendar_token = set_calendar_db_manager(getattr(self, "reference_db", self.db))
        try:
            return await self.get_batch_list(**batch_gen_params)
        finally:
            reset_calendar_db_manager(calendar_token)

    async def _fetch_stream_batch_with_retry(
        self, batch: Any, *, stop_event: Optional[asyncio.Event],
    ) -> Dict[str, Any]:
        return await self._fetch_batch_with_retry(batch, stop_event=stop_event)

    async def _fetch_batch_with_retry(
        self, batch: Any, *, stop_event: Optional[asyncio.Event],
    ) -> Dict[str, Any]:
        if stop_event and stop_event.is_set():
            raise asyncio.CancelledError
        try:
            params = await self.prepare_params(batch)
        except Exception as error:
            self.logger.warning("%s batch preparation failed (%s)", self.name, type(error).__name__)
            return {
                "success": False, "batch": batch, "error": type(error).__name__,
                "retryable": is_transient_collection_error(error),
            }
        attempts = max(1, self.max_retries)
        for attempt in range(1, attempts + 1):
            if stop_event and stop_event.is_set():
                raise asyncio.CancelledError
            try:
                data = await self.fetch_batch(params, stop_event=stop_event)
                return {"success": True, "batch": batch, "params": params, "data": data}
            except asyncio.CancelledError:
                raise
            except Exception as error:
                retryable = is_transient_collection_error(error)
                self.logger.warning(
                    "%s batch fetch failed on attempt %s/%s (%s)",
                    self.name, attempt, attempts, type(error).__name__,
                )
                if not retryable or attempt == attempts:
                    return {
                        "success": False, "batch": batch,
                        "error": type(error).__name__, "retryable": retryable,
                    }
                if not await wait_for_collection_retry(self.retry_delay * attempt, stop_event):
                    raise asyncio.CancelledError

    async def _process_validate_stream_frame(
        self,
        raw_data: pd.DataFrame,
        *,
        params: Dict[str, Any],
        stop_event: Optional[asyncio.Event],
        runtime_kwargs: Dict[str, Any],
    ) -> Dict[str, Any]:
        if raw_data is None or raw_data.empty:
            return {"data": None, "validation": True, "validation_details": None}

        process_kwargs = {**runtime_kwargs, **params}
        processed = self.process_data(raw_data, stop_event=stop_event, **process_kwargs)
        if asyncio.iscoroutine(processed):
            processed = await processed
        if processed is None or (isinstance(processed, pd.DataFrame) and processed.empty):
            return {"data": None, "validation": True, "validation_details": None}

        validation_passed, validated_data, validation_details = self._validate_data(
            processed,
            stop_event=stop_event,
            validation_mode=getattr(self, "validation_mode", "report"),
        )
        if validated_data is None or (isinstance(validated_data, pd.DataFrame) and validated_data.empty):
            return {
                "data": None,
                "validation": validation_passed,
                "validation_details": validation_details,
            }

        return {
            "data": validated_data,
            "validation": validation_passed,
            "validation_details": validation_details,
        }

    async def _save_stream_buffer(
        self,
        buffer: List[pd.DataFrame],
        *,
        stop_event: Optional[asyncio.Event],
        ensure_table: bool,
    ) -> Dict[str, Any]:
        if not buffer:
            return {"rows": 0, "table_checked": False}
        data = buffer[0] if len(buffer) == 1 else pd.concat(buffer, ignore_index=True)
        save_result = await self._save_data(
            data,
            stop_event=stop_event,
            ensure_table=ensure_table,
        )
        rows = save_result.get("rows", 0) if isinstance(save_result, dict) else 0
        return {"rows": rows, "table_checked": True}

    async def _process_validate_save_stream_frame(
        self,
        raw_data: pd.DataFrame,
        *,
        params: Dict[str, Any],
        stop_event: Optional[asyncio.Event],
        runtime_kwargs: Dict[str, Any],
        ensure_table: bool,
    ) -> Dict[str, Any]:
        process_result = await self._process_validate_stream_frame(
            raw_data,
            params=params,
            stop_event=stop_event,
            runtime_kwargs=runtime_kwargs,
        )
        validated_data = process_result.get("data")
        if validated_data is None or (isinstance(validated_data, pd.DataFrame) and validated_data.empty):
            return {
                "rows": 0,
                "validation": process_result.get("validation", True),
                "validation_details": process_result.get("validation_details"),
                "table_checked": False,
            }
        save_result = await self._save_stream_buffer(
            [validated_data],
            stop_event=stop_event,
            ensure_table=ensure_table,
        )
        return {
            "rows": save_result.get("rows", 0),
            "validation": process_result.get("validation", True),
            "validation_details": process_result.get("validation_details"),
            "table_checked": save_result.get("table_checked", False),
        }

    def _collect_plan_review_items(self) -> List[Dict[str, str]]:
        deduped: Dict[tuple[str, str], Dict[str, str]] = {}
        raw_items = getattr(self, "_plan_review_items", None) or []
        for item in raw_items:
            if isinstance(item, dict):
                item_task = str(item.get("task") or self.name)
                item_key = str(item.get("key") or item.get("message") or "")
                item_msg = str(item.get("message") or item_key)
                if item_key:
                    deduped[(item_task, item_key)] = {
                        "task": item_task,
                        "key": item_key,
                        "message": item_msg,
                    }
        known_messages = {entry["message"] for entry in deduped.values()}
        for issue in getattr(self, "_plan_review_issues", None) or []:
            msg = str(issue)
            if msg and msg not in known_messages:
                deduped[(self.name, msg)] = {
                    "task": self.name,
                    "key": msg,
                    "message": msg,
                }
                known_messages.add(msg)
        return list(deduped.values())

    async def _verify_stream_save_commit(
        self,
        data: pd.DataFrame,
        batches: List[Any],
        *,
        save_exc: Optional[BaseException] = None,
        stop_event: Optional[asyncio.Event] = None,
        evidence=None,
    ) -> str:
        """Only transaction-specific evidence can authorize counting or replay."""
        if stop_event and stop_event.is_set():
            return "ambiguous"
        if evidence is not None and evidence.xids:
            if evidence.failure is not save_exc:
                return "ambiguous"
            return await transaction_verdict(self.db, evidence.xids)
        if getattr(save_exc, "transaction_rolled_back", False) is True:
            return "not_committed"
        # Adapters managing their own writer can attach the exact transaction ID.
        xid = getattr(save_exc, "write_xid", None)
        if xid is not None:
            return await transaction_verdict(self.db, [str(xid)])
        verify_fn = getattr(self.db, "verify_saved_rows", None)
        if callable(verify_fn):
            try:
                import inspect

                sig = inspect.signature(verify_fn)
                if "save_exc" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    verdict = await verify_fn(
                        data,
                        self.get_full_table_name(),
                        list(self.primary_keys or []),
                        save_exc=save_exc,
                    )
                else:
                    verdict = await verify_fn(
                        data, self.get_full_table_name(), list(self.primary_keys or [])
                    )
                return verdict if verdict in {"committed", "not_committed", "ambiguous"} else "ambiguous"
            except Exception:
                return "ambiguous"
        # Neither a matching pre-existing row nor an empty snapshot proves
        # the outcome of this write. PID reuse and unrelated SQLSTATEs do not either.
        return "ambiguous"

    async def _execute_streaming(
        self,
        stop_event: Optional[asyncio.Event] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        self.logger.info("'%s' - Streaming fetch/process/save enabled.", self.name)
        is_resuming = "_resume_stream_batches" in kwargs
        batches = list(await self._get_stream_batches(stop_event, kwargs))
        review_items = self._collect_plan_review_items()
        review_messages = [item["message"] for item in review_items]
        review_count = len(review_items)
        if not batches:
            if review_count:
                self.logger.warning("'%s' - Plan has pending review issues: %s", self.name, review_messages)
                final_result = {
                    "status": "needs_review",
                    "table": self.table_name,
                    "rows": 0,
                    "processed_batches": 0,
                    "empty_batches": 0,
                    "saved_batches": 0,
                    "runtime_failed_batches": 0,
                    "failed_batches": review_count,
                    "pending_review_count": review_count,
                    "pending_review_items": review_items,
                    "pending_review_issues": review_messages,
                    "error": "; ".join(review_messages),
                    "retryable": False,
                    "stream_batches": True,
                }
                await self._post_execute(final_result, stop_event=stop_event)
                return final_result
            self.logger.info("'%s' - No batches to process. Task finished.", self.name)
            result = {"status": "no_data", "rows": 0, "task": self.name}
            await self._post_execute(result, stop_event=stop_event)
            return result

        total_rows = 0
        processed_batches = 0
        committed_processed_batches = 0
        empty_batches = 0
        saved_batches = 0
        failed_batches: List[Dict[str, Any]] = []
        validation_passed_all = True
        last_validation_details = None
        table_checked = False
        self._stream_commit_state = None
        self._stream_committed_progress = {
            "rows": 0,
            "processed_batches": 0,
            "empty_batches": 0,
            "saved_batches": 0,
        }
        self._stream_save_attempted = False
        self._stream_total_batches = len(batches)
        committed_indices: set[int] = set()
        permanent_failed_indices: set[int] = set()
        completed_fetches: Dict[int, Dict[str, Any]] = {}
        buffered_indices: List[int] = []
        buffered_batches: List[Any] = []
        next_index = 0
        resumable_pause: Optional[Dict[str, Any]] = None
        continue_on_failure = self._continue_on_stream_batch_failure(kwargs)
        concurrency = max(1, int(getattr(self, "concurrent_limit", 1)))
        stream_save_batch_size = self._resolve_stream_save_batch_size(kwargs)
        save_buffer: List[pd.DataFrame] = []
        save_buffer_rows = 0
        save_buffer_batch_count = 0
        progress_completed_batches = 0
        progress_log_interval = max(1, min(50, len(batches) // 20 or 1))

        def compute_resumable_indices() -> List[int]:
            return [
                i
                for i in range(len(batches))
                if i not in committed_indices and i not in permanent_failed_indices
            ]

        progress_bar = tqdm(total=len(batches), desc=f"Executing {self.name}", unit="batch")
        pending: set[asyncio.Task] = set()

        async def cancel_pending() -> None:
            if not pending:
                return
            for item in pending:
                item.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

        async def fetch_indexed(batch_idx: int, batch: Any) -> Dict[str, Any]:
            result = await self._fetch_stream_batch_with_retry(batch, stop_event=stop_event)
            result["batch_idx"] = batch_idx
            completed_fetches[batch_idx] = result
            return result

        async def settle_dispatched() -> None:
            # No new requests are scheduled during a pause. Let outstanding
            # requests finish so a consumed claim cannot become a fresh gap.
            nonlocal empty_batches
            if pending:
                await asyncio.gather(*pending)
                # All dispatched tasks now belong to this settlement, including
                # empty batches. Do not feed them back into the next wait.
                pending.clear()
            for idx, result in completed_fetches.items():
                if not result.get("success"):
                    failed_batches.append(result)
                    if not result.get("retryable"):
                        permanent_failed_indices.add(idx)
                elif result.get("data") is None or result["data"].empty:
                    committed_indices.add(idx)
                    empty_batches += 1
            self._stream_committed_progress["empty_batches"] = empty_batches
            completed_fetches.clear()

        def schedule_next() -> None:
            nonlocal next_index
            if next_index >= len(batches):
                return
            batch_idx = next_index
            batch = batches[batch_idx]
            next_index += 1
            pending.add(asyncio.create_task(fetch_indexed(batch_idx, batch)))

        def update_stream_progress(batch_count: int = 1) -> None:
            nonlocal progress_completed_batches
            if batch_count <= 0:
                return

            progress_bar.update(batch_count)
            progress_completed_batches += batch_count
            progress_bar.set_postfix(
                rows=total_rows,
                buffered=save_buffer_rows,
                saves=saved_batches,
                empty=empty_batches,
                failed=len(failed_batches),
                refresh=False,
            )
            if (
                progress_completed_batches <= 3
                or progress_completed_batches >= len(batches)
                or progress_completed_batches % progress_log_interval == 0
            ):
                self.logger.info(
                    "'%s' - Streaming progress: %s/%s batches handled, %s rows saved, "
                    "%s rows buffered, %s empty, %s failed.",
                    self.name,
                    progress_completed_batches,
                    len(batches),
                    total_rows,
                    save_buffer_rows,
                    empty_batches,
                    len(failed_batches),
                )

        async def flush_save_buffer() -> str:
            nonlocal save_buffer, save_buffer_rows, save_buffer_batch_count
            nonlocal total_rows, saved_batches, table_checked, committed_processed_batches
            nonlocal buffered_indices, buffered_batches
            if not save_buffer:
                return "ok"
            buffered_batch_count = save_buffer_batch_count
            merged_df = save_buffer[0] if len(save_buffer) == 1 else pd.concat(save_buffer, ignore_index=True)
            self._stream_save_attempted = True
            try:
                with track_stream_write(self.db) as evidence:
                    save_result = await self._save_stream_buffer(
                        save_buffer,
                        stop_event=stop_event,
                        ensure_table=not table_checked,
                    )
            except asyncio.CancelledError:
                raise
            except Exception as save_exc:
                if is_transient_collection_error(save_exc):
                    try:
                        commit_state = await self._verify_stream_save_commit(
                            merged_df,
                            list(buffered_batches),
                            save_exc=save_exc,
                            evidence=evidence,
                            stop_event=stop_event,
                        )
                    except Exception:
                        commit_state = "ambiguous"
                    self._stream_commit_state = commit_state
                    if commit_state == "committed":
                        pks = list(self.primary_keys or [])
                        confirmed_rows = (
                            len(merged_df.drop_duplicates(subset=pks, keep="last"))
                            if pks and all(pk in merged_df.columns for pk in pks)
                            else len(merged_df)
                        )
                        total_rows += confirmed_rows
                        table_checked = True
                        saved_batches += 1
                        committed_processed_batches += buffered_batch_count
                        committed_indices.update(buffered_indices)
                        self._stream_committed_progress = {
                            "rows": total_rows,
                            "processed_batches": committed_processed_batches,
                            "empty_batches": empty_batches,
                            "saved_batches": saved_batches,
                        }
                        save_buffer = []
                        save_buffer_rows = 0
                        save_buffer_batch_count = 0
                        buffered_indices = []
                        buffered_batches = []
                        update_stream_progress(buffered_batch_count)
                        return "pause_committed"
                    if commit_state == "not_committed":
                        save_buffer = []
                        save_buffer_rows = 0
                        save_buffer_batch_count = 0
                        buffered_indices = []
                        buffered_batches = []
                        return "pause_not_committed"
                    self._stream_commit_state = "ambiguous"
                raise
            total_rows += int(save_result.get("rows", 0) or 0)
            if save_result.get("table_checked"):
                table_checked = True
                saved_batches += 1
            committed_processed_batches += buffered_batch_count
            committed_indices.update(buffered_indices)
            self._stream_committed_progress = {
                "rows": total_rows,
                "processed_batches": committed_processed_batches,
                "empty_batches": empty_batches,
                "saved_batches": saved_batches,
            }
            save_buffer = []
            save_buffer_rows = 0
            save_buffer_batch_count = 0
            buffered_indices = []
            buffered_batches = []
            update_stream_progress(buffered_batch_count)
            return "ok"

        for _ in range(min(concurrency, len(batches))):
            schedule_next()

        try:
            while pending and resumable_pause is None:
                if stop_event and stop_event.is_set():
                    raise asyncio.CancelledError

                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    batch_result = await task
                    batch_idx = batch_result["batch_idx"]
                    completed_fetches.pop(batch_idx)

                    if not batch_result.get("success"):
                        failed_batches.append(batch_result)
                        if not batch_result.get("retryable"):
                            permanent_failed_indices.add(batch_idx)
                        if not continue_on_failure:
                            update_stream_progress(1)
                            await settle_dispatched()
                            sample = batch_result.get("error", "unknown batch failure")
                            partial = f"; {total_rows} rows were already saved" if total_rows else ""
                            if (
                                not is_resuming
                                and concurrency == 1 and not review_count
                                and not self._stream_save_attempted
                                and total_rows == 0
                                and saved_batches == 0
                                and not permanent_failed_indices
                                and batch_result.get("retryable") is True
                            ):
                                raise TransientCollectionError(
                                    f"'{self.name}' - Streaming batch failed: {sample}"
                                )
                            if batch_result.get("retryable") is True and validation_passed_all:
                                remaining = [batches[i] for i in compute_resumable_indices()]
                                if remaining:
                                    resumable_pause = {
                                        "remaining": remaining,
                                        "permanent_count": len(permanent_failed_indices),
                                        "error": f"'{self.name}' - Streaming batch failed: {sample}",
                                    }
                                    break
                            raise RuntimeError(f"'{self.name}' - Streaming batch failed: {sample}{partial}")
                        update_stream_progress(1)
                        schedule_next()
                        continue

                    raw_data = batch_result.get("data")
                    if raw_data is None or raw_data.empty:
                        empty_batches += 1
                        committed_indices.add(batch_idx)
                        self._stream_committed_progress["empty_batches"] = empty_batches
                        update_stream_progress(1)
                        schedule_next()
                        continue

                    processed_batches += 1
                    chunk_result = await self._process_validate_stream_frame(
                        raw_data,
                        params=batch_result.get("params") or {},
                        stop_event=stop_event,
                        runtime_kwargs=kwargs,
                    )
                    if not chunk_result.get("validation", True):
                        validation_passed_all = False
                        permanent_failed_indices.add(batch_idx)
                    if chunk_result.get("validation_details") is not None:
                        last_validation_details = chunk_result.get("validation_details")

                    validated_data = chunk_result.get("data")
                    if validated_data is not None and not validated_data.empty:
                        save_buffer.append(validated_data)
                        save_buffer_rows += len(validated_data)
                        save_buffer_batch_count += 1
                        buffered_indices.append(batch_idx)
                        buffered_batches.append(batches[batch_idx])
                        if save_buffer_rows >= stream_save_batch_size:
                            signal = await flush_save_buffer()
                            if signal != "ok":
                                await settle_dispatched()
                                remaining = [batches[i] for i in compute_resumable_indices()]
                                if remaining:
                                    resumable_pause = {
                                        "remaining": remaining,
                                        "permanent_count": len(permanent_failed_indices),
                                        "error": f"'{self.name}' - Streaming save interrupted ({self._stream_commit_state})",
                                        "commit_state": self._stream_commit_state,
                                    }
                                break
                    else:
                        if chunk_result.get("validation", True):
                            committed_indices.add(batch_idx)
                        update_stream_progress(1)

                    schedule_next()
            if resumable_pause is None:
                signal = await flush_save_buffer()
                if signal != "ok":
                    remaining = [batches[i] for i in compute_resumable_indices()]
                    if remaining:
                        resumable_pause = {
                            "remaining": remaining,
                            "permanent_count": len(permanent_failed_indices),
                            "error": f"'{self.name}' - Streaming save interrupted ({self._stream_commit_state})",
                            "commit_state": self._stream_commit_state,
                        }
        finally:
            await cancel_pending()
            progress_bar.close()

        if resumable_pause is not None:
            remaining = resumable_pause["remaining"]
            permanent_count = int(resumable_pause.get("permanent_count", 0))
            runtime_failed = permanent_count + len(remaining)
            final_result = {
                "status": "partial_success" if total_rows > 0 else "error",
                "table": self.table_name,
                "rows": total_rows,
                "processed_batches": committed_processed_batches,
                "empty_batches": empty_batches,
                "saved_batches": saved_batches,
                "runtime_failed_batches": runtime_failed,
                "failed_batches": runtime_failed + review_count,
                "retryable_failed_batches": len(remaining),
                "stream_batches": True,
                "validation": validation_passed_all,
                "error": resumable_pause["error"],
                "validation_details": last_validation_details
                or {
                    "status": "passed" if validation_passed_all else "failed",
                    "validation_mode": getattr(self, "validation_mode", "report"),
                },
            }
            if resumable_pause.get("commit_state"):
                final_result["commit_state"] = resumable_pause["commit_state"]
            if review_count:
                final_result["pending_review_count"] = review_count
                final_result["pending_review_items"] = review_items
                final_result["pending_review_issues"] = review_messages
            await self._post_execute(final_result, stop_event=stop_event)
            if validation_passed_all and remaining:
                self._stream_retry_state = (remaining, kwargs)
            else:
                final_result.pop("retryable_failed_batches", None)
            self.logger.info("任务暂停待续跑: %s", final_result)
            return final_result

        status = "no_data" if total_rows == 0 and not failed_batches else "success"
        if failed_batches or not validation_passed_all:
            status = "partial_success" if total_rows > 0 else "error"
        if review_count and status in {"success", "no_data"}:
            status = "partial_success" if total_rows > 0 else "needs_review"

        runtime_failed = len(failed_batches)
        final_result = {
            "status": status,
            "table": self.table_name,
            "rows": total_rows,
            "processed_batches": processed_batches,
            "empty_batches": empty_batches,
            "saved_batches": saved_batches,
            "runtime_failed_batches": runtime_failed,
            "failed_batches": runtime_failed + review_count,
            "stream_batches": True,
            "validation": validation_passed_all,
            "validation_details": last_validation_details
            or {
                "status": "passed" if validation_passed_all else "failed",
                "validation_mode": getattr(self, "validation_mode", "report"),
            },
        }
        if self._stream_commit_state:
            final_result["commit_state"] = self._stream_commit_state
        if review_count:
            final_result["pending_review_count"] = review_count
            final_result["pending_review_items"] = review_items
            final_result["pending_review_issues"] = review_messages
            final_result["error"] = final_result.get("error") or "; ".join(review_messages)
        await self._post_execute(final_result, stop_event=stop_event)
        self._record_stream_gaps(final_result, failed_batches, kwargs)
        self.logger.info("任务执行完成: %s", final_result)
        return final_result

    async def _get_stream_batches(self, stop_event, kwargs):
        resume = kwargs.pop("_resume_stream_batches", None)
        self._stream_retry_state = None
        if resume is not None:
            return resume
        await self._pre_execute(stop_event=stop_event, **kwargs)
        return await self._get_effective_batch_list(**kwargs)

    def _record_stream_gaps(self, result, failed_batches, kwargs):
        retryable_batches = [item["batch"] for item in failed_batches if item.get("retryable")]
        if (retryable_batches and result.get("validation") is True
                and result.get("status") in {"partial_success", "error"}):
            result["retryable_failed_batches"] = len(retryable_batches)
            self._stream_retry_state = (retryable_batches, kwargs)

    def _finalize_stream_failure(
        self, error: BaseException, *, is_resume: bool = False
    ) -> Dict[str, Any]:
        failure = self._handle_error(error)
        progress = getattr(self, "_stream_committed_progress", None)
        if progress is not None:
            failure.update(
                {
                    "table": self.table_name,
                    "rows": progress["rows"],
                    "processed_batches": progress["processed_batches"],
                    "empty_batches": progress["empty_batches"],
                    "saved_batches": progress["saved_batches"],
                    "stream_batches": True,
                }
            )
            commit_state = getattr(self, "_stream_commit_state", None)
            if commit_state:
                failure["commit_state"] = commit_state
            save_attempted = bool(getattr(self, "_stream_save_attempted", False))
            retryable = (
                not is_resume
                and not save_attempted
                and progress["rows"] == 0
                and progress["saved_batches"] == 0
                and not isinstance(error, asyncio.CancelledError)
                and is_transient_collection_error(error)
            )
            failure["retryable"] = retryable
            if not retryable:
                total_batches = int(getattr(self, "_stream_total_batches", 0) or 0)
                uncommitted = max(
                    0,
                    total_batches
                    - progress["processed_batches"]
                    - progress["empty_batches"],
                )
                failure["failed_batches"] = max(1, uncommitted)
        else:
            failure["retryable"] = (
                not is_resume
                and not isinstance(error, asyncio.CancelledError)
                and is_transient_collection_error(error)
            )
        review_items = self._collect_plan_review_items()
        if review_items:
            runtime = int(failure.get("failed_batches", 0))
            failure.update(
                runtime_failed_batches=runtime,
                failed_batches=runtime + len(review_items),
                pending_review_count=len(review_items),
                pending_review_items=review_items,
                pending_review_issues=[item["message"] for item in review_items],
            )
        return failure

    async def resume_failed_stream_batches(self, stop_event=None):
        """Re-fetch only known unsaved batches from this task instance."""
        state = getattr(self, "_stream_retry_state", None)
        if state is None:
            raise ValueError("No resumable collection gaps")
        batches, kwargs = state
        self._stream_retry_state = None
        self._stream_committed_progress = None
        self._stream_save_attempted = False
        self._stream_total_batches = 0
        self._stream_commit_state = None
        try:
            return await self._execute_streaming(
                stop_event=stop_event, _resume_stream_batches=batches, **kwargs,
            )
        except asyncio.CancelledError:
            self.logger.warning("任务 %s 续跑被取消。", self.name)
            return self._finalize_stream_failure(
                asyncio.CancelledError("任务被用户取消"), is_resume=True
            )
        except Exception as e:
            self.logger.error(
                "任务续跑失败: 类型=%s, 错误=%s",
                type(e).__name__,
                str(e),
                exc_info=True,
            )
            return self._finalize_stream_failure(e, is_resume=True)

    async def execute(
        self,
        stop_event: Optional[asyncio.Event] = None,
        **kwargs: Any,
    ):
        self._stream_committed_progress = None
        self._stream_save_attempted = False
        self._stream_total_batches = 0
        self._stream_commit_state = None
        self._plan_review_issues = []
        self._plan_review_items = []
        try:
            if self.data_source == "excel" and not (
                stop_event and stop_event.is_set()
            ):
                from ..sources.excel.input_file import missing_excel_input_reason

                skip_reason = missing_excel_input_reason(self)
                if skip_reason:
                    self.logger.info("任务 %s: %s", self.name, skip_reason)
                    return {"status": "expected_skip", "reason": skip_reason}

            if self._should_stream_batches(kwargs):
                result = await self._execute_streaming(stop_event=stop_event, **kwargs)
            else:
                result = await super().execute(stop_event=stop_event, **kwargs)
            skip_reason = getattr(self, "_smart_skip_reason", None)
            if (
                isinstance(result, dict)
                and result.get("status") == "no_data"
                and self.update_type == UpdateTypes.SMART
                and skip_reason
                and not getattr(self, "_plan_review_issues", None)
            ):
                return {**result, "status": "expected_no_data", "reason": skip_reason}
            return result
        except asyncio.CancelledError:
            self.logger.warning("任务 %s 被取消。", self.name)
            return self._finalize_stream_failure(
                asyncio.CancelledError("任务被用户取消"), is_resume=False
            )
        except Exception as e:
            self.logger.error(
                "任务执行失败: 类型=%s, 错误=%s",
                type(e).__name__,
                str(e),
                exc_info=True,
            )
            return self._finalize_stream_failure(e, is_resume=False)

    async def _fetch_data(self, stop_event: Optional[asyncio.Event] = None, **kwargs) -> Optional[pd.DataFrame]:
        """
        实现 BaseTask 的数据获取钩子。
        这是数据获取任务的主入口点。
        """
        self.logger.info(f"'{self.name}' - Starting _fetch_data with update_type='{self.update_type}'...")

        try:
            # 首先处理全量更新，因为它最简单
            if self.update_type == UpdateTypes.FULL:
                start_date, end_date = self.default_start_date, datetime.now().strftime("%Y%m%d")
            
            # 手动模式：直接使用传入的日期，这是最优先的
            elif self.update_type == UpdateTypes.MANUAL:
                if not self.start_date or not self.end_date:
                    self.logger.error("手动模式需要提供 start_date 和 end_date。")
                    return None
                start_date, end_date = self.start_date, self.end_date
            
            # 智能增量模式：动态确定日期范围
            elif self.update_type == UpdateTypes.SMART:
                date_range = await self._determine_date_range()
                if not date_range:
                    skip_reason = getattr(self, "_smart_skip_reason", None)
                    if skip_reason:
                        self.logger.info("任务 %s: %s", self.name, skip_reason)
                    else:
                        self.logger.warning(
                            f"任务 {self.name}: 无法确定智能增量更新的日期范围，将跳过执行。"
                        )
                    return None
                start_date, end_date = date_range["start_date"], date_range["end_date"]

            else:
                self.logger.error(f"未知的更新类型: {self.update_type}")
                return None

            # 记录本次执行实际生效的日期范围（供子类在 process_data 中做窗口过滤/增强模式使用）
            self._effective_start_date = start_date
            self._effective_end_date = end_date

            # 确保日期范围有效
            if not start_date or not end_date:
                self.logger.info(f"'{self.name}' - No date range determined. Task finished.")
                return None

            # 将实例属性中的日期更新到 kwargs，以确保传递给 get_batch_list 的是一致的
            if self.start_date:
                kwargs['start_date'] = self.start_date
            if self.end_date:
                kwargs['end_date'] = self.end_date

            # 确保 update_type 被传递给 get_batch_list
            kwargs['update_type'] = self.update_type

            # 将计算出的日期范围和 kwargs 合并，传递给 get_batch_list
            batch_gen_params = {**kwargs, **{"start_date": start_date, "end_date": end_date}}
            from ..tools.calendar import reset_calendar_db_manager, set_calendar_db_manager

            calendar_token = set_calendar_db_manager(getattr(self, "reference_db", self.db))
            try:
                batches = await self.get_batch_list(**batch_gen_params)
            finally:
                reset_calendar_db_manager(calendar_token)
            
            if not batches:
                self.logger.info(f"'{self.name}' - No batches to process. Task finished.")
                return None

            raw_results = await self._execute_batches(batches, stop_event=stop_event)
            if not raw_results:
                self.logger.warning(f"'{self.name}' - No data returned from batches.")
                return None

            self.logger.info(f"'{self.name}' - Aggregating {len(raw_results)} results...")
            combined_df = pd.concat(raw_results, ignore_index=True) if raw_results else pd.DataFrame()

            if combined_df.empty:
                self.logger.info(f"'{self.name}' - Data is empty after combining batches.")
                return None
            
            return combined_df

        except asyncio.CancelledError:
            self.logger.warning(f"'{self.name}' - _fetch_data was cancelled.")
            # Let the main execute loop handle the final status
            raise
        except Exception as e:
            self.logger.error(f"'{self.name}' - _fetch_data failed with an unhandled exception: {e}", exc_info=True)
            # Re-raise the exception to be handled by the main execute loop
            raise

    async def get_latest_date(self) -> Optional[date]:
        """获取当前任务对应表中的最新日期。"""
        if not self.table_name or not self.date_column:
            self.logger.warning(f"'{self.name}' - Task has no table_name or date_column defined. Cannot get latest date.")
            return None
        
        try:
            table_exists = await self.db.table_exists(self.get_full_table_name())
            if not table_exists:
                self.logger.info(f"'{self.name}' - Table '{self.get_full_table_name()}' does not exist. Cannot get latest date.")
                return None
                
            query = f"SELECT MAX({self.date_column}) as latest_date FROM {self.get_full_table_name()}"
            result = await self.db.fetch_one(query)

            if result and result["latest_date"]:
                latest_date = result["latest_date"]
                if isinstance(latest_date, datetime):
                    return latest_date.date()
                elif isinstance(latest_date, date):
                    return latest_date
                # Add more flexible parsing if needed
                return pd.to_datetime(latest_date).date()
            return None
        except Exception as e:
            self.logger.error(f"'{self.name}' - Error getting latest date: {e}", exc_info=True)
            return None 
