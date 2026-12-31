#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
通用数据采集智能增量更新生产脚本
自动执行所有数据采集 (fetch) 任务的智能增量更新

支持数据源：
- Tushare (股票、基金、宏观等金融数据)
- AkShare (股票、宏观等金融数据)
- 其他已注册的数据采集源

使用方法：
python scripts/production/data_updaters/tushare/data_collection_smart_update_production.py --workers 5 --max_retries 3

功能特性：
- 自动发现所有数据采集 (fetch) 任务
- 支持多数据源并行执行，提升更新效率
- 智能跳过不支持智能增量的任务
- 详细的执行日志和状态监控
- 支持重试机制和错误恢复
- 生产级别的数据一致性保证
- 自动识别数据源特性并优化并发策略
"""

import argparse
import asyncio
import hashlib
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Dict, Any, Callable, Optional
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

# 添加项目根目录到 Python 路径
PROJECT_ROOT = Path(__file__).resolve().parents[4]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from alphahome.common.logging_utils import get_logger  # noqa: E402
from alphahome.common.task_system import UnifiedTaskFactory  # noqa: E402
from alphahome.common.constants import UpdateTypes  # noqa: E402
from alphahome.common.config_manager import get_database_url  # noqa: E402
from alphahome.fetchers.tasks import discover_tasks  # noqa: E402
from alphahome.fetchers.sources.excel.input_file import missing_excel_input_reason  # noqa: E402
from alphahome.common.collection_receipt import task_receipt, terminal_receipt_missing, write_receipt  # noqa: E402
from alphahome.common.collection_retry import (  # noqa: E402
    is_transient_collection_error,
    wait_for_collection_retry,
)
from alphahome.common.run_models import target_fingerprint  # noqa: E402
from alphahome.common.tinysoft_schedule import automatic_window, prior_close, uses_tinysoft, SHANGHAI  # noqa: E402

logger = get_logger(__name__)


class DataCollectionProductionUpdater:
    """通用数据采集生产级更新器

    支持多数据源的智能增量更新，包括 Tushare、AkShare 等各种数据采集任务。
    自动识别数据源特性，优化并发控制策略，确保高效稳定的数据更新。
    """

    def __init__(self, max_workers: int = 3, max_retries: int = 3, retry_delay: int = 5, dry_run: bool = False,
                 optional_tasks: Optional[List[str]] = None,
                 task_names: Optional[List[str]] = None,
                 db_manager: Any = None,
                 manage_factory_lifecycle: bool = True,
                 stop_event: Optional[asyncio.Event] = None,
                 progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
                 receipt_dir: Optional[Path] = PROJECT_ROOT / 'logs' / 'collection_runs',
                 trigger_origin: str = "unspecified"):
        if max_retries < 0 or retry_delay < 0:
            raise ValueError('重试次数和等待秒数必须非负')
        self.max_workers = max_workers
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.dry_run = dry_run
        self.optional_tasks = frozenset(optional_tasks or ())
        self.requested_task_names = (
            tuple(dict.fromkeys(task_names)) if task_names is not None else None
        )
        self.batch_outcome = {"status": "not_started"}
        self.db_manager = db_manager
        self.manage_factory_lifecycle = manage_factory_lifecycle
        self.stop_event = stop_event
        self.progress_callback = progress_callback
        if trigger_origin not in {"manual", "scheduled", "unspecified"}:
            raise ValueError("Unknown collection trigger origin")
        if trigger_origin == "scheduled" and (
            not self.requested_task_names or any(
                not isinstance(name, str) or not name.strip() for name in self.requested_task_names
            )
        ):
            raise ValueError("scheduled_collection_requires_named_tasks")
        self.trigger_origin = trigger_origin
        self.receipt_dir = Path(receipt_dir) if receipt_dir is not None else None
        self.receipt_recorded = False
        self.receipt_error = None
        self.run_id = None
        self.receipt_path = None
        self._receipt_started_at = None
        self._receipt_finished_at = None
        self._receipt_task_names = []
        self._receipt_error_type = None
        self._owns_factory = False
        self.last_results: List[Dict[str, Any]] = []
        self.executor = ThreadPoolExecutor(max_workers=max_workers)

        # 数据采集 API 并发限制说明
        self.api_concurrency_note = """
        [INFO] 数据采集 API 并发说明:
        - 不同数据源有不同的并发限制和特性
        - Tushare: 默认20个并发，不同API有不同限制（如daily:80, stock_basic:20）
        - AkShare: 通常无严格并发限制，但建议控制在合理范围内
        - 其他数据源: 根据具体API文档调整并发策略
        - 系统会自动识别数据源并应用合适的并发控制
        - 当前设置: 脚本并发={}, 建议根据数据源特性调整
        """.format(max_workers)

        # 统计信息
        self.stats = {
            'total_tasks': 0,
            'successful_tasks': 0,
            'failed_tasks': 0,
            'skipped_tasks': 0,
            'cancelled_tasks': 0,
            'start_time': None,
            'end_time': None,
            'data_source_stats': {}  # 数据源级别的统计
        }

    async def initialize(self):
        """初始化数据库连接和任务工厂"""
        try:
            discover_tasks()
            if self.dry_run:
                logger.info("干运行只发现任务，不读取数据库配置或建立连接")
                return True
            if self.db_manager is not None:
                logger.info("复用调用方提供的数据库连接")
                return True

            try:
                existing = UnifiedTaskFactory.get_db_manager()
            except RuntimeError:
                existing = None
            if existing is not None:
                self.db_manager = existing
                logger.info("复用已初始化的任务工厂数据库连接")
                return True
            logger.info("正在初始化数据库连接...")

            # 获取数据库连接字符串
            db_url = get_database_url()
            if not db_url:
                raise ValueError("无法获取数据库连接字符串，请检查配置文件")

            await UnifiedTaskFactory.initialize(db_url=db_url)
            self.db_manager = UnifiedTaskFactory.get_db_manager()
            self._owns_factory = True

            logger.info("[SUCCESS] 数据库连接和任务工厂初始化成功")
            return True
        except Exception as e:
            logger.error(f"[ERROR] 初始化失败: {e}")
            return False

    def get_data_source_concurrency_limits(self) -> Dict[str, int]:
        """获取各数据源的并发限制

        Returns:
            Dict[str, int]: 数据源名称到并发限制的映射
        """
        # 数据源并发限制配置
        concurrency_limits = {
            'tushare': 10,  # Tushare 默认并发限制
            'akshare': 20,  # AkShare 通常支持更高并发
            'wind': 5,      # Wind 数据源限制较严
            'jqdata': 10,   # 聚宽数据
            'unknown': 5    # 未知数据源保守设置
        }
        return concurrency_limits

    def get_optimal_workers_for_data_source(self, data_source: str, requested_workers: int) -> int:
        """根据数据源特性获取最优并发数

        Args:
            data_source: 数据源名称
            requested_workers: 请求的并发数

        Returns:
            int: 推荐的并发数
        """
        limits = self.get_data_source_concurrency_limits()
        max_limit = limits.get(data_source.lower(), limits['unknown'])

        # 推荐并发数不超过数据源限制的 60%，留有余量
        recommended = min(requested_workers, int(max_limit * 0.6))
        recommended = max(recommended, 1)  # 至少1个并发

        if recommended != requested_workers:
            logger.info(f"数据源 {data_source} 并发优化: {requested_workers} -> {recommended} (限制: {max_limit})")

        return recommended

    async def get_fetch_tasks(self) -> List[str]:
        """获取所有数据采集 (fetch) 任务"""
        try:
            # 获取所有已注册的任务
            all_tasks = UnifiedTaskFactory.get_all_task_names()

            fetch_tasks = []
            data_source_stats = {}
            data_source_concurrency = {}

            for task_name in all_tasks:
                try:
                    task_info = UnifiedTaskFactory.get_task_info(task_name)
                    task_class = UnifiedTaskFactory._task_registry[task_name]

                    # 筛选条件：task_type 为 fetch
                    if task_info.get('type') == 'fetch':
                        data_source = getattr(task_class, 'data_source', 'unknown')
                        fetch_tasks.append(task_name)

                        # 统计各数据源的任务数量
                        data_source_stats[data_source] = data_source_stats.get(data_source, 0) + 1

                        # 记录数据源并发信息
                        if data_source not in data_source_concurrency:
                            optimal_workers = self.get_optimal_workers_for_data_source(data_source, self.max_workers)
                            data_source_concurrency[data_source] = optimal_workers

                        logger.debug(f"发现 fetch 任务: {task_name} (数据源: {data_source})")

                except Exception as e:
                    raise RuntimeError(f"获取任务信息失败: {task_name}") from e

            # 记录数据源统计信息
            if data_source_stats:
                source_info = ", ".join([f"{source}: {count}个" for source, count in sorted(data_source_stats.items())])
                logger.info(f"[STATS] 数据源分布: {source_info}")

            # 记录数据源并发优化信息
            if data_source_concurrency:
                concurrency_info = ", ".join([f"{source}: {workers}并发" for source, workers in sorted(data_source_concurrency.items())])
                logger.info(f"[CONFIG] 数据源并发配置: {concurrency_info}")

            discovered = set(fetch_tasks)
            if self.requested_task_names is not None:
                unknown = sorted(set(self.requested_task_names) - discovered)
                if unknown:
                    raise ValueError(f"请求了未知或非采集任务: {unknown}")
                fetch_tasks = [
                    name for name in self.requested_task_names if name in discovered
                ]
            else:
                fetch_tasks = sorted(fetch_tasks)

            logger.info(f"[SUCCESS] 发现 {len(fetch_tasks)} 个数据采集 (fetch) 任务")
            return fetch_tasks

        except Exception as e:
            logger.error(f"[ERROR] 获取数据采集任务列表失败: {e}")
            return []

    async def execute_task_with_retry(self, task_name: str) -> Dict[str, Any]:
        """Retry classified failures, using the same task instance to resume a stream."""
        started = time.monotonic()
        task = None
        resume = None
        committed = {"rows": 0, "saved_batches": 0, "processed_batches": 0, "empty_batches": 0}
        result = {}
        permanent_gaps = 0
        pending_batches = 0
        review_items_by_id: Dict[tuple[str, str], Dict[str, str]] = {}
        for attempt in range(1, self.max_retries + 2):
            if self.stop_event and self.stop_event.is_set():
                result = {**result, "status": "cancelled"}
                attempt -= 1
                break
            if self.dry_run:
                result = {"status": "skipped_dry_run"}
                break
            scheduled_tinysoft = self.trigger_origin == "scheduled" and uses_tinysoft(task_name)
            if scheduled_tinysoft:
                now = datetime.now(SHANGHAI)
                if not automatic_window(now):
                    # A deferred required input is not a completed delivery.
                    result = {**result, "status": "partial_success" if committed["rows"] else "error",
                              "error": "scheduled_tinysoft_outside_morning", "retryable": False}
                    break
            logger.info("[%s] 开始执行 (%s/%s)", task_name, attempt, self.max_retries + 1)
            resuming = resume is not None
            escaped = False
            try:
                if resuming:
                    outcome = await resume(stop_event=self.stop_event)
                else:
                    task = await UnifiedTaskFactory.create_task_instance(
                        task_name, update_type=UpdateTypes.SMART,
                        **({"smart_cutoff": prior_close(now)} if scheduled_tinysoft else {}),
                    )
                    reason = missing_excel_input_reason(task)
                    if not reason and not task.supports_incremental_update():
                        reason = getattr(task, "get_incremental_skip_reason", lambda: "不支持智能增量")()
                    if reason:
                        result = {"status": "expected_skip", "reason": reason}
                        break
                    outcome = await task.execute(stop_event=self.stop_event)
                result = outcome if isinstance(outcome, dict) else {
                    "status": "error", "error": "Invalid task result"
                }
            except asyncio.CancelledError:
                escaped = True
                progress = getattr(task, "_stream_committed_progress", None) if task is not None else None
                if isinstance(progress, dict):
                    for key in committed:
                        committed[key] += int(progress.get(key, 0) or 0)
                result = {**result, **committed, "status": "cancelled"}
                break
            except Exception as error:
                escaped = True
                logger.warning("[%s] 尝试失败 (%s)", task_name, type(error).__name__)
                progress = getattr(task, "_stream_committed_progress", None) if task is not None else None
                if isinstance(progress, dict):
                    for key in committed:
                        committed[key] += int(progress.get(key, 0) or 0)
                has_commits = bool(committed["rows"] or committed["saved_batches"])
                result = {
                    "status": "error", "error": type(error).__name__,
                    "retryable": (
                        not resuming
                        and not has_commits
                        and is_transient_collection_error(error)
                    ),
                }
                if has_commits:
                    result.update(committed)
            if resuming and "failed_batches" not in result:
                # A save or finalization error can have an ambiguous commit outcome.
                result["failed_batches"] = pending_batches

            raw_items = result.get("pending_review_items")
            if isinstance(raw_items, list) and raw_items:
                for item in raw_items:
                    if isinstance(item, dict):
                        item_task = str(item.get("task") or task_name)
                        item_key = str(item.get("key") or item.get("message") or "")
                        if item_key:
                            review_items_by_id[(item_task, item_key)] = {
                                "task": item_task,
                                "key": item_key,
                                "message": str(item.get("message") or item_key),
                            }
            else:
                raw_issues = result.get("pending_review_issues")
                if isinstance(raw_issues, list):
                    for msg in raw_issues:
                        msg_text = str(msg)
                        if msg_text:
                            review_items_by_id[(task_name, msg_text)] = {
                                "task": task_name,
                                "key": msg_text,
                                "message": msg_text,
                            }

            if "runtime_failed_batches" in result:
                attempt_runtime_failed = int(result.get("runtime_failed_batches", 0) or 0)
            else:
                attempt_review = int(
                    result.get("pending_review_count", 0)
                    or len(result.get("pending_review_items") or result.get("pending_review_issues") or ())
                )
                attempt_runtime_failed = max(
                    0, int(result.get("failed_batches", 0) or 0) - attempt_review
                )

            pending_batches = int(result.get("retryable_failed_batches", 0) or 0)
            dedup_review_count = len(review_items_by_id)
            if resuming or pending_batches or dedup_review_count:
                permanent_gaps += max(0, attempt_runtime_failed - pending_batches)
                if not escaped:
                    for key in committed:
                        committed[key] += int(result.get(key, 0) or 0)
                result = {**result, **committed}
                if (resuming and result.get("status") == "no_data"
                        and not (permanent_gaps + pending_batches + dedup_review_count)
                        and result.get("validation") is True):
                    result["status"] = "success" if committed["rows"] else "no_data"
                result["runtime_failed_batches"] = permanent_gaps + pending_batches
                result["failed_batches"] = permanent_gaps + pending_batches + dedup_review_count
                if dedup_review_count:
                    result["pending_review_items"] = list(review_items_by_id.values())
                    result["pending_review_issues"] = [
                        item["message"] for item in review_items_by_id.values()
                    ]
                    result["pending_review_count"] = dedup_review_count
                    result["error"] = result.get("error") or "; ".join(
                        result["pending_review_issues"]
                    )
                if result["failed_batches"] and result.get("status") != "cancelled":
                    if committed["rows"]:
                        result["status"] = "partial_success"
                    elif permanent_gaps == 0 and pending_batches == 0 and dedup_review_count > 0:
                        result["status"] = "needs_review"
                    else:
                        result["status"] = "error"

            resume = (
                getattr(task, "resume_failed_stream_batches", None)
                if pending_batches and result.get("status") in {"error", "partial_success"}
                else None
            )
            retry_whole = (
                not resuming and result.get("status") in {"error", "failed"}
                and result.get("retryable") is True and result.get("validation") is not False
                and not any(result.get(key) for key in ("rows", "saved_rows", "committed_rows", "saved_batches"))
                and not result.get("failed_batches")
            )
            if attempt > self.max_retries or not (callable(resume) or retry_whole):
                break
            logger.info("[%s] 等待 %s 秒后重试", task_name, self.retry_delay)
            if not await wait_for_collection_retry(self.retry_delay, self.stop_event):
                result = {**result, "status": "cancelled"}
                break
        return {
            "task_name": task_name, "status": result.get("status", "error"),
            "result": result, "execution_time": time.monotonic() - started, "attempts": attempt,
        }

    async def execute_tasks_parallel(self, task_names: List[str]) -> List[Dict[str, Any]]:
        from alphahome.fetchers.tasks.fund.adaptive_fund_pages import fund_page_collection_scope

        with fund_page_collection_scope():
            return await self._execute_tasks_in_source_scope(task_names)

    async def _execute_tasks_in_source_scope(self, task_names: List[str]) -> List[Dict[str, Any]]:
        """并行执行多个任务，支持按数据源动态并发控制"""
        logger.info(f"[EXEC] 开始并行执行 {len(task_names)} 个任务 (最大并发: {self.max_workers})")

        # 按数据源分组任务
        tasks_by_source = {}
        for task_name in task_names:
            try:
                task_class = UnifiedTaskFactory._task_registry[task_name]
                data_source = getattr(task_class, 'data_source', 'unknown')

                if data_source not in tasks_by_source:
                    tasks_by_source[data_source] = []
                tasks_by_source[data_source].append(task_name)
            except Exception as e:
                logger.warning(f"无法获取任务 {task_name} 的数据源信息: {e}")
                # 归类为未知数据源
                if 'unknown' not in tasks_by_source:
                    tasks_by_source['unknown'] = []
                tasks_by_source['unknown'].append(task_name)

        # 为每个数据源创建执行器
        all_results = []

        for data_source, source_tasks in tasks_by_source.items():
            optimal_workers = self.get_optimal_workers_for_data_source(data_source, self.max_workers)
            logger.info(f"[DS_EXEC] 数据源 {data_source}: {len(source_tasks)} 个任务，使用 {optimal_workers} 并发")

            # 为该数据源创建信号量
            semaphore = asyncio.Semaphore(optimal_workers)

            async def execute_with_semaphore(task_name: str):
                async with semaphore:
                    result = await self.execute_task_with_retry(task_name)
                    if self.progress_callback:
                        try:
                            self.progress_callback(dict(result))
                        except Exception as callback_error:
                            logger.warning(
                                "任务进度回调失败 %s: %s",
                                task_name,
                                callback_error,
                            )
                    return result

            # 执行该数据源的所有任务
            tasks = []
            for task_name in source_tasks:
                task = asyncio.create_task(execute_with_semaphore(task_name))
                tasks.append(task)

            # 等待该数据源的任务完成
            source_results = await asyncio.gather(*tasks, return_exceptions=True)

            # 处理结果
            for i, result in enumerate(source_results):
                if isinstance(result, BaseException):
                    task_name = source_tasks[i]
                    cancelled = isinstance(result, asyncio.CancelledError)
                    if not cancelled and not isinstance(result, Exception):
                        raise result
                    logger.warning("[%s] 任务结束 (%s)", task_name, type(result).__name__)
                    all_results.append({
                        'task_name': task_name,
                        'status': 'cancelled' if cancelled else 'error',
                        'error': type(result).__name__,
                        'attempts': 1
                    })
                else:
                    all_results.append(result)

        return all_results

    def print_execution_summary(self, results: List[Dict[str, Any]]):
        """打印执行摘要"""
        total_time = self.stats['end_time'] - self.stats['start_time']
        total_time_minutes = total_time.total_seconds() / 60

        print("\n" + "="*80)
        print("[SUMMARY] 数据采集智能增量更新执行摘要")
        print("="*80)
        print(f"执行时间: {self.stats['start_time'].strftime('%Y-%m-%d %H:%M:%S')} - {self.stats['end_time'].strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"总耗时: {total_time_minutes:.2f} 分钟")
        print(f"总任务数: {self.stats['total_tasks']}")
        print(f"[SUCCESS] 成功任务: {self.stats['successful_tasks']}")
        print(f"[FAILED] 失败任务: {self.stats['failed_tasks']}")
        print(f"[SKIPPED] 跳过任务: {self.stats['skipped_tasks']}")
        print(f"[CANCELLED] 已停止任务: {self.stats['cancelled_tasks']}")
        print(f"[ERROR] 异常任务: {sum(1 for r in results if r.get('status') == 'error' and isinstance(r, dict))}")
        print(f"[PARTIAL] 部分成功: {sum(1 for r in results if r.get('status') == 'partial_success' and isinstance(r, dict))}")
        print(f"成功率: {(self.stats['successful_tasks'] / max(self.stats['total_tasks'], 1) * 100):.2f}%")
        if self.stats['successful_tasks'] > 0:
            avg_time_per_task = sum(r.get('execution_time', 0) for r in results if r.get('execution_time')) / self.stats['successful_tasks']
            print(f"平均任务耗时: {avg_time_per_task:.2f}秒")
        print()

        # 显示数据源级别统计
        if self.stats['data_source_stats']:
            print("[PERFORMANCE] 数据源性能统计:")
            for data_source, ds_stats in sorted(self.stats['data_source_stats'].items()):
                success_rate = (ds_stats['success'] / max(ds_stats['total'], 1) * 100)
                print(f"   {data_source}: {ds_stats['total']}任务, 成功率{success_rate:.1f}%, 平均耗时{ds_stats['avg_time']:.2f}秒")
            print()

        # 显示失败的任务详情
        failed_tasks = [r for r in results if isinstance(r, dict) and r.get('status') in ['failed', 'error']]
        if failed_tasks:
            print("[FAILED_DETAILS] 失败任务详情:")
            for task in failed_tasks:
                error_msg = task.get('error', '未知错误')
                status = task.get('status', 'unknown')
                print(f"   - {task['task_name']} ({status}): {error_msg}")
            print()

        # 显示部分成功的任务详情
        partial_success_tasks = [r for r in results if isinstance(r, dict) and r.get('status') == 'partial_success']
        if partial_success_tasks:
            print("[PARTIAL_DETAILS] 部分成功任务详情:")
            for task in partial_success_tasks:
                result = task.get('result', {})
                validation_details = result.get('validation_details', {})
                failed_count = len(validation_details.get('failed_validations', {}))
                print(f"   - {task['task_name']}: {failed_count}个验证规则失败")
            print()

        # 显示跳过的任务详情
        skipped_tasks = [
            r for r in results
            if isinstance(r, dict) and r.get('status') in {'skipped', 'expected_skip'}
        ]
        if skipped_tasks:
            print("[SKIPPED_DETAILS] 跳过任务详情:")
            for task in skipped_tasks:
                print(f"   - {task['task_name']}: {task.get('message', '不支持智能增量')}")
            print()

        print("[SUGGESTIONS] 建议:")
        if self.stats['failed_tasks'] > 0:
            print("   - 检查失败任务的网络连接或 API 权限")
            print("   - 查看详细日志了解具体错误原因")
        if self.dry_run and self.stats['failed_tasks'] == 0:
            print("   - 干运行完成，任务发现和调度链路正常")
        elif self.batch_outcome.get('blocking_tasks'):
            print(f"   - 必需输入未全部成功: {', '.join(self.batch_outcome['blocking_tasks'])}")
        elif self.batch_outcome.get('optional_failures'):
            print(f"   - 可选任务未成功: {', '.join(self.batch_outcome['optional_failures'])}")
        else:
            print("   - 本批必需任务执行成功；数据新鲜度由下游 readiness 检查确认")

    def evaluate_batch(self, task_names, results):
        """Every selected task is required unless explicitly declared optional."""
        expected = set(task_names)
        unknown_optional = self.optional_tasks - expected
        if unknown_optional:
            raise ValueError(f"未知可选任务: {sorted(unknown_optional)}")
        by_name = {}
        for result in results:
            if not isinstance(result, dict) or result.get('task_name') not in expected:
                raise ValueError("任务结果格式错误或包含未选择的任务")
            name = result['task_name']
            if name in by_name:
                raise ValueError(f"任务返回重复结果: {name}")
            by_name[name] = result
        failures = set(expected - set(by_name))
        accepted = {'skipped_dry_run'} if self.dry_run else {
            'success',
            'expected_no_data',
            'expected_skip',
        }
        for name, result in by_name.items():
            payload = result.get('result') if isinstance(result.get('result'), dict) else result
            has_errors = payload.get("validation") is False or any(
                payload.get(key) for key in ("error", "error_records", "failed_batches", "errors")
            )
            if result.get('status') not in accepted or has_errors:
                failures.add(name)
            elif result.get('status') == 'expected_no_data' and not payload.get('reason'):
                failures.add(name)
            elif result.get('status') == 'expected_skip' and not payload.get('reason'):
                failures.add(name)
        # Missing results are a protocol failure even for optional tasks.
        blocking = (failures - self.optional_tasks) | (expected - set(by_name))
        self.batch_outcome = {
            'status': 'failed' if blocking else ('dry_run' if self.dry_run else (
                'completed_with_optional_failures' if failures else 'success')),
            'required_tasks': sorted(expected - self.optional_tasks),
            'blocking_tasks': sorted(blocking),
            'optional_failures': sorted(failures & self.optional_tasks),
        }
        return not blocking

    def _record_receipt(self, *, terminal: bool, collection_success: bool = False):
        if self.receipt_dir is None:
            return
        target = None
        connection_string = getattr(self.db_manager, "connection_string", None)
        if isinstance(connection_string, str) and not self.dry_run:
            try:
                target = target_fingerprint(connection_string)
            except ValueError:
                pass
        record = {
            "contract_version": "collection_receipt_v1",
            "run_id": self.run_id,
            "trigger_origin": self.trigger_origin,
            "trigger_origin_verified": False,
            "started_at": self._receipt_started_at,
            "finished_at": self._receipt_finished_at if terminal else None,
            "terminal": terminal,
            "dry_run": self.dry_run,
            "collection_success": bool(terminal and collection_success and not self.dry_run),
            "exit_code": (0 if collection_success else 1) if terminal else None,
            "target_fingerprint": target,
            "entrypoint_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "requested_tasks": list(self.requested_task_names) if self.requested_task_names is not None else None,
            "selected_tasks": list(self._receipt_task_names),
            "max_workers": self.max_workers,
            "max_retries": self.max_retries,
            "retry_delay": self.retry_delay,
            "batch_outcome": self.batch_outcome,
            "results": [task_receipt(result) for result in self.last_results if isinstance(result, dict)],
            "error_type": self._receipt_error_type,
            "source_consumption": "unverified",
            "system_first_receipt_verified": False,
        }
        try:
            write_receipt(self.receipt_path, record)
            self.receipt_recorded = terminal
            self.receipt_error = None
        except Exception as error:
            # Receipt failure must never stop or roll back source collection.
            self.receipt_recorded = False
            self.receipt_error = type(error).__name__
            logger.warning("Collection receipt could not be persisted (%s)", self.receipt_error)

    async def run_production_update(self) -> bool:
        """运行生产级更新"""
        self.stats['start_time'] = datetime.now()
        self.run_id = str(uuid4())
        self.receipt_path = self.receipt_dir / (self.run_id + ".json") if self.receipt_dir is not None else None
        self._receipt_started_at = datetime.now(timezone.utc).isoformat()
        self._receipt_finished_at = None
        self.last_results = []
        self._receipt_task_names = []
        self._receipt_error_type = None
        self.batch_outcome = {"status": "running"}
        batch_success = False
        self._record_receipt(terminal=False)

        try:
            # 初始化
            if not await self.initialize():
                return False

            # 获取所有数据采集任务列表
            fetch_tasks = await self.get_fetch_tasks()
            self._receipt_task_names = list(fetch_tasks)
            if not fetch_tasks:
                logger.error("[ERROR] 未发现任何数据采集任务")
                return False

            self.stats['total_tasks'] = len(fetch_tasks)
            if self.optional_tasks - set(fetch_tasks):
                raise ValueError(f"未知可选任务: {sorted(self.optional_tasks - set(fetch_tasks))}")

            # 执行任务
            logger.info("[PRODUCTION] 开始生产级数据采集更新...")
            results = await self.execute_tasks_parallel(fetch_tasks)
            self.last_results = list(results)
            batch_success = self.evaluate_batch(fetch_tasks, results)
            if not self.dry_run and not (self.stop_event and self.stop_event.is_set()):
                from alphahome.common.financial_quality import SOURCE_TASKS, TASKS, check_recent_statements
                failed_inputs = set(self.batch_outcome["blocking_tasks"]) | set(
                    self.batch_outcome["optional_failures"]
                )
                confirmed = len(results) == len(fetch_tasks) and all(
                    task.get("status") != "cancelled"
                    and (task["result"] if isinstance(task.get("result"), dict) else task).get("commit_state")
                    != "ambiguous"
                    for task in results
                )
                # The benchmark is required for comparison and verified late
                # versions, not for the Tushare-only weekly period check.
                comparison_failures = sorted(TASKS & failed_inputs)
                if comparison_failures:
                    for key in ("financial_quality", "financial_late_replay"):
                        self.batch_outcome[key] = {
                            "status": "blocked", "blocked_by": comparison_failures,
                        }
                elif confirmed and TASKS.intersection(fetch_tasks):
                    # A vendor discrepancy calls for review. Keep the write
                    # receipt and the independent validation outcome distinct.
                    try:
                        quality = await check_recent_statements(self.db_manager)
                    except Exception as exc:
                        quality = {"status": "unavailable", "error_type": type(exc).__name__}
                    if (TASKS.issubset(fetch_tasks)
                            and (batch_success or all(task.get("status") == "success"
                                                      for task in results if task["task_name"] in TASKS))
                            and quality.get("revision_requests")
                            and not (self.stop_event and self.stop_event.is_set())):
                        from alphahome.common.financial_late import recover_recent
                        try:
                            recovery = await recover_recent(
                                self.db_manager, quality["revision_requests"], UnifiedTaskFactory,
                                datetime.strptime(quality["end"], "%Y-%m-%d").date(), self.stop_event,
                            )
                            self.batch_outcome["financial_late_replay"] = recovery
                            if recovery["counts"].get("inserted"):
                                quality = await check_recent_statements(self.db_manager)
                        except Exception as exc:
                            self.batch_outcome.setdefault("financial_late_replay", {}).update(
                                status="review", error_type=type(exc).__name__
                            )
                            logger.warning("财务更正复核未完成，保留待核清单 %s", type(exc).__name__)
                    self.batch_outcome["financial_quality"] = quality
                    if quality["status"] != "matched":
                        logger.warning("财务三表对照需复核 %s，待核版本 %s",
                                       quality.get("counts", quality["status"]),
                                       len(quality.get("revision_requests", [])))
                today = datetime.now().date()
                if (today.weekday() == 4 and self.trigger_origin != "manual"
                        and confirmed and not (SOURCE_TASKS & failed_inputs)
                        and SOURCE_TASKS.issubset(fetch_tasks) and self.receipt_dir is not None
                        and not (self.stop_event and self.stop_event.is_set())):
                    from alphahome.common.financial_period_audit import weekly_review
                    evidence = self.receipt_dir / "financial" / f"{self.run_id}.json"
                    try:
                        review = await asyncio.wait_for(
                            weekly_review(self.db_manager, today, evidence), timeout=300
                        )
                    except Exception as exc:
                        review = {"status": "unavailable", "error_type": type(exc).__name__}
                    self.batch_outcome["financial_period_review"] = review
                    if review["status"] != "matched":
                        logger.warning("财务报告期复查 %s", review)

            # 统计结果
            for result in results:
                status = result.get('status', 'unknown')
                task_name = result.get('task_name', 'unknown')

                # 更新全局统计
                if status in ['success', 'expected_no_data']:
                    self.stats['successful_tasks'] += 1
                elif status in ['failed', 'error', 'partial_success', 'completed_with_warnings', 'needs_review']:
                    self.stats['failed_tasks'] += 1
                elif status in ['skipped', 'expected_skip', 'skipped_dry_run']:
                    self.stats['skipped_tasks'] += 1
                elif status == 'cancelled':
                    self.stats['cancelled_tasks'] += 1
                else:
                    # 处理其他未知状态
                    logger.warning(f"未知任务状态: {status} for task {task_name}")
                    self.stats['failed_tasks'] += 1  # 归类为失败

                # 更新数据源级别统计
                try:
                    task_class = UnifiedTaskFactory._task_registry[task_name]
                    data_source = getattr(task_class, 'data_source', 'unknown')

                    if data_source not in self.stats['data_source_stats']:
                        self.stats['data_source_stats'][data_source] = {
                            'total': 0, 'success': 0, 'failed': 0, 'skipped': 0,
                            'cancelled': 0,
                            'total_time': 0.0, 'avg_time': 0.0
                        }

                    ds_stats = self.stats['data_source_stats'][data_source]
                    ds_stats['total'] += 1

                    if status in ['success', 'expected_no_data']:
                        ds_stats['success'] += 1
                    elif status in ['failed', 'error', 'partial_success', 'completed_with_warnings', 'needs_review']:
                        ds_stats['failed'] += 1
                    elif status in ['skipped', 'expected_skip', 'skipped_dry_run']:
                        ds_stats['skipped'] += 1
                    elif status == 'cancelled':
                        ds_stats['cancelled'] += 1

                    # 记录执行时间
                    exec_time = result.get('execution_time', 0.0)
                    ds_stats['total_time'] += exec_time
                    if ds_stats['success'] > 0:
                        ds_stats['avg_time'] = ds_stats['total_time'] / ds_stats['success']

                except Exception as e:
                    logger.debug(f"更新数据源统计失败 {task_name}: {e}")
                    continue

            # 打印摘要
            self.stats['end_time'] = datetime.now()
            self.print_execution_summary(results)

        except asyncio.CancelledError:
            batch_success = False
            self.batch_outcome = {"status": "cancelled"}
            self._receipt_error_type = "CancelledError"
            raise
        except Exception as e:
            batch_success = False
            self._receipt_error_type = type(e).__name__
            logger.error(f"[ERROR] 生产级更新执行失败: {e}")
            return False
        finally:
            try:
                if self.executor:
                    self.executor.shutdown(wait=True)
                if self.db_manager and self.manage_factory_lifecycle and self._owns_factory:
                    if self.db_manager is UnifiedTaskFactory._db_manager:
                        await UnifiedTaskFactory.shutdown()
                    else:
                        await self.db_manager.close()
            except Exception as error:
                batch_success = False
                self.batch_outcome = {"status": "failed", "reason_code": "cleanup_failed"}
                self._receipt_error_type = type(error).__name__
                logger.warning("Collection cleanup failed (%s)", type(error).__name__)
            if self.batch_outcome.get("status") == "running":
                self.batch_outcome = {"status": "failed"}
            self._receipt_finished_at = datetime.now(timezone.utc).isoformat()
            self._record_receipt(terminal=True, collection_success=batch_success)
        return batch_success


async def main():
    """主函数"""
    parser = argparse.ArgumentParser(description='通用数据采集智能增量更新生产脚本')
    parser.add_argument('--workers', type=int, default=3,
                       help='最大并发工作进程数 (默认: 3)')
    parser.add_argument('--max_retries', type=int, default=3,
                       help='单个任务最大重试次数 (默认: 3)')
    parser.add_argument('--retry_delay', type=int, default=5,
                       help='重试间隔秒数 (默认: 5)')
    parser.add_argument('--log_level', choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
                       default='INFO', help='日志级别 (默认: INFO)')
    parser.add_argument('--dry-run', action='store_true',
                       help='启用干运行模式，只显示将要执行的任务，不实际执行')
    parser.add_argument('--optional-task', action='append', default=[],
                       help='明确声明可选任务，可重复；未列出的任务全部必需')
    parser.add_argument('--task', action='append', default=None,
                       help='仅运行指定采集任务，可重复；默认运行全部已注册采集任务')
    parser.add_argument('--trigger-origin', choices=['manual', 'scheduled', 'unspecified'],
                       default='unspecified', help='调用方声明的触发来源；不据此认证自然调度')
    parser.add_argument('--receipt-dir', type=Path, default=PROJECT_ROOT / 'logs' / 'collection_runs',
                       help='原子保存运行回执的目录；不包含凭据或原始 API 返回')

    args = parser.parse_args()

    # 设置日志级别
    logging.getLogger().setLevel(getattr(logging, args.log_level))

    print("[START] 通用数据采集智能增量更新生产脚本")
    print("=" * 60)
    print(f"并发进程数: {args.workers}")
    print(f"最大重试次数: {args.max_retries}")
    print(f"重试间隔: {args.retry_delay}秒")
    print(f"日志级别: {args.log_level}")
    print(f"干运行模式: {'是' if args.dry_run else '否'}")
    print(f"启动时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()

    # 显示数据采集 API 并发限制说明
    updater = DataCollectionProductionUpdater(
        max_workers=args.workers,
        max_retries=args.max_retries,
        retry_delay=args.retry_delay,
        dry_run=args.dry_run,
        optional_tasks=args.optional_task,
        task_names=args.task,
        trigger_origin=args.trigger_origin,
        receipt_dir=args.receipt_dir,
    )
    print(updater.api_concurrency_note)
    print()

    # 创建更新器并执行
    # 重用之前创建的updater实例，确保参数一致
    # updater 已经在前面创建过了，这里直接使用

    success = await updater.run_production_update()

    # 返回退出码
    if terminal_receipt_missing(updater):
        logger.error("Collection completed without a terminal receipt; operational acceptance is unverified")
        success = False
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    asyncio.run(main())
