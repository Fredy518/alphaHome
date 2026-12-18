"""AlphaHome 内部的 ETF 候选池月度维护入口。

本模块只负责编排候选池自身的月度资格、只读计划和原子执行。原始数据采集
与 ETF 产品事实刷新由 AlphaHome 的更新域先行完成；候选池执行时重新生成
计划并验证事实新鲜度，任何门禁失败都不会写入新快照。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any, Callable

import psycopg2

from alphahome.curation.candidate_llm_config import (
    get_glms_api_key,
    resolve_candidate_llm_config,
)
from alphahome.curation.deepseek_candidate_client import CandidateLLMClient
from alphahome.curation.codex_candidate_review import CodexFileReview, decision_path, export_packet
from alphahome.curation.etf_candidate_ai_automation import (
    CandidateAutomationError,
    build_candidate_automation_plan,
    execute_candidate_automation,
    get_existing_month_result,
    SCREENING_SCOPES,
)


MONTHLY_TASK_NAME = "etf_candidate_ai_monthly"
DEFAULT_NOT_BEFORE_DAY = 5
DEFAULT_BATCH_SIZE = 12
DEFAULT_MAX_NEW_PRODUCTS = 50
DEFAULT_FULL_MAX_NEW_PRODUCTS = 3000


def _validate_not_before_day(value: int) -> None:
    if not 1 <= value <= 28:
        raise ValueError("not_before_day must be between 1 and 28")


def _base_result(
    *,
    run_date: date,
    not_before_day: int,
    model_requested: str,
    llm_config: dict[str, str],
) -> dict[str, Any]:
    return {
        "task_name": MONTHLY_TASK_NAME,
        "run_date": run_date.isoformat(),
        "run_month": run_date.replace(day=1).isoformat(),
        "not_before_day": not_before_day,
        "model_requested": model_requested,
        "llm_config": llm_config,
        "capital_authority": False,
        "order_authority": False,
    }


def build_candidate_monthly_maintenance_plan(
    database_url: str,
    *,
    run_date: date,
    model_requested: str | None = None,
    not_before_day: int = DEFAULT_NOT_BEFORE_DAY,
    reconfirm_all: bool = False,
    max_new_products: int = DEFAULT_MAX_NEW_PRODUCTS,
    screening_scope: str = "incremental",
    include_plan_payload: bool = False,
    new_product_batch_limit: int = 1,
    review_provider: str = "codex",
    review_dir: str | Path | None = None,
) -> dict[str, Any]:
    """生成供 GUI/CLI 展示的只读月度计划，不刷新数据、不调用模型。"""

    _validate_not_before_day(not_before_day)
    if screening_scope not in SCREENING_SCOPES:
        raise ValueError(f"screening_scope must be one of {SCREENING_SCOPES}")
    config = resolve_candidate_llm_config(model=model_requested, provider=review_provider)
    model = config.model
    api_key_available = bool(get_glms_api_key()) if review_provider == "glms" else None
    base = _base_result(
        run_date=run_date,
        not_before_day=not_before_day,
        model_requested=model,
        llm_config=config.audit(),
    )
    base["screening_scope"] = screening_scope
    if screening_scope == "incremental" and run_date.day < not_before_day:
        return {
            **base,
            "status": "deferred_before_monthly_window",
            "executable_now": False,
            "api_key_available": api_key_available,
        }

    connection = psycopg2.connect(database_url)
    try:
        existing = (
            get_existing_month_result(connection, base["run_month"])
            if screening_scope == "incremental"
            else get_existing_month_result(
                connection, base["run_month"], screening_scope
            )
        )
        connection.rollback()
        if existing is not None:
            return {
                **base,
                **existing,
                "executable_now": False,
                "api_key_available": api_key_available,
            }

        plan = build_candidate_automation_plan(
            connection,
            model_requested=model,
            llm_base_url=config.base_url,
            run_date=run_date,
            reconfirm_all=reconfirm_all,
            max_new_products=max_new_products,
            screening_scope=screening_scope,
            new_product_batch_limit=new_product_batch_limit,
            review_provider=review_provider,
        )
        connection.rollback()
        summary = plan.summary()
        path = decision_path(summary["plan_hash"], review_dir)
        waiting = review_provider == "codex" and bool(plan.target_items) and not path.is_file()
        missing_api_key = bool(plan.target_items) and api_key_available is False
        if missing_api_key:
            status = "blocked_missing_api_key"
        elif plan.executable and waiting:
            status = "awaiting_codex_review"
        elif plan.executable:
            status = "ready"
        else:
            # GUI 的上游采集与 Features 尚未运行时，当前事实可能暂时陈旧。
            # 保留为可调度状态，实际执行会在上游完成后重新生成并验证计划。
            status = "ready_after_upstream_refresh"
        return {
            **base,
            **summary,
            **({"plan_payload": plan.plan_payload} if include_plan_payload else {}),
            "status": status,
            "executable_now": plan.executable and not missing_api_key and not waiting,
            **({"decision_path": str(path)} if review_provider == "codex" else {}),
            "api_key_available": api_key_available,
        }
    finally:
        connection.close()


def execute_candidate_monthly_maintenance(
    database_url: str,
    *,
    run_date: date,
    model_requested: str | None = None,
    not_before_day: int = DEFAULT_NOT_BEFORE_DAY,
    reconfirm_all: bool = False,
    max_new_products: int = DEFAULT_MAX_NEW_PRODUCTS,
    batch_size: int = DEFAULT_BATCH_SIZE,
    expected_plan_hash: str | None = None,
    screening_scope: str = "incremental",
    checkpoint_dir: str | Path | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    max_workers: int = 1,
    new_product_batch_limit: int = 1,
    review_provider: str = "codex",
    review_dir: str | Path | None = None,
) -> dict[str, Any]:
    """在上游完成后执行维护；月度增量和显式全量各自每月最多成功一次。"""

    _validate_not_before_day(not_before_day)
    if screening_scope not in SCREENING_SCOPES:
        raise ValueError(f"screening_scope must be one of {SCREENING_SCOPES}")
    config = resolve_candidate_llm_config(model=model_requested, provider=review_provider)
    model = config.model
    base = _base_result(
        run_date=run_date,
        not_before_day=not_before_day,
        model_requested=model,
        llm_config=config.audit(),
    )
    base["screening_scope"] = screening_scope
    if screening_scope == "incremental" and run_date.day < not_before_day:
        return {
            **base,
            "status": "deferred_before_monthly_window",
        }

    connection = psycopg2.connect(database_url)
    try:
        existing = (
            get_existing_month_result(connection, base["run_month"])
            if screening_scope == "incremental"
            else get_existing_month_result(
                connection, base["run_month"], screening_scope
            )
        )
        connection.rollback()
        if existing is not None:
            return {**base, **existing}

        plan = build_candidate_automation_plan(
            connection,
            model_requested=model,
            llm_base_url=config.base_url,
            run_date=run_date,
            reconfirm_all=reconfirm_all,
            max_new_products=max_new_products,
            screening_scope=screening_scope,
            new_product_batch_limit=new_product_batch_limit,
            review_provider=review_provider,
        )
        connection.rollback()
        if not plan.executable:
            raise CandidateAutomationError(
                "ETF candidate monthly guards failed after upstream refresh: "
                + str(plan.plan_payload["guards"])
            )
        if expected_plan_hash is not None and expected_plan_hash != plan.plan_hash:
            raise CandidateAutomationError(
                "expected plan hash does not match current read-only plan"
            )

        client = None
        if plan.target_items and review_provider == "codex":
            path = decision_path(plan.plan_hash, review_dir)
            export_packet(plan, path)
            if not path.is_file():
                return {
                    **base, **plan.summary(), "status": "awaiting_codex_review",
                    "packet_path": str(path.with_name("packet.json")), "decision_path": str(path),
                }
            client = CodexFileReview(path, plan)
        elif plan.target_items:
            client = CandidateLLMClient(
                model=model,
                base_url=config.base_url,
                max_retries=6 if screening_scope == "full" else 3,
            )
        result = execute_candidate_automation(
            connection,
            plan,
            client=client,
            expected_plan_hash=plan.plan_hash,
            batch_size=batch_size,
            checkpoint_dir=checkpoint_dir if review_provider == "glms" else None,
            progress_callback=progress_callback,
            max_workers=max_workers,
        )
        result.update(
            {
                "task_name": MONTHLY_TASK_NAME,
                "current_candidate_count": plan.plan_payload["current_candidate_count"],
                "new_product_count": plan.plan_payload["new_product_count"],
                "llm_target_count": plan.plan_payload["llm_target_count"],
                "capital_authority": False,
                "order_authority": False,
            }
        )
        return result
    finally:
        connection.close()


__all__ = [
    "DEFAULT_BATCH_SIZE",
    "DEFAULT_MAX_NEW_PRODUCTS",
    "DEFAULT_NOT_BEFORE_DAY",
    "MONTHLY_TASK_NAME",
    "build_candidate_monthly_maintenance_plan",
    "execute_candidate_monthly_maintenance",
]
