from datetime import date
import json
from types import SimpleNamespace

import pytest

from alphahome.curation import candidate_llm_config
from alphahome.curation.codex_candidate_review import CONTRACT, CodexFileReview
from alphahome.curation.deepseek_candidate_client import DeepSeekCandidateError
from alphahome.curation import etf_candidate_monthly_maintenance as service


class FakeConnection:
    def __init__(self):
        self.rollback_count = 0
        self.closed = False

    def rollback(self):
        self.rollback_count += 1

    def close(self):
        self.closed = True


def test_default_daily_exports_then_consumes_review_without_credentials(monkeypatch, tmp_path):
    plan_hash = "a" * 64
    items = [{"fund_code": "159902.SZ", "kind": "new"}]
    payload = {"target_items": items, "taxonomy": {}, "current_candidate_count": 2,
               "new_product_count": 1, "llm_target_count": 1}
    plan = SimpleNamespace(plan_hash=plan_hash, plan_payload=payload, target_items=items,
                           taxonomy={}, executable=True, summary=lambda: {"plan_hash": plan_hash})
    def no_network(*args, **kwargs):
        pytest.fail("local file review must not access GLMS")
    monkeypatch.setattr(service, "get_glms_api_key", no_network)
    monkeypatch.setattr(service, "CandidateLLMClient", no_network)
    monkeypatch.setattr(service.psycopg2, "connect", lambda *_: FakeConnection())
    monkeypatch.setattr(service, "get_existing_month_result", lambda *_: None)
    monkeypatch.setattr(service, "build_candidate_automation_plan", lambda *a, **kw: plan)
    def publish(_connection, _plan, **kwargs):
        result = kwargs["client"].confirm_batch(items=items, taxonomy={})
        assert result.actual_model == "codex-session" and result.response_id.startswith("codex-file:")
        assert result.total_tokens is None and kwargs["checkpoint_dir"] is None
        return {"status": "succeeded"}
    monkeypatch.setattr(service, "execute_candidate_automation", publish)
    options = dict(run_date=date(2026, 12, 9), review_dir=tmp_path)
    assert service.build_candidate_monthly_maintenance_plan("db", **options)["status"] == "awaiting_codex_review"
    waiting = service.execute_candidate_monthly_maintenance("db", **options)
    assert waiting["status"] == "awaiting_codex_review"
    folder = tmp_path / plan_hash
    assert json.loads((folder/"packet.json").read_text(encoding="utf8"))["plan"] == payload
    path = folder/"decisions.json"
    doc = dict(contract=CONTRACT, reviewer="codex", plan_hash="old", decisions=[])
    path.write_text(json.dumps(doc))
    with pytest.raises(ValueError, match="frozen plan"):
        CodexFileReview(path, plan)
    doc["plan_hash"] = plan_hash
    path.write_text(json.dumps(doc))
    with pytest.raises(DeepSeekCandidateError, match="omitted"):
        service.execute_candidate_monthly_maintenance("db", **options)
    decision = dict(fund_code="159902.SZ", action="EXCLUDE_NEW", include_in_candidate_pool=False,
                    confidence=.9, classification_patch={}, decision_summary="duplicate",
                    evidence=["comparison"], uncertainty=[], requires_human_review=False)
    doc["decisions"] = [decision, decision]
    path.write_text(json.dumps(doc))
    with pytest.raises(DeepSeekCandidateError, match="duplicate"):
        CodexFileReview(path, plan)
    doc["decisions"] = [decision]
    path.write_text(json.dumps(doc))
    assert service.execute_candidate_monthly_maintenance("db", **options)["status"] == "succeeded"


def test_plan_before_monthly_window_does_not_connect(monkeypatch):
    monkeypatch.setattr(
        service.psycopg2,
        "connect",
        lambda *_args: (_ for _ in ()).throw(AssertionError("must not connect")),
    )

    result = service.build_candidate_monthly_maintenance_plan(
        "postgresql://unused",
        run_date=date(2026, 10, 4),
    )

    assert result["status"] == "deferred_before_monthly_window"
    assert result["executable_now"] is False


def test_plan_stops_before_rebuild_when_month_already_succeeded(monkeypatch):
    connection = FakeConnection()
    monkeypatch.setattr(service.psycopg2, "connect", lambda *_args: connection)
    monkeypatch.setattr(
        service,
        "get_existing_month_result",
        lambda *_args: {
            "status": "skipped_already_succeeded",
            "ai_run_id": "etf_ai_202610_done",
            "model_requested": "deepseek-flash",
            "llm_config": None,
        },
    )
    monkeypatch.setattr(
        service,
        "build_candidate_automation_plan",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("must not rebuild")
        ),
    )

    result = service.build_candidate_monthly_maintenance_plan(
        "postgresql://unit-test",
        run_date=date(2026, 10, 15),
    )

    assert result["status"] == "skipped_already_succeeded"
    assert result["ai_run_id"] == "etf_ai_202610_done"
    assert result["model_requested"] == "deepseek-flash"
    assert result["llm_config"] is None
    assert connection.closed is True


def test_plan_blocks_only_when_llm_targets_need_missing_key(monkeypatch):
    connection = FakeConnection()
    plan = SimpleNamespace(
        target_items=[{"fund_code": "510300.SH"}],
        executable=True,
        summary=lambda: {
            "status": "planned",
            "plan_hash": "a" * 64,
            "llm_target_count": 1,
            "new_product_count": 0,
            "guards": {},
        },
    )
    monkeypatch.setattr(service, "get_glms_api_key", lambda: None)
    monkeypatch.setattr(service.psycopg2, "connect", lambda *_args: connection)
    monkeypatch.setattr(service, "get_existing_month_result", lambda *_args: None)
    monkeypatch.setattr(
        service,
        "build_candidate_automation_plan",
        lambda *_args, **_kwargs: plan,
    )

    result = service.build_candidate_monthly_maintenance_plan(
        "postgresql://unit-test",
        run_date=date(2026, 10, 15),
        review_provider="glms",
    )

    assert result["status"] == "blocked_missing_api_key"
    assert result["api_key_available"] is False
    assert result["executable_now"] is False


def test_execute_without_llm_targets_uses_frozen_internal_plan(monkeypatch):
    connection = FakeConnection()
    plan = SimpleNamespace(
        plan_hash="b" * 64,
        target_items=[],
        executable=True,
        plan_payload={
            "current_candidate_count": 143,
            "new_product_count": 0,
            "llm_target_count": 0,
        },
    )
    captured = {}
    monkeypatch.setattr(service.psycopg2, "connect", lambda *_args: connection)
    monkeypatch.setattr(service, "get_existing_month_result", lambda *_args: None)
    monkeypatch.setattr(
        service,
        "build_candidate_automation_plan",
        lambda *_args, **_kwargs: plan,
    )

    def execute(_connection, _plan, **kwargs):
        captured.update(kwargs)
        return {"status": "succeeded", "output_snapshot_id": "snapshot"}

    monkeypatch.setattr(service, "execute_candidate_automation", execute)

    result = service.execute_candidate_monthly_maintenance(
        "postgresql://unit-test",
        run_date=date(2026, 10, 15),
    )

    assert result["status"] == "succeeded"
    assert result["llm_target_count"] == 0
    assert captured["client"] is None
    assert captured["expected_plan_hash"] == "b" * 64
    assert result["capital_authority"] is False
    assert result["order_authority"] is False


def test_plan_accepts_windows_user_token_and_uses_glms_settings(monkeypatch):
    connection = FakeConnection()
    captured = {}
    plan = SimpleNamespace(
        target_items=[{"fund_code": "510300.SH"}],
        executable=True,
        summary=lambda: {"plan_hash": "c" * 64, "llm_target_count": 1},
    )
    monkeypatch.delenv("GLMS_API_KEY", raising=False)
    monkeypatch.delenv("GLMS_MODEL", raising=False)
    monkeypatch.delenv("GLMS_BASE_URL", raising=False)
    monkeypatch.setattr(
        candidate_llm_config,
        "_read_windows_user_variable",
        {
            "GLMS_API_KEY": "user-company-token",
            "GLMS_MODEL": "company-model",
            "GLMS_BASE_URL": "https://models.glms.com.cn/",
        }.get,
    )
    monkeypatch.setattr(service.psycopg2, "connect", lambda *_: connection)
    monkeypatch.setattr(service, "get_existing_month_result", lambda *_: None)

    def build(_connection, **kwargs):
        captured.update(kwargs)
        return plan

    monkeypatch.setattr(service, "build_candidate_automation_plan", build)
    result = service.build_candidate_monthly_maintenance_plan(
        "postgresql://unit-test", run_date=date(2026, 10, 15), review_provider="glms"
    )
    assert result["status"] == "ready"
    assert result["api_key_available"] is True
    assert result["llm_config"]["provider"] == "glms"
    assert captured["model_requested"] == "company-model"
    assert captured["llm_base_url"] == "https://models.glms.com.cn/ucloud/v1"
    assert "user-company-token" not in str(result)
