"""Bind local Codex decisions to the exact monthly plan used to publish them."""

import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from .candidate_llm_config import resolve_candidate_llm_config
from .deepseek_candidate_client import (
    DeepSeekBatchResult, PROMPT_SHA256, SYSTEM_PROMPT, sha256_json, validate_decisions,
)

CONTRACT = "alphahome.codex_candidate_review.v1"


def decision_path(plan_hash, root=None):
    directory = Path(root) if root else Path.home() / ".alphahome" / "candidate_reviews"
    return directory / plan_hash / "decisions.json"


def export_packet(plan, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    packet = {
        "contract": CONTRACT, "reviewer": "codex", "plan_hash": plan.plan_hash,
        "instructions": SYSTEM_PROMPT, "plan": plan.plan_payload,
    }
    stream = NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    temporary = Path(stream.name)
    try:
        with stream:
            json.dump(packet, stream, ensure_ascii=False, default=str, indent=2)
        temporary.replace(path.parent / "packet.json")
    finally:
        temporary.unlink(missing_ok=True)


class CodexFileReview:
    prompt_sha256 = PROMPT_SHA256
    llm_config = resolve_candidate_llm_config(provider="codex").audit()

    def __init__(self, path, plan):
        document = json.loads(path.read_text(encoding="utf-8-sig"))
        if (document.get("contract"), document.get("reviewer"), document.get("plan_hash")) != (
            CONTRACT, "codex", plan.plan_hash,
        ):
            raise ValueError("Codex review does not match the frozen plan or reviewer")
        decisions = validate_decisions(
            {"decisions": document["decisions"]}, input_items=plan.target_items, taxonomy=plan.taxonomy
        )
        self.by_code = {row["fund_code"]: row for row in decisions}
        self.receipt = "codex-file:" + sha256_json(document)

    def confirm_batch(self, *, items, taxonomy):
        decisions = [self.by_code[item["fund_code"]] for item in items]
        return DeepSeekBatchResult(
            decisions=decisions, response_id=self.receipt, actual_model="codex-session",
            system_fingerprint=None, prompt_tokens=None, completion_tokens=None, total_tokens=None,
            input_hash=sha256_json({"items": items, "taxonomy": taxonomy}),
            output_hash=sha256_json(decisions),
        )
