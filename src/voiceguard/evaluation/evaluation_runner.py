"""Isolated offline evaluation runner reusing VoiceGuard's engine, context builder, and aggregator."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from voiceguard.config import Settings
from voiceguard.detection.engine import (
    DeterministicEvaluationResult,
    DeterministicFinding,
    TranscriptTurn,
    evaluate_event_deterministically,
)
from voiceguard.evaluation.base_adapter import BaseEvalAdapter, LabelMappingEntry, NormalizedEvalSample
from voiceguard.evaluation.evaluator import aggregate_decision, validate_llm_result
from voiceguard.evaluation.metrics import (
    OfflineEvaluationMetrics,
    SamplePredictionRecord,
    compute_offline_metrics,
)
from voiceguard.llm.context_builder import build_conversation_context
from voiceguard.llm.groq_client import GroqAuditClient, LLMReviewResult
from voiceguard.observability.logging import get_logger
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AIStatus, AuditStatus

logger = get_logger(__name__)

EvaluationMode = Literal["rules", "ai", "hybrid"]


class OfflineEvaluationResult(BaseModel):
    """Complete isolated evaluation output for one dataset."""

    dataset_name: str
    dataset_version: str
    mode: EvaluationMode
    evaluated_at_utc: str
    policy_bundle_version: str
    ai_context_model: str | None = None
    ai_guard_model: str | None = None
    config: dict[str, Any] = Field(default_factory=dict)
    label_mappings: list[LabelMappingEntry] = Field(default_factory=list)
    metrics: OfflineEvaluationMetrics
    predictions: list[SamplePredictionRecord] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


class OfflineEvaluationRunner:
    """Executes offline dataset evaluation in complete isolation from production Kafka and DB."""

    def __init__(
        self,
        bundle: PolicyBundle,
        settings: Settings,
        llm_client: GroqAuditClient | None = None,
    ) -> None:
        self.bundle = bundle
        self.settings = settings
        self.llm_client = llm_client

    def evaluate_sample(
        self,
        sample: NormalizedEvalSample,
        mode: EvaluationMode = "hybrid",
    ) -> SamplePredictionRecord:
        history: list[TranscriptTurn] = []
        all_findings: list[DeterministicFinding] = []
        predicted_policies: set[str] = set()
        last_det: DeterministicEvaluationResult | None = None
        turns = [
            TranscriptTurn(
                event_id=t.event_id,
                call_id=sample.conversation_id,
                sequence_number=t.sequence_number,
                speaker=t.speaker,
                text=t.text,
                timestamp=t.timestamp,
                metadata=t.metadata,
            )
            for t in sample.turns
        ]

        if mode in ("rules", "hybrid"):
            for turn in turns:
                det_res = evaluate_event_deterministically(turn, history, self.bundle)
                all_findings.extend(det_res.findings)
                predicted_policies.update(f.policy_id for f in det_res.findings)
                last_det = det_res
                history.append(turn)
        else:
            # AI-only mode still preserves turn sequence for context construction without deterministic rules
            history = turns[:-1]

        last_turn = turns[-1]
        if last_det is None:
            last_det = DeterministicEvaluationResult(
                status=AuditStatus.COMPLIANT,
                findings=[],
                needs_ai_review=True,
                policy_versions=self.bundle.version_map(),
            )

        ai_mandatory = bool(self.settings.ai_enabled)
        llm_result = LLMReviewResult(
            ai_status=AIStatus.DISABLED,
            model=None,
            prompt_version=self.settings.ai_prompt_version,
        )
        if mode in ("ai", "hybrid"):
            if not ai_mandatory:
                # Disabled AI in AI/hybrid mode must never silently auto-mark COMPLIANT
                llm_result = LLMReviewResult(
                    ai_status=AIStatus.DISABLED,
                    model=None,
                    prompt_version=self.settings.ai_prompt_version,
                    error="AI disabled during offline evaluation",
                )
            else:
                client = self.llm_client or GroqAuditClient(self.settings)
                built_ctx = build_conversation_context(
                    call_id=sample.conversation_id,
                    current_turn=last_turn,
                    prior_turns=turns[:-1],
                    findings=all_findings,
                    bundle=self.bundle,
                    workflow_events=[],
                    max_turns=getattr(self.settings, "ai_max_context_turns", 12),
                    max_chars=self.settings.ai_max_input_chars,
                )
                raw_llm = client.evaluate_context(built_ctx)
                llm_result, _span = validate_llm_result(
                    raw_llm,
                    last_turn.text,
                    set(self.bundle.version_map().keys()),
                    context=built_ctx,
                )
                if llm_result.payload and llm_result.payload.policy_id:
                    if llm_result.ai_status in (AIStatus.VIOLATION_SUSPECTED, AIStatus.NEEDS_REVIEW):
                        predicted_policies.add(llm_result.payload.policy_id)
                if llm_result.guard_result and llm_result.guard_result.status == "UNSAFE":
                    predicted_policies.update(llm_result.guard_result.mapped_policies)

        if mode == "rules":
            if any(f.status.value == "CONFIRMED" for f in all_findings):
                final_status = AuditStatus.NON_COMPLIANT
            elif all_findings:
                final_status = AuditStatus.NEEDS_REVIEW
            else:
                final_status = AuditStatus.COMPLIANT
        elif mode == "ai" and not ai_mandatory:
            final_status = AuditStatus.INCONCLUSIVE
        else:
            det_for_agg = DeterministicEvaluationResult(
                status=last_det.status
                if not all_findings
                else (
                    AuditStatus.NON_COMPLIANT
                    if any(f.status.value == "CONFIRMED" for f in all_findings)
                    else AuditStatus.NEEDS_REVIEW
                ),
                findings=all_findings,
                needs_ai_review=last_det.needs_ai_review,
                policy_versions=self.bundle.version_map(),
            )
            guard_on = bool(
                (
                    self.settings.ollama_guard_enabled
                    if self.settings.ai_provider == "ollama"
                    else self.settings.ai_guard_enabled
                )
                or getattr(self.settings, "guard_required_for_safety", False)
            )
            final_status, _agg_ai = aggregate_decision(
                det_for_agg,
                llm_result,
                guard_enabled=guard_on,
                ai_required=self.settings.ai_required,
            )

        predicted_violation = final_status in (AuditStatus.NON_COMPLIANT, AuditStatus.NEEDS_REVIEW)
        return SamplePredictionRecord(
            sample_id=sample.sample_id,
            dataset_name=sample.dataset_name,
            conversation_id=sample.conversation_id,
            ground_truth_violation=sample.ground_truth_violation,
            predicted_violation=predicted_violation,
            predicted_status=final_status.value,
            ground_truth_policies=sample.mapped_policies,
            predicted_policies=sorted(predicted_policies),
            unmapped_labels=sample.unmapped_labels,
            ai_status=llm_result.ai_status.value,
            guard_status=llm_result.guard_status,
            stt_error=sample.stt_error,
        )

    def run(
        self,
        adapter: BaseEvalAdapter,
        dataset_dir: str | Path,
        mode: EvaluationMode = "hybrid",
        split: str | None = None,
        limit: int | None = None,
        batch_size: int = 16,
    ) -> OfflineEvaluationResult:
        """Stream dataset records in batches, evaluate in isolation, and compute metrics."""
        predictions: list[SamplePredictionRecord] = []
        errors: list[str] = []
        skipped_invalid = 0
        batch: list[NormalizedEvalSample] = []

        for idx, sample, err in adapter.iter_samples(dataset_dir, split=split, limit=limit):
            if err is not None or sample is None:
                skipped_invalid += 1
                errors.append(f"record[{idx}]: {err}")
                continue
            batch.append(sample)
            if len(batch) >= batch_size:
                for item in batch:
                    predictions.append(self.evaluate_sample(item, mode=mode))
                batch.clear()

        for item in batch:
            predictions.append(self.evaluate_sample(item, mode=mode))

        metrics = compute_offline_metrics(predictions, skipped_invalid_samples=skipped_invalid)
        return OfflineEvaluationResult(
            dataset_name=adapter.dataset_name,
            dataset_version=adapter.dataset_version,
            mode=mode,
            evaluated_at_utc=datetime.now(UTC).isoformat(),
            policy_bundle_version=self.bundle.bundle_version,
            ai_context_model=(
                (
                    self.settings.ollama_context_model or self.settings.ollama_model
                    if self.settings.ai_provider == "ollama"
                    else self.settings.ai_context_model
                )
                if mode in ("ai", "hybrid")
                else None
            ),
            ai_guard_model=(
                (
                    self.settings.ollama_guard_model
                    if self.settings.ai_provider == "ollama"
                    else self.settings.ai_guard_model
                )
                if mode in ("ai", "hybrid")
                else None
            ),
            config={
                "split": split,
                "limit": limit,
                "batch_size": batch_size,
                "ai_required": getattr(self.settings, "ai_required", False),
                "ai_enabled": self.settings.ai_enabled,
                "guard_required_for_safety": getattr(self.settings, "guard_required_for_safety", False),
            },
            label_mappings=adapter.label_mappings(),
            metrics=metrics,
            predictions=predictions,
            errors=errors,
        )
