# VoiceGuard AI Integration Report

## Implemented Integrations

1. **Mandatory Contextual Reasoning (`OllamaAuditClient.evaluate_context`)**:
   - Configured via `AI_REQUIRED=true`, `AI_ENABLED=true`, `OLLAMA_CONTEXT_MODEL=llama3.2:3b`, `AI_PROMPT_VERSION=v2.0.0`, `OLLAMA_MAX_CONCURRENCY=4`.
   - Consumes `BuiltConversationContext` (masked prior turns up to `current_turn`, never future turns, with `redacted_spans` and `context_digest`).
   - Validates structured JSON output against `LLMEvaluationPayload` (`SAFE | VIOLATION | NEEDS_REVIEW`, `confidence`, `policy_id`, `evidence_quote`, `evidence_items`, `contextual_signals`, `rationale`).
   - Verifies evidence quotes against either raw transcript text or the context `redacted_spans` mapping; fabricated quotes or unknown policy IDs downgrade to `INCONCLUSIVE` / `NEEDS_REVIEW`.
2. **Independent Safety Classifier (`OllamaAuditClient.classify_safety`)**:
   - Configured via `OLLAMA_GUARD_MODEL=llama-guard3:1b`, `OLLAMA_GUARD_ENABLED=true`, `GUARD_REQUIRED_FOR_SAFETY=true`.
   - Maps Llama Guard 3 categories (`S1`, `S2`, `S5`, `S7`, `S10`, `S11`, `S12`, `S13`) via `LLAMA_GUARD_CATEGORY_MAP` to VoiceGuard policies (`P05`, `P01`, `P06`).
   - Stored separately in `AIReviewTask.safety_classification` and `AuditRun.ai_guard_status`.
3. **Host Ollama Verification**:
   - `check_ollama_readiness` confirmed local Ollama reachable at `http://127.0.0.1:11434` with `installed_models: ["gemma3:4b", "llama3:latest"]`.
   - Live inference test with installed `llama3:latest` returned `AIStatus.SAFE` in `49378.964 ms` (`error=None`).
   - **Model Tag Note**: `llama3.2:3b` and `llama-guard3:1b` were NOT pre-pulled on the host (`context_model_available=false`, `guard_model_available=false` for those tags) and were intentionally not auto-downloaded; live inference for those exact model tags was not run.
