# VoiceGuard AI Integration Report

## Implemented Integrations

1. **Hosted Cloudflare AI Proxy (`AI_PROVIDER=openai_compatible`, default)**:
   - Endpoint: `POST https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1/chat/completions` with public routing/bot-filter header `x-voiceguard-token: voiceguard-eval` (no Groq API key required from evaluators; the Groq credential lives exclusively in the Cloudflare Worker secret store).
   - **Contextual Reasoning**: Sends `model="llama3.2:3b"` compatibility label, `max_tokens=256`, `response_format={"type": "json_object"}`, bounded prompt (`<=10,000` chars under 16 KB body limit), and validates `choices[0].message.content` via `LLMEvaluationPayload`.
   - **Independent Safety Classification**: Sends `x-voiceguard-role: guard`, `model="llama-guard3:1b"` compatibility label, `max_tokens=64` (no custom safety system prompt), parsing `safe` / `unsafe\nS1..S13` via `LLAMA_GUARD_CATEGORY_MAP`.
2. **Best-Effort Aggregation (`AI_REQUIRED=false` default)**:
   - `aggregate_decision(..., ai_required=settings.ai_required)` retains deterministic `COMPLIANT`, `NEEDS_REVIEW`, and `NON_COMPLIANT` statuses on AI `FAILED`/`TIMEOUT`/`INCONCLUSIVE` while persisting `ai_status` and `ai_guard_status` independently.
   - `NON_COMPLIANT` is never downgraded, and `NEEDS_REVIEW` is never cleared to `COMPLIANT`.
3. **Proxy Readiness & Error Handling**:
   - `check_ai_provider_readiness()` calls `/health` (3s timeout) and feeds `GET /api/v1/monitoring/ai` without making `/ready` unhealthy when `ai_required=false`.
   - HTTP `429` and `403` never retry during the same audit (`AI_MAX_RETRIES=0`).
4. **Optional Local Ollama (`AI_PROVIDER=ollama`)**:
   - Retained behind `docker compose --profile ai` for offline local model execution; disabled in the default deployment.
