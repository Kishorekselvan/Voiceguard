# VoiceGuard Groq Cloud API Setup

VoiceGuard uses the **Groq Cloud API** (`https://api.groq.com/openai/v1`) for asynchronous contextual compliance reasoning and independent safety classification, replacing local Ollama / Llama containers.

## Model Mapping

| Responsibility | Groq Model ID | Notes |
|---|---|---|
| Contextual compliance reasoning | `openai/gpt-oss-20b` | Structured JSON evaluation of masked multi-turn context (`AIStatus`, `verdict`, `evidence_quote`, `rationale`) |
| Independent safety classification | `openai/gpt-oss-safeguard-20b` | **Preview** model; independent safety classification (`SAFE`/`UNSAFE`, mapped policies) |

> **Note:** `openai/gpt-oss-safeguard-20b` is currently a **Preview** model on Groq. These models are not behaviourally identical to `llama3.2:3b` and `llama-guard3:1b`; deterministic rules (`P01`–`P07`) remain the authoritative baseline and fail-closed safety invariants still hold.

## Free-Plan Rate Limits & Concurrency

VoiceGuard enforces separate bounded semaphores (`GROQ_MAX_CONCURRENCY=1`, `GROQ_GUARD_MAX_CONCURRENCY=1`), `429` `Retry-After` handling, bounded exponential backoff, and immediate fail-closed termination on daily quota (`TPD`/`RPD`) or `401` authentication errors:

- `openai/gpt-oss-20b`: 30 RPM / 1,000 RPD / 8,000 TPM / 200,000 TPD
- `openai/gpt-oss-safeguard-20b`: 3 RPM / 1,000 RPD / 2,000 TPM / 200,000 TPD

## Configuration

Set the following in your `.env` file (never commit `.env` or hardcode `GROQ_API_KEY`):

```env
AI_PROVIDER=groq
AI_ENABLED=true
AI_REQUIRED=true

GROQ_API_KEY=your_groq_api_key_here
GROQ_BASE_URL=https://api.groq.com/openai/v1

GROQ_CONTEXT_MODEL=openai/gpt-oss-20b
GROQ_GUARD_MODEL=openai/gpt-oss-safeguard-20b
GROQ_GUARD_ENABLED=true

GROQ_TIMEOUT_SECONDS=30.0
GROQ_MAX_RETRIES=3
GROQ_MAX_CONCURRENCY=1
GROQ_GUARD_MAX_CONCURRENCY=1
```

## Running with Docker Compose

Local Ollama services (`ollama`, `ollama-init`, `ollama_data`) have been removed from `docker-compose.yml`. Start the stack with:

```bash
docker compose up --build -d --wait
```

Check AI provider readiness and queue metrics via:

```bash
curl -H "Authorization: Bearer <API_REVIEWER_TOKEN>" http://127.0.0.1:8000/api/v1/monitoring/ai
```
