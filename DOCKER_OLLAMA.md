# VoiceGuard Dockerized Ollama Guide

VoiceGuard supports both a **deterministic-only** Compose stack (no Ollama required) and a full **Dockerized AI stack** using the `ai` Compose profile.

## 1. Compose Modes

- **Deterministic Stack** (PostgreSQL, Kafka, API, Outbox, Worker, Demo — no Ollama container):
  ```powershell
  $env:AI_ENABLED="false"; $env:AI_REQUIRED="false"; docker compose up --build -d --wait
  ```
- **Full AI-Enabled Stack** (starts `ollama`, `ollama-init`, `ai-worker`, plus core services):
  ```powershell
  docker compose --profile ai up --build -d --wait
  ```

## 2. Services & Persistence

- **`ollama`** (`ollama/ollama:latest`, `profiles: ["ai"]`):
  - Internal port `11434` only (`expose: ["11434"]`, not published on host).
  - Persistent volume: `ollama_data:/root/.ollama` (models survive container restarts).
  - CPU/16 GB RAM resource controls: `OLLAMA_MAX_LOADED_MODELS=1`, `OLLAMA_NUM_PARALLEL=2`, `OLLAMA_KEEP_ALIVE=5m`.
- **`ollama-init`** (`scripts/init_ollama_models.py`, `profiles: ["ai"]`):
  - Waits for `ollama` healthcheck, checks `/api/tags`, and pulls **only missing** models (`llama3.2:3b` and `llama-guard3:1b`).
  - Fails visibly with non-zero exit code if a required model cannot be pulled.
- **Container URL**: All containers connect to `http://ollama:11434` (never `localhost`).

## 3. Checking Readiness & Troubleshooting

- Check model readiness via API:
  ```powershell
  curl -H "Authorization: Bearer dev-reviewer-token" http://127.0.0.1:8000/api/v1/monitoring/ollama
  ```
- Inspect initialization logs:
  ```powershell
  docker logs voiceguard-ollama-init
  ```
- If Ollama is unreachable or a model fails while `AI_REQUIRED=true`, VoiceGuard preserves deterministic findings and marks ambiguous evaluations `INCONCLUSIVE` (never `COMPLIANT`).
