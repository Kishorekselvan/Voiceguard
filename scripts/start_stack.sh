#!/usr/bin/env bash
set -euo pipefail

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "[ERROR] Docker daemon is not running or docker CLI is unavailable." >&2
  exit 1
fi

if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  source <(tr -d '\r' < .env)
  set +a
fi

export AI_PROVIDER="${AI_PROVIDER:-openai_compatible}"
export AI_API_BASE_URL="${AI_API_BASE_URL:-https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1}"
export AI_PROXY_TOKEN="${AI_PROXY_TOKEN:-voiceguard-eval}"
export AI_TIMEOUT_SECONDS="${AI_TIMEOUT_SECONDS:-10}"
export AI_MAX_RETRIES="${AI_MAX_RETRIES:-0}"
export AI_ENABLED="${AI_ENABLED:-true}"
export AI_REQUIRED="${AI_REQUIRED:-false}"

EVAL_PROJECT="${EVAL_PROJECT:-voiceguard}"
COMPOSE="docker compose -p ${EVAL_PROJECT} -f docker-compose.yml -f docker-compose.override.yml"

t_start=$(date +%s)

echo "[1/4] Building backend (voiceguard:local) and frontend (voiceguard-frontend:local)..."
t_build_start=$(date +%s)
if [ "${SKIP_BUILD:-0}" = "1" ]; then
  echo "  Skipping build (SKIP_BUILD=1, using warm images)"
elif [ "${BUILD_NO_CACHE:-0}" = "1" ]; then
  ${COMPOSE} build --no-cache api frontend
else
  ${COMPOSE} build api frontend
fi
t_build_end=$(date +%s)
build_secs=$((t_build_end - t_build_start))

echo "[2/4] Starting PostgreSQL and Kafka..."
t_deps_start=$(date +%s)
${COMPOSE} up -d --wait postgres kafka
t_deps_end=$(date +%s)
deps_secs=$((t_deps_end - t_deps_start))

echo "[3/4] Running Alembic database migrations..."
t_mig_start=$(date +%s)
${COMPOSE} run --rm --no-deps -e DATABASE_URL="postgresql+psycopg://${POSTGRES_USER:-voiceguard}:${POSTGRES_PASSWORD:-voiceguard}@postgres:5432/${POSTGRES_DB:-voiceguard}" migrate
t_mig_end=$(date +%s)
mig_secs=$((t_mig_end - t_mig_start))

echo "[4/4] Starting API, outbox, workers, and frontend (waiting for health)..."
t_svc_start=$(date +%s)
${COMPOSE} up -d --wait api outbox worker batch-worker ai-worker frontend
t_svc_end=$(date +%s)
svc_secs=$((t_svc_end - t_svc_start))

t_end=$(date +%s)
total_secs=$((t_end - t_start))

echo "========================================================================"
echo "VoiceGuard Application Running (project=${EVAL_PROJECT})"
echo "  Build:      ${build_secs}s"
echo "  Deps Ready: ${deps_secs}s"
echo "  Migrations: ${mig_secs}s"
echo "  Services:   ${svc_secs}s"
echo "  Total:      ${total_secs}s"
echo ""
echo "  Dashboard:  http://127.0.0.1:8080"
echo "  API:        http://127.0.0.1:8000"
echo "  Run Demo:   make demo (or bash scripts/run_demo.sh)"
echo "  Stop Stack: make down (or docker compose -p ${EVAL_PROJECT} -f docker-compose.yml -f docker-compose.override.yml down --remove-orphans)"
echo "========================================================================"
