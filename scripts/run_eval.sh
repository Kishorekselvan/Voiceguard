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

EVAL_PROJECT="${EVAL_PROJECT:-voiceguard-eval-$$}"
COMPOSE="docker compose -p ${EVAL_PROJECT} -f docker-compose.yml"

cleanup() {
  ${COMPOSE} down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

t_start=$(date +%s)

echo "[1/5] Building shared runtime image (voiceguard:local)..."
t_build_start=$(date +%s)
if [ "${SKIP_BUILD:-0}" = "1" ]; then
  echo "  Skipping build (SKIP_BUILD=1, using warm voiceguard:local image)"
elif [ "${BUILD_NO_CACHE:-0}" = "1" ]; then
  ${COMPOSE} build --no-cache api
else
  ${COMPOSE} build api
fi
t_build_end=$(date +%s)
build_secs=$((t_build_end - t_build_start))

echo "[2/5] Starting PostgreSQL and Kafka..."
t_deps_start=$(date +%s)
${COMPOSE} up -d --wait postgres kafka
t_deps_end=$(date +%s)
deps_secs=$((t_deps_end - t_deps_start))

echo "[3/5] Running Alembic database migrations..."
t_mig_start=$(date +%s)
${COMPOSE} run --rm --no-deps -e DATABASE_URL="postgresql+psycopg://${POSTGRES_USER:-voiceguard}:${POSTGRES_PASSWORD:-voiceguard}@postgres:5432/${POSTGRES_DB:-voiceguard}" migrate
t_mig_end=$(date +%s)
mig_secs=$((t_mig_end - t_mig_start))

echo "[4/5] Starting API, outbox publisher, audit worker, and AI worker..."
t_svc_start=$(date +%s)
${COMPOSE} up -d --wait api outbox worker ai-worker
t_svc_end=$(date +%s)
svc_secs=$((t_svc_end - t_svc_start))

echo "[5/5] Executing live Groq sample evaluation (demo)..."
t_demo_start=$(date +%s)
set +e
${COMPOSE} run --rm demo
demo_rc=$?
set -e
t_demo_end=$(date +%s)
demo_secs=$((t_demo_end - t_demo_start))

t_end=$(date +%s)
total_secs=$((t_end - t_start))

if [ "${demo_rc}" -ne 0 ]; then
  echo "[ERROR] Sample evaluation failed (exit=${demo_rc}). Service logs:" >&2
  ${COMPOSE} logs --tail 40 api worker ai-worker outbox >&2 || true
fi

echo "========================================================================"
echo "VoiceGuard Evaluator Summary (project=${EVAL_PROJECT})"
echo "  Build:      ${build_secs}s"
echo "  Deps Ready: ${deps_secs}s"
echo "  Migrations: ${mig_secs}s"
echo "  Services:   ${svc_secs}s"
echo "  Demo Eval:  ${demo_secs}s"
echo "  Total:      ${total_secs}s"
echo "  Exit Code:  ${demo_rc}"
echo "========================================================================"

exit "${demo_rc}"
