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

echo "[1/4] Pulling infrastructure images and building backend/frontend in parallel..."
t_build_start=$(date +%s)
if [ "${SKIP_BUILD:-0}" = "1" ]; then
  echo "  Skipping build (SKIP_BUILD=1, using warm images)"
else
  pull_log=$(mktemp)
  build_log=$(mktemp)
  pull_pid=""
  build_pid=""
  base_pids=()

  cleanup_bg() {
    for p in "${base_pids[@]:-}"; do
      if [ -n "${p}" ] && kill -0 "${p}" 2>/dev/null; then
        kill "${p}" 2>/dev/null || true
      fi
    done
    if [ -n "${pull_pid}" ] && kill -0 "${pull_pid}" 2>/dev/null; then
      kill "${pull_pid}" 2>/dev/null || true
    fi
    if [ -n "${build_pid}" ] && kill -0 "${build_pid}" 2>/dev/null; then
      kill "${build_pid}" 2>/dev/null || true
    fi
    rm -f "${pull_log}" "${build_log}"
  }
  trap cleanup_bg EXIT

  if ! docker image inspect "postgres:16-alpine@sha256:f2f98726820d0342055351c6e9d36e705f5bfffb3dd53ff556325114b08afb6d" >/dev/null 2>&1 \
     || ! docker image inspect "apache/kafka-native:3.9.0@sha256:c20b97f0a3990771f52bf7855ccb9ae82ac683a357a101482ba349dfb2ae0cdb" >/dev/null 2>&1 \
     || [ "${FORCE_PULL:-0}" = "1" ]; then
    ${COMPOSE} pull postgres kafka >"${pull_log}" 2>&1 &
    pull_pid=$!
  else
    echo "  Infrastructure images already cached locally" >"${pull_log}"
  fi

  base_images=(
    "ghcr.io/astral-sh/uv:0.9.28@sha256:59240a65d6b57e6c507429b45f01b8f2c7c0bbeee0fb697c41a39c6a8e3a4cfb"
    "python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604"
    "node:22-alpine@sha256:1314fb30ec37592d5845e5a160d522c0e680972aa534549940b8d73bde88481a"
    "nginx:1.27-alpine@sha256:65645c7bb6a0661892a8b03b89d0743208a18dd2f3f17a54ef4b76fb8e2f2a10"
  )
  for img in "${base_images[@]}"; do
    if ! docker image inspect "${img}" >/dev/null 2>&1; then
      docker pull "${img}" >>"${build_log}" 2>&1 &
      base_pids+=($!)
    fi
  done

  base_rc=0
  if [ "${#base_pids[@]}" -gt 0 ]; then
    for p in "${base_pids[@]}"; do
      wait "${p}" || base_rc=$?
    done
    base_pids=()
  fi

  if [ "${base_rc}" -ne 0 ]; then
    if [ -n "${pull_pid}" ]; then
      wait "${pull_pid}" || true
      pull_pid=""
    fi
    cat "${pull_log}"
    cat "${build_log}"
    echo "[ERROR] Base image pull failed (base_rc=${base_rc})." >&2
    exit 1
  fi

  if [ "${BUILD_NO_CACHE:-0}" = "1" ]; then
    ${COMPOSE} build --no-cache api frontend >>"${build_log}" 2>&1 &
  else
    ${COMPOSE} build api frontend >>"${build_log}" 2>&1 &
  fi
  build_pid=$!

  pull_rc=0
  build_rc=0
  if [ -n "${pull_pid}" ]; then
    wait "${pull_pid}" || pull_rc=$?
    pull_pid=""
  fi
  wait "${build_pid}" || build_rc=$?
  build_pid=""

  echo "--- Infra Pull Output (postgres, kafka) ---"
  cat "${pull_log}"
  echo "--- App Build Output (api, frontend) ---"
  cat "${build_log}"

  rm -f "${pull_log}" "${build_log}"
  trap - EXIT

  if [ "${pull_rc}" -ne 0 ] || [ "${build_rc}" -ne 0 ]; then
    echo "[ERROR] Parallel pull/build failed (pull_rc=${pull_rc}, build_rc=${build_rc})." >&2
    exit 1
  fi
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
