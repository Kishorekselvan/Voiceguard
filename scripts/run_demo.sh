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

EVAL_PROJECT="${EVAL_PROJECT:-voiceguard}"
COMPOSE="docker compose -p ${EVAL_PROJECT} -f docker-compose.yml -f docker-compose.override.yml"

running_services=$(${COMPOSE} ps --status running --services 2>/dev/null || true)
for req in postgres kafka api outbox worker; do
  if ! echo "${running_services}" | grep -qx "${req}"; then
    echo "[ERROR] Required VoiceGuard service '${req}' is not running (project=${EVAL_PROJECT})." >&2
    echo "Start the application first with: make run (or bash scripts/start_stack.sh)" >&2
    exit 1
  fi
done

if ! ${COMPOSE} exec -T api python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/ready', timeout=3).read()" >/dev/null 2>&1; then
  echo "[ERROR] VoiceGuard API is not healthy/ready yet (project=${EVAL_PROJECT})." >&2
  ${COMPOSE} logs --tail 25 api >&2 || true
  exit 1
fi

echo "Executing synthetic sample evaluation (data/samples/synthetic_conversations.json)..."
t_demo_start=$(date +%s)
set +e
${COMPOSE} --profile demo run --rm demo
demo_rc=$?
set -e
t_demo_end=$(date +%s)
demo_secs=$((t_demo_end - t_demo_start))

if [ "${demo_rc}" -ne 0 ]; then
  echo "[ERROR] Synthetic evaluation failed (exit=${demo_rc}). Recent service logs:" >&2
  ${COMPOSE} logs --tail 30 api worker ai-worker outbox >&2 || true
fi

echo "========================================================================"
echo "VoiceGuard Synthetic Demo Summary (project=${EVAL_PROJECT})"
echo "  Demo Eval:  ${demo_secs}s"
echo "  Exit Code:  ${demo_rc}"
echo "  Dashboard:  http://127.0.0.1:8080"
echo "========================================================================"

exit "${demo_rc}"
