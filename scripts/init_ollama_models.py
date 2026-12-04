"""Safe idempotent Ollama model initialization script for Docker Compose `ollama-init`."""

import json
import os
import sys
import time
from typing import Any

import httpx


def wait_for_ollama_healthy(
    base_url: str,
    timeout_seconds: float = 120.0,
    poll_interval: float = 2.0,
    transport: httpx.BaseTransport | None = None,
) -> list[str]:
    """Poll /api/tags until Ollama is reachable and return currently installed model names."""
    deadline = time.monotonic() + timeout_seconds
    url = f"{base_url.rstrip('/')}/api/tags"
    last_err: str | None = None
    while time.monotonic() < deadline:
        try:
            kwargs: dict[str, Any] = {"timeout": 5.0, "trust_env": False}
            if transport is not None:
                kwargs["transport"] = transport
            with httpx.Client(**kwargs) as client:
                resp = client.get(url)
                resp.raise_for_status()
                body = resp.json()
            return [str(m.get("name", "")) for m in body.get("models", []) if isinstance(m, dict)]
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
            time.sleep(poll_interval)
    raise RuntimeError(f"Ollama at {base_url} did not become healthy within {timeout_seconds}s: {last_err}")


def _model_present(target: str, installed: list[str]) -> bool:
    norm = target.strip()
    if not norm:
        return True
    return any(m == norm or m.startswith(f"{norm}:") for m in installed)


def ensure_models_pulled(
    base_url: str,
    required_models: list[str],
    pull_timeout_seconds: float = 600.0,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Check installed models and pull only missing ones. Fails visibly on pull error."""
    installed = wait_for_ollama_healthy(base_url, transport=transport)
    pulled: list[str] = []
    already_present: list[str] = []

    for model in required_models:
        if _model_present(model, installed):
            already_present.append(model)
            continue
        kwargs: dict[str, Any] = {"timeout": pull_timeout_seconds, "trust_env": False}
        if transport is not None:
            kwargs["transport"] = transport
        with httpx.Client(**kwargs) as client:
            resp = client.post(
                f"{base_url.rstrip('/')}/api/pull",
                json={"name": model, "stream": False},
            )
            resp.raise_for_status()
            body = resp.json()
            if body.get("error"):
                raise RuntimeError(f"Failed pulling Ollama model '{model}': {body['error']}")
        pulled.append(model)

    final_installed = wait_for_ollama_healthy(base_url, timeout_seconds=15.0, transport=transport)
    missing_after = [m for m in required_models if not _model_present(m, final_installed)]
    if missing_after:
        raise RuntimeError(f"Required Ollama models still unavailable after pull: {missing_after}")

    return {
        "base_url": base_url,
        "already_present": already_present,
        "pulled": pulled,
        "installed_models": final_installed,
        "ready": True,
    }


def main() -> int:
    base_url = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
    context_model = os.getenv("OLLAMA_CONTEXT_MODEL", "llama3.2:3b")
    guard_model = os.getenv("OLLAMA_GUARD_MODEL", "llama-guard3:1b")
    guard_enabled = os.getenv("OLLAMA_GUARD_ENABLED", "true").strip().lower() in ("1", "true", "yes")
    required = [context_model]
    if guard_enabled and guard_model:
        required.append(guard_model)
    try:
        summary = ensure_models_pulled(base_url, required)
        print(json.dumps(summary, indent=2))
        return 0
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"ready": False, "error": str(exc)}, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
