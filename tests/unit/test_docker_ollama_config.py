"""Unit tests for Dockerized Ollama Compose profile and idempotent model initialization."""

import json
from pathlib import Path

import httpx
import pytest
import yaml
from scripts.init_ollama_models import ensure_models_pulled


def test_docker_compose_ollama_ai_profile_and_volume() -> None:
    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert "ollama" in services
    assert "ollama-init" in services
    assert "ai-worker" in services
    assert services["ollama"]["profiles"] == ["ai"]
    assert services["ollama-init"]["profiles"] == ["ai"]
    assert services["ai-worker"]["profiles"] == ["ai"]
    assert "ollama_data:/root/.ollama" in services["ollama"]["volumes"]
    assert "ollama_data" in compose["volumes"]
    assert "ports" not in services["ollama"]  # Not exposed publicly
    assert "http://ollama:11434" in services["api"]["environment"]["OLLAMA_BASE_URL"]
    assert "http://ollama:11434" in services["ai-worker"]["environment"]["OLLAMA_BASE_URL"]


def test_init_ollama_models_skips_present_and_pulls_missing() -> None:
    pulled_calls: list[str] = []
    installed = ["llama3.2:3b"]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/tags":
            return httpx.Response(200, json={"models": [{"name": m} for m in installed]})
        if req.url.path == "/api/pull":
            name = json.loads(req.content.decode())["name"]
            pulled_calls.append(name)
            installed.append(name)
            return httpx.Response(200, json={"status": "success"})
        return httpx.Response(404)

    summary = ensure_models_pulled(
        "http://ollama:11434",
        ["llama3.2:3b", "llama-guard3:1b"],
        transport=httpx.MockTransport(handler),
    )
    assert summary["already_present"] == ["llama3.2:3b"]
    assert summary["pulled"] == ["llama-guard3:1b"]
    assert pulled_calls == ["llama-guard3:1b"]


def test_init_ollama_models_fails_visibly_on_pull_error() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/tags":
            return httpx.Response(200, json={"models": []})
        if req.url.path == "/api/pull":
            return httpx.Response(200, json={"error": "manifest unknown"})
        return httpx.Response(404)

    with pytest.raises(RuntimeError, match="Failed pulling Ollama model"):
        ensure_models_pulled(
            "http://ollama:11434",
            ["nonexistent:latest"],
            transport=httpx.MockTransport(handler),
        )
