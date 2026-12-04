"""Unit tests verifying local Ollama removal and Groq Cloud Compose configuration."""

from pathlib import Path

import yaml


def test_docker_compose_uses_groq_and_removes_ollama() -> None:
    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert "ollama" not in services
    assert "ollama-init" not in services
    assert "ollama_data" not in compose.get("volumes", {})
    assert "ai-worker" in services

    for svc_name in ("api", "worker", "ai-worker"):
        env = services[svc_name]["environment"]
        assert "groq" in str(env["AI_PROVIDER"])
        assert "GROQ_API_KEY" in env
        assert "openai/gpt-oss-20b" in str(env["GROQ_CONTEXT_MODEL"])
        assert "openai/gpt-oss-safeguard-20b" in str(env["GROQ_GUARD_MODEL"])
        assert not any(k.startswith("OLLAMA_") for k in env)
