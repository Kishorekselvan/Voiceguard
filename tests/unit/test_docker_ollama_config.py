"""Unit tests verifying local Ollama removal, shared image, and Groq Cloud Compose configuration."""

from pathlib import Path

import yaml


def test_docker_compose_uses_groq_and_removes_ollama() -> None:
    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert "ollama" not in services
    assert "ollama-init" not in services
    assert "ollama_data" not in compose.get("volumes", {})
    assert "ai-worker" in services

    # Single shared application image built only by api
    assert services["api"]["image"] == "voiceguard:local"
    assert "build" in services["api"]
    for svc_name in ("migrate", "outbox", "worker", "ai-worker", "demo"):
        assert services[svc_name]["image"] == "voiceguard:local"
        assert "build" not in services[svc_name]

    # Kafka-native image and no host port mappings in base compose
    assert services["kafka"]["image"].startswith("apache/kafka-native:3.9.0")
    for svc in services.values():
        assert "ports" not in svc

    # GROQ_API_KEY passed only to backend services that need it
    for svc_name in ("api", "worker", "ai-worker"):
        env = services[svc_name]["environment"]
        assert "groq" in str(env["AI_PROVIDER"])
        assert "GROQ_API_KEY" in env
        assert "openai/gpt-oss-20b" in str(env["GROQ_CONTEXT_MODEL"])
        assert "openai/gpt-oss-safeguard-20b" in str(env["GROQ_GUARD_MODEL"])
        assert not any(k.startswith("OLLAMA_") for k in env)
    for svc_name in ("postgres", "kafka", "redis", "migrate", "outbox", "demo"):
        env = services[svc_name].get("environment", {})
        assert "GROQ_API_KEY" not in env

    # Host port mappings live in docker-compose.override.yml
    override = yaml.safe_load(Path("docker-compose.override.yml").read_text(encoding="utf-8"))
    assert "ports" in override["services"]["api"]
    assert "ports" in override["services"]["postgres"]
    assert "ports" in override["services"]["kafka"]
