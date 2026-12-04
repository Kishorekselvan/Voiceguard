"""Unit tests verifying optional Ollama profile, shared image, and Cloudflare AI proxy Compose configuration."""

from pathlib import Path

import yaml


def test_docker_compose_uses_cloudflare_proxy_and_optional_ollama() -> None:
    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]

    # Optional Ollama services remain behind the 'ai' profile; default stack does not start them
    assert "ollama" in services and services["ollama"]["profiles"] == ["ai"]
    assert "ollama-init" in services and services["ollama-init"]["profiles"] == ["ai"]
    assert "ollama_data" in compose.get("volumes", {})
    assert "ai-worker" in services and "profiles" not in services["ai-worker"]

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

    # Cloudflare proxy env vars on backend services, NO GROQ_API_KEY anywhere
    for svc_name in ("api", "worker", "ai-worker"):
        env = services[svc_name]["environment"]
        assert "openai_compatible" in str(env["AI_PROVIDER"])
        assert "workers.dev/v1" in str(env["AI_API_BASE_URL"])
        assert "voiceguard-eval" in str(env["AI_PROXY_TOKEN"])
        assert "true" in str(env["AI_ENABLED"])
        assert "false" in str(env["AI_REQUIRED"])
        assert "GROQ_API_KEY" not in env
    for svc_name in ("postgres", "kafka", "redis", "migrate", "outbox", "demo"):
        env = services[svc_name].get("environment", {})
        assert "GROQ_API_KEY" not in env

    # Host port mappings live in docker-compose.override.yml
    override = yaml.safe_load(Path("docker-compose.override.yml").read_text(encoding="utf-8"))
    assert "ports" in override["services"]["api"]
    assert "ports" in override["services"]["postgres"]
    assert "ports" in override["services"]["kafka"]
