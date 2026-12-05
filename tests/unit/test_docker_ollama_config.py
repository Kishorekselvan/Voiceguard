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
    for svc_name in ("migrate", "outbox", "worker", "batch-worker", "ai-worker", "demo"):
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

    # Demo service is isolated behind the 'demo' profile so normal startup inserts no sample data
    assert services["demo"]["profiles"] == ["demo"]

    # Frontend uses its own image
    assert services["frontend"]["image"] == "voiceguard-frontend:local"

    # Host port mappings: default override exposes only api and frontend; infra ports live in host-ports override
    override = yaml.safe_load(Path("docker-compose.override.yml").read_text(encoding="utf-8"))
    assert "ports" in override["services"]["api"]
    assert "ports" in override["services"]["frontend"]
    for infra in ("postgres", "kafka", "redis"):
        assert infra not in override["services"]

    host_ports = yaml.safe_load(Path("docker-compose.host-ports.yml").read_text(encoding="utf-8"))
    for infra in ("postgres", "kafka", "redis"):
        assert "ports" in host_ports["services"][infra]


def test_startup_scripts_separate_app_from_demo() -> None:
    start_script = Path("scripts/start_stack.sh").read_text(encoding="utf-8")
    demo_script = Path("scripts/run_demo.sh").read_text(encoding="utf-8")
    eval_script = Path("scripts/run_eval.sh").read_text(encoding="utf-8")

    assert "run_demo.py" not in start_script
    assert "run --rm demo" not in start_script
    assert "--profile demo" not in start_script
    assert "--profile demo run --rm demo" in demo_script
    assert "start_stack.sh" in eval_script
    assert "run_demo.sh" in eval_script
