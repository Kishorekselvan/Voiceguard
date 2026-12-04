"""Application configuration via environment variables."""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for VoiceGuard API, outbox publisher, and audit worker."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "VoiceGuard"
    app_env: str = "development"
    log_level: str = "INFO"

    api_host: str = "0.0.0.0"
    api_port: int = 8000

    # Security / Auth (configure via environment variables; never hardcode production secrets)
    auth_enabled: bool = True
    api_ingest_token: str | None = None
    api_reviewer_token: str | None = None
    api_workflow_token: str | None = None

    # Database
    database_url: str = Field(default="postgresql+psycopg://voiceguard:voiceguard@127.0.0.1:5432/voiceguard")
    db_pool_size: int = 10
    db_max_overflow: int = 20

    # Kafka
    kafka_enabled: bool = True
    kafka_bootstrap_servers: str = "127.0.0.1:9092"
    kafka_topic_call_events: str = "voiceguard.call-events"
    kafka_topic_audit_results: str = "voiceguard.audit-results"
    kafka_topic_ai_review: str = "voiceguard.ai-review"
    kafka_topic_retry: str = "voiceguard.call-events-retry"
    kafka_topic_dlq: str = "voiceguard.call-events-dlq"
    kafka_consumer_group: str = "voiceguard-audit-workers"
    kafka_max_retries: int = 3
    kafka_retry_backoff_ms: int = 500
    kafka_retry_max_backoff_ms: int = 15000
    ordering_wait_max_retries: int = 5
    ordering_retry_delay_ms: int = 200
    kafka_healthcheck_timeout_seconds: float = 1.5

    # Outbox
    outbox_poll_interval_seconds: float = 0.25
    outbox_batch_size: int = 100
    outbox_max_retries: int = 5
    outbox_lease_seconds: int = 30

    # Policies
    policy_file_path: str = str(Path("policies") / "policies.yaml")

    # AI Review (Hosted Cloudflare AI Proxy by default; optional local Ollama)
    ai_provider: Literal["openai_compatible", "ollama"] = "openai_compatible"
    ai_api_base_url: str = "https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1"
    ai_proxy_token: str = "voiceguard-eval"
    ai_timeout_seconds: float = 10.0
    ai_max_retries: int = 0
    ai_enabled: bool = True
    ai_required: bool = False
    guard_required_for_safety: bool = True
    ai_guard_enabled: bool = True
    ai_max_concurrency: int = 1
    ai_guard_max_concurrency: int = 1
    ai_context_model: str = "llama3.2:3b"
    ai_guard_model: str = "llama-guard3:1b"
    ai_max_input_chars: int = 4000
    ai_max_context_turns: int = 12
    ai_queue_max_pending: int = 500
    ai_prompt_version: str = "v2.0.0"

    # Optional Local Ollama Settings (when AI_PROVIDER=ollama)
    ollama_base_url: str = "http://ollama:11434"
    ollama_model: str = "llama3.2:3b"
    ollama_context_model: str = "llama3.2:3b"
    ollama_guard_model: str = "llama-guard3:1b"
    ollama_guard_enabled: bool = True
    ollama_timeout_seconds: float = 15.0
    ollama_max_retries: int = 1
    ollama_max_concurrency: int = 2

    # Transition fields retained until Phase 2 transport unification
    groq_api_key: str = ""
    groq_base_url: str = "https://api.groq.com/openai/v1"
    groq_context_model: str = "openai/gpt-oss-20b"
    groq_guard_model: str = "openai/gpt-oss-safeguard-20b"
    groq_guard_enabled: bool = True
    groq_timeout_seconds: float = 30.0
    groq_max_retries: int = 3
    groq_max_concurrency: int = 1
    groq_guard_max_concurrency: int = 1
    groq_max_completion_tokens: int = 1024
    groq_guard_max_completion_tokens: int = 1024
    groq_retry_base_seconds: float = 1.0
    groq_retry_max_seconds: float = 15.0

    # Optional Redis / Rate Limiting
    redis_enabled: bool = False
    redis_required: bool = False
    redis_url: str = "redis://127.0.0.1:6379/0"
    rate_limit_requests_per_minute: int = 1200
    rate_limit_fail_closed: bool = False
    policy_cache_ttl_seconds: int = 60

    # Local Speech-to-Text (faster-whisper)
    stt_enabled: bool = True
    stt_provider: str = "faster-whisper"
    stt_model: str = "base"
    stt_device: str = "cpu"
    stt_compute_type: str = "int8"
    stt_max_file_bytes: int = 25 * 1024 * 1024
    stt_max_duration_seconds: float = 600.0
    stt_timeout_seconds: float = 60.0


_INSECURE_PLACEHOLDER_TOKENS = frozenset(
    {
        "dev-ingest-token",
        "dev-reviewer-token",
        "dev-workflow-token",
        "change-me-local-ingest-token",
        "change-me-local-reviewer-token",
        "change-me-local-workflow-token",
    }
)


def validate_runtime_config(settings: Settings) -> None:
    """Enforce strict production configuration and credential validation on startup."""
    if settings.app_env.strip().lower() != "production":
        return

    if not settings.auth_enabled:
        raise ValueError("Production configuration requires AUTH_ENABLED=true.")

    for name, val in (
        ("API_INGEST_TOKEN", settings.api_ingest_token),
        ("API_REVIEWER_TOKEN", settings.api_reviewer_token),
        ("API_WORKFLOW_TOKEN", settings.api_workflow_token),
    ):
        if not val or not val.strip():
            raise ValueError(f"Production configuration requires {name} to be set.")
        if val.strip() in _INSECURE_PLACEHOLDER_TOKENS or len(val.strip()) < 16:
            raise ValueError(f"Production configuration rejects placeholder or weak {name}.")

    tokens = {
        "API_INGEST_TOKEN": settings.api_ingest_token.strip(),  # type: ignore[union-attr]
        "API_REVIEWER_TOKEN": settings.api_reviewer_token.strip(),  # type: ignore[union-attr]
        "API_WORKFLOW_TOKEN": settings.api_workflow_token.strip(),  # type: ignore[union-attr]
    }
    if len(set(tokens.values())) < len(tokens):
        raise ValueError(
            "Production configuration requires pairwise unique "
            "API_INGEST_TOKEN, API_REVIEWER_TOKEN, and API_WORKFLOW_TOKEN."
        )

    if "voiceguard:voiceguard@" in settings.database_url:
        raise ValueError("Production configuration rejects default development database credentials.")

    if settings.redis_required and not settings.redis_enabled:
        raise ValueError("Production configuration has REDIS_REQUIRED=true but REDIS_ENABLED=false.")

    if settings.ai_enabled and settings.ai_provider == "openai_compatible":
        if not settings.ai_api_base_url or not settings.ai_api_base_url.strip():
            raise ValueError(
                "Production configuration requires AI_API_BASE_URL when AI_PROVIDER=openai_compatible."
            )
    elif settings.ai_enabled and settings.ai_provider == "ollama":
        if not settings.ollama_base_url or not settings.ollama_base_url.strip():
            raise ValueError("Production configuration requires OLLAMA_BASE_URL when AI_PROVIDER=ollama.")

    if settings.rate_limit_requests_per_minute > 0 and (
        not settings.redis_enabled or not settings.rate_limit_fail_closed
    ):
        raise ValueError(
            "Production configuration with rate limiting requires "
            "REDIS_ENABLED=true and RATE_LIMIT_FAIL_CLOSED=true."
        )


def validate_evaluator_preflight(settings: Settings) -> None:
    """Validate that AI evaluation prerequisites are configured without requiring private Groq keys."""
    if not settings.ai_enabled:
        raise ValueError("Evaluator preflight failed: AI_ENABLED must be true.")
    if settings.ai_provider == "openai_compatible":
        if not (settings.ai_api_base_url or "").strip():
            raise ValueError("Evaluator preflight failed: AI_API_BASE_URL must be set.")
    elif settings.ai_provider == "ollama":
        if not (settings.ollama_base_url or "").strip():
            raise ValueError("Evaluator preflight failed: OLLAMA_BASE_URL must be set.")
    else:
        raise ValueError(f"Evaluator preflight failed: unsupported AI_PROVIDER {settings.ai_provider!r}.")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
