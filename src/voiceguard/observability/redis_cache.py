"""Optional Redis optimization layer for caching and rate limiting.

PostgreSQL remains the sole source of truth; all Redis operations fail open safely.
"""

import json
from typing import Any

import redis

from voiceguard.config import Settings
from voiceguard.observability.logging import get_logger

logger = get_logger(__name__)


class RedisCacheClient:
    """Gracefully degrading Redis client."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._client: redis.Redis | None = None
        if settings.redis_enabled:
            try:
                self._client = redis.Redis.from_url(
                    settings.redis_url,
                    decode_responses=True,
                    socket_connect_timeout=1.5,
                    socket_timeout=1.5,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Redis initialization failed; degrading gracefully",
                    extra={"extra_data": {"error": str(exc)}},
                )
                self._client = None

    @property
    def enabled(self) -> bool:
        return self._client is not None

    def ping(self) -> bool:
        if self._client is None:
            return False
        try:
            return bool(self._client.ping())
        except Exception:  # noqa: BLE001
            return False

    def allow_request(self, key: str) -> bool:
        """Simple fixed-window rate limiter; fails open if Redis is unavailable."""
        if self._client is None:
            return True
        try:
            pipe = self._client.pipeline()
            bucket = f"vg:ratelimit:{key}"
            pipe.incr(bucket)
            pipe.expire(bucket, 60, nx=True)
            count, _ = pipe.execute()
            return int(count) <= self.settings.rate_limit_requests_per_minute
        except Exception:  # noqa: BLE001
            return True

    def get_json(self, key: str) -> dict[str, Any] | None:
        if self._client is None:
            return None
        try:
            raw = self._client.get(key)
            if isinstance(raw, str):
                return json.loads(raw)
        except Exception:  # noqa: BLE001
            return None
        return None

    def set_json(self, key: str, value: dict[str, Any], ttl_seconds: int) -> None:
        if self._client is None:
            return
        try:
            self._client.setex(key, ttl_seconds, json.dumps(value))
        except Exception:  # noqa: BLE001
            return

    def delete(self, key: str) -> None:
        if self._client is None:
            return
        try:
            self._client.delete(key)
        except Exception:  # noqa: BLE001
            return
