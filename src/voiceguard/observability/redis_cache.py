"""Optional Redis optimization layer with production fail-closed rate limiting support."""

import json
import threading
import time
from typing import Any

import redis

from voiceguard.config import Settings
from voiceguard.observability.logging import get_logger

logger = get_logger(__name__)


class RateLimiterUnavailableError(Exception):
    """Raised when distributed rate limiting is required/fail-closed and Redis is unavailable."""


class InMemoryRateLimiter:
    """Thread-safe fixed-window fallback rate limiter for local single-process dev/testing."""

    def __init__(self, limit_per_minute: int) -> None:
        self._limit = limit_per_minute
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[int, int]] = {}

    def allow(self, key: str) -> bool:
        window = int(time.time() // 60)
        with self._lock:
            cur_win, count = self._buckets.get(key, (window, 0))
            if cur_win != window:
                count = 0
                cur_win = window
            count += 1
            self._buckets[key] = (cur_win, count)
            return count <= self._limit


class RedisCacheClient:
    """Redis client with configurable fail-closed rate limiting for production safety."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._client: redis.Redis | None = None
        self._local_limiter = InMemoryRateLimiter(settings.rate_limit_requests_per_minute)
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
                    "Redis initialization failed",
                    extra={"extra_data": {"error": str(exc)}},
                )
                self._client = None

    @property
    def enabled(self) -> bool:
        return self._client is not None

    @property
    def fail_closed(self) -> bool:
        return bool(
            self.settings.rate_limit_fail_closed
            or self.settings.redis_required
            or self.settings.app_env.strip().lower() == "production"
        )

    def ping(self) -> bool:
        if self._client is None:
            return False
        try:
            return bool(self._client.ping())
        except Exception:  # noqa: BLE001
            return False

    def allow_request(self, key: str) -> bool:
        """Check fixed-window rate limit; fail-closed in production when Redis is unavailable."""
        if self._client is None:
            if self.fail_closed:
                raise RateLimiterUnavailableError(
                    "Distributed rate-limiter Redis is not configured or unavailable."
                )
            return self._local_limiter.allow(key)
        try:
            pipe = self._client.pipeline()
            bucket = f"vg:ratelimit:{key}"
            pipe.incr(bucket)
            pipe.expire(bucket, 60, nx=True)
            count, _ = pipe.execute()
            return int(count) <= self.settings.rate_limit_requests_per_minute
        except Exception as exc:  # noqa: BLE001
            if self.fail_closed:
                raise RateLimiterUnavailableError(f"Redis rate-limit check failed: {exc}") from exc
            return self._local_limiter.allow(key)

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
