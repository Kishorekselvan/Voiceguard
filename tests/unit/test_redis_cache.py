"""Unit tests verifying Redis graceful degradation when disabled or unreachable."""

from voiceguard.config import Settings
from voiceguard.observability.redis_cache import RedisCacheClient


def test_redis_disabled_fails_open() -> None:
    cfg = Settings(database_url="sqlite+pysqlite:///:memory:", redis_enabled=False)
    cache = RedisCacheClient(cfg)
    assert cache.enabled is False
    assert cache.ping() is False
    assert cache.allow_request("127.0.0.1") is True
    assert cache.get_json("missing") is None


def test_redis_unreachable_degrades_gracefully() -> None:
    cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        redis_enabled=True,
        redis_url="redis://127.0.0.1:6399/0",
    )
    cache = RedisCacheClient(cfg)
    assert cache.ping() is False
    assert cache.allow_request("127.0.0.1") is True
    cache.set_json("k", {"v": 1}, 10)
    assert cache.get_json("k") is None
