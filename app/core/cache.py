"""Unified cache: Redis when configured, in-memory TTL fallback otherwise.

One small interface powers three features:

* SLA response caching (30s TTL, Cache-Aside, ``X-Cache`` header),
* sliding-window ingestion rate limiting,
* idempotency-key response replay.

Redis is entirely optional locally. Any Redis error degrades to the same
in-process implementation, so a laptop run needs no cache server and a
transient cloud outage does not take the API down.
"""

from __future__ import annotations

import contextlib
import json
import logging
import time
import uuid
from collections import deque
from typing import Any

from app.core.config import Settings, get_settings

logger = logging.getLogger(__name__)

_REDIS_COOLDOWN_SECONDS = 10.0


class CacheService:
    """Async cache facade with a consistent memory fallback."""

    def __init__(
        self,
        settings: Settings | None = None,
        redis_client: Any | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.redis_url = self.settings.redis_url
        self._redis: Any | None = redis_client
        self._redis_ready: bool = redis_client is not None
        self._retry_after: float = 0.0
        self._memory_cache: dict[str, tuple[float, Any]] = {}
        self._memory_windows: dict[str, deque[float]] = {}
        self._cache_hits = 0
        self._cache_misses = 0
        self._hit_latency_total_ms = 0.0
        self._last_hit_latency_ms = 0.0

    # ------------------------------------------------------------------ setup
    async def startup(self) -> None:
        """Connect to Redis once; stay on memory when absent/unreachable."""
        if not self.redis_url:
            return
        await self._try_connect()

    async def _try_connect(self) -> bool:
        if self._redis_ready and self._redis is not None:
            return True
        if time.monotonic() < self._retry_after:
            return False
        try:
            from redis.asyncio import Redis

            client = Redis.from_url(
                self.redis_url,
                decode_responses=True,
                socket_connect_timeout=1.0,
                socket_timeout=1.0,
            )
            await client.ping()
            self._redis = client
            self._redis_ready = True
            self._retry_after = 0.0
            return True
        except Exception as exc:  # pragma: no cover - depends on infra
            logger.warning("Redis unavailable, using in-memory cache: %s", exc)
            self._redis = None
            self._redis_ready = False
            self._retry_after = time.monotonic() + _REDIS_COOLDOWN_SECONDS
            return False

    async def _redis_or_none(self) -> Any | None:
        """Return a live client, re-probing at most once per cooldown."""
        if not self.redis_url:
            return None
        if self._redis_ready and self._redis is not None:
            return self._redis
        if time.monotonic() < self._retry_after:
            return None
        if await self._try_connect():
            return self._redis
        return None

    def _mark_redis_down(self, exc: Exception | None = None) -> None:
        if exc is not None:  # pragma: no cover - depends on infra
            logger.warning("Redis operation failed, falling back to memory: %s", exc)
        self._redis_ready = False
        self._redis = None
        self._retry_after = time.monotonic() + _REDIS_COOLDOWN_SECONDS

    @property
    def backend(self) -> str:
        return "redis" if self._redis_ready else "memory"

    @property
    def configured(self) -> bool:
        return bool(self.redis_url)

    async def health(self) -> str:
        """Return ``redis``, ``memory``, or ``memory-fallback``."""
        if not self.redis_url:
            return "memory"
        client = await self._redis_or_none()
        if client is None:
            return "memory-fallback"
        try:
            await client.ping()
            return "redis"
        except Exception as exc:  # pragma: no cover
            self._mark_redis_down(exc)
            return "memory-fallback"

    def stats(self) -> dict[str, Any]:
        """Hit/miss counters and hit-latency summary for ``/health``."""
        hits = self._cache_hits
        misses = self._cache_misses
        total = hits + misses
        return {
            "cache_hits": hits,
            "cache_misses": misses,
            "cache_hit_rate_pct": round(hits * 100.0 / total, 1) if total else 0.0,
            "cache_avg_hit_latency_ms": round(self._hit_latency_total_ms / hits, 3)
            if hits
            else 0.0,
            "cache_last_hit_latency_ms": round(self._last_hit_latency_ms, 3) if hits else 0.0,
        }

    def _record_cache_get(self, start: float, hit: bool) -> None:
        latency_ms = (time.perf_counter() - start) * 1000.0
        if hit:
            self._cache_hits += 1
            self._hit_latency_total_ms += latency_ms
            self._last_hit_latency_ms = latency_ms
        else:
            self._cache_misses += 1

    # ------------------------------------------------------------- cache JSON
    async def get_json(self, key: str) -> Any | None:
        start = time.perf_counter()
        client = await self._redis_or_none()
        if client is not None:
            try:
                raw = await client.get(key)
                if raw is not None:
                    value = json.loads(raw)
                    self._record_cache_get(start, True)
                    return value
                self._record_cache_get(start, False)
                return None
            except Exception as exc:  # pragma: no cover
                self._mark_redis_down(exc)
        value = self._memory_get(key)
        self._record_cache_get(start, value is not None)
        return value

    async def set_json(self, key: str, value: Any, ttl_seconds: int) -> bool:
        if ttl_seconds <= 0:
            return False
        payload = json.dumps(value, default=str, separators=(",", ":"))
        client = await self._redis_or_none()
        if client is not None:
            try:
                await client.set(key, payload, ex=ttl_seconds)
                return True
            except Exception as exc:  # pragma: no cover
                self._mark_redis_down(exc)
        self._memory_set(key, value, ttl_seconds)
        return False

    async def delete(self, key: str) -> None:
        self._memory_cache.pop(key, None)
        client = await self._redis_or_none()
        if client is not None:
            try:
                await client.delete(key)
            except Exception as exc:  # pragma: no cover
                self._mark_redis_down(exc)

    # --------------------------------------------------------- idempotency
    @staticmethod
    def idempotency_cache_key(scoped_key: str) -> str:
        return f"idempotency:{scoped_key}"

    async def get_idempotent(self, scoped_key: str) -> dict[str, Any] | None:
        cached = await self.get_json(self.idempotency_cache_key(scoped_key))
        return cached if isinstance(cached, dict) else None

    async def set_idempotent(
        self, scoped_key: str, payload: dict[str, Any], ttl_seconds: int | None = None
    ) -> None:
        await self.set_json(
            self.idempotency_cache_key(scoped_key),
            payload,
            ttl_seconds or self.settings.idempotency_ttl_seconds,
        )

    # -------------------------------------------------------- rate limiting
    async def check_rate_limit(
        self, key: str, limit: int, window_seconds: int
    ) -> tuple[bool, int, int]:
        """Sliding-window admission: ``(allowed, remaining, retry_after_s)``."""
        if limit <= 0:
            return False, 0, window_seconds
        now = time.time()
        client = await self._redis_or_none()
        if client is not None:
            try:
                await client.zremrangebyscore(key, 0, now - window_seconds)
                count = int(await client.zcard(key))
                if count >= limit:
                    oldest = await client.zrange(key, 0, 0, withscores=True)
                    return False, 0, self._window_reset_redis(oldest, now, window_seconds)
                member = f"{now}:{uuid.uuid4().hex}"
                await client.zadd(key, {member: now})
                await client.expire(key, window_seconds + 5)
                return True, max(limit - count - 1, 0), window_seconds
            except Exception as exc:  # pragma: no cover
                self._mark_redis_down(exc)

        window = self._memory_windows.setdefault(key, deque())
        cutoff = now - window_seconds
        while window and window[0] < cutoff:
            window.popleft()
        if len(window) >= limit:
            reset = int(window[0] + window_seconds - now) + 1 if window else window_seconds
            return False, 0, max(reset, 1)
        window.append(now)
        return True, max(limit - len(window), 0), window_seconds

    @staticmethod
    def _window_reset_redis(
        oldest: list[tuple[str, float]], now: float, window_seconds: int
    ) -> int:
        if not oldest:
            return window_seconds
        try:
            score = float(oldest[0][1])
        except (TypeError, ValueError, IndexError):
            return window_seconds
        return max(int(score + window_seconds - now) + 1, 1)

    # ------------------------------------------------------------- internals
    def _memory_get(self, key: str) -> Any | None:
        item = self._memory_cache.get(key)
        if item is None:
            return None
        expires_at, value = item
        if expires_at <= time.monotonic():
            self._memory_cache.pop(key, None)
            return None
        return value

    def _memory_set(self, key: str, value: Any, ttl_seconds: int) -> None:
        self._memory_cache[key] = (time.monotonic() + ttl_seconds, value)

    def clear_memory(self) -> None:
        """Test helper: drop all local cache/rate-limit state."""
        self._memory_cache.clear()
        self._memory_windows.clear()
        self._cache_hits = 0
        self._cache_misses = 0
        self._hit_latency_total_ms = 0.0
        self._last_hit_latency_ms = 0.0

    async def close(self) -> None:
        if self._redis is not None:
            with contextlib.suppress(Exception):  # pragma: no cover
                await self._redis.aclose()
        self._redis = None
        self._redis_ready = False
