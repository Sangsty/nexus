"""Per-user rate limiting on expensive endpoints (fixed window in Redis).

Each submitted task costs seconds of LLM time, so one client must not be able to flood the queue.
The limiter is fail-open: if Redis is unavailable, requests are allowed and the error is logged;
an outage of an optimisation layer must not take the API down.
"""

import logging
import time
from dataclasses import dataclass
from typing import Protocol

from fastapi import Depends, HTTPException, Request, Response, status

from app.deps import CurrentUser, SettingsDep

log = logging.getLogger("nexus.ratelimit")


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int
    retry_after: int


class RateLimiter(Protocol):
    async def hit(self, key: str, limit: int, window_s: int) -> Decision: ...


class RedisRateLimiter:
    def __init__(self, url: str):
        import redis.asyncio as redis

        self._redis = redis.from_url(url, socket_timeout=1, socket_connect_timeout=1)

    async def hit(self, key: str, limit: int, window_s: int) -> Decision:
        try:
            async with self._redis.pipeline(transaction=True) as pipe:  # MULTI/EXEC: atomic
                pipe.incr(key)
                pipe.expire(key, window_s, nx=True)  # the first hit starts the window
                pipe.ttl(key)
                count, _, ttl = await pipe.execute()
        except Exception as exc:
            log.warning("rate limiter unavailable, allowing request: %s", exc)
            return Decision(True, limit, 0)
        ttl = ttl if ttl and ttl > 0 else window_s
        return Decision(count <= limit, max(0, limit - count), ttl)

    async def close(self) -> None:
        await self._redis.aclose()


class InMemoryRateLimiter:
    """Single-process limiter for tests and local runs without Redis."""

    def __init__(self) -> None:
        self._windows: dict[str, tuple[float, int]] = {}

    async def hit(self, key: str, limit: int, window_s: int) -> Decision:
        now = time.monotonic()
        start, count = self._windows.get(key, (now, 0))
        if now - start >= window_s:
            start, count = now, 0
        count += 1
        self._windows[key] = (start, count)
        retry_after = max(1, int(window_s - (now - start)))
        return Decision(count <= limit, max(0, limit - count), retry_after)


def rate_limit(bucket: str, limit_setting: str):
    """Dependency: `dependencies=[rate_limit("tasks", "rate_limit_tasks_per_minute")]`."""

    async def check(request: Request, response: Response, user: CurrentUser, settings: SettingsDep) -> None:
        limit = int(getattr(settings, limit_setting))
        limiter: RateLimiter | None = getattr(request.app.state, "rate_limiter", None)
        if limiter is None or limit <= 0:
            return
        d = await limiter.hit(f"nexus:rl:{bucket}:{user.id}", limit, 60)
        headers = {"X-RateLimit-Limit": str(limit), "X-RateLimit-Remaining": str(d.remaining)}
        if not d.allowed:
            raise HTTPException(
                status.HTTP_429_TOO_MANY_REQUESTS,
                f"Rate limit exceeded: {limit} {bucket} requests per minute",
                headers={**headers, "Retry-After": str(d.retry_after)},
            )
        response.headers.update(headers)

    return Depends(check)
