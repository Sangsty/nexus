"""Result cache (Redis). Identical work on the same document returns instantly.

The key covers everything that changes the output: task type, document, both models, the prompt
version and the normalised parameters. The cache is an optimisation, never a dependency: if Redis
is down, tasks still run (fail-open) and the miss is counted.
"""

import hashlib
import json
import logging
import time
from typing import Protocol

log = logging.getLogger("nexus.ai.cache")


def normalise_params(params: dict) -> dict:
    out = {}
    for k, v in sorted(params.items()):
        out[k] = " ".join(v.lower().split()) if isinstance(v, str) else v
    return out


def cache_key(
    task_type: str, document_id: str, llm: str, embed: str, prompt_version: str, params: dict
) -> str:
    material = json.dumps(
        {
            "type": task_type,
            "doc": document_id,
            "llm": llm,
            "embed": embed,
            "prompt": prompt_version,
            "params": normalise_params(params),
        },
        sort_keys=True,
    )
    return "nexus:result:v1:" + hashlib.sha256(material.encode()).hexdigest()


class ResultCache(Protocol):
    async def get(self, key: str) -> dict | None: ...
    async def set(self, key: str, value: dict, ttl_s: int) -> None: ...


class RedisCache:
    def __init__(self, url: str, on_error=None):
        import redis.asyncio as redis

        self._redis = redis.from_url(url, socket_timeout=2, socket_connect_timeout=2)
        self._on_error = on_error

    async def get(self, key: str) -> dict | None:
        try:
            raw = await self._redis.get(key)
        except Exception as exc:  # fail open
            self._error("get", exc)
            return None
        return json.loads(raw) if raw else None

    async def set(self, key: str, value: dict, ttl_s: int) -> None:
        try:
            await self._redis.set(key, json.dumps(value), ex=ttl_s)
        except Exception as exc:
            self._error("set", exc)

    def _error(self, op: str, exc: Exception) -> None:
        log.warning("cache %s failed, continuing without cache: %s", op, exc)
        if self._on_error:
            self._on_error()

    async def close(self) -> None:
        await self._redis.aclose()


class InMemoryCache:
    def __init__(self) -> None:
        self.data: dict[str, tuple[float, dict]] = {}

    async def get(self, key: str) -> dict | None:
        item = self.data.get(key)
        if item is None or item[0] < time.monotonic():
            return None
        return item[1]

    async def set(self, key: str, value: dict, ttl_s: int) -> None:
        self.data[key] = (time.monotonic() + ttl_s, value)


class NullCache:
    async def get(self, key: str) -> dict | None:
        return None

    async def set(self, key: str, value: dict, ttl_s: int) -> None:
        return None
