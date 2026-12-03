"""Per-user rate limits on task submission and uploads."""

import fakeredis.aioredis
import pytest

from app.config import get_settings
from app.ratelimit import RedisRateLimiter
from tests.conftest import register_and_login, upload_pdf


@pytest.fixture
def limits(monkeypatch):
    monkeypatch.setenv("NEXUS_RATE_LIMIT_TASKS_PER_MINUTE", "3")
    monkeypatch.setenv("NEXUS_RATE_LIMIT_UPLOADS_PER_MINUTE", "2")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


async def test_task_submissions_over_the_limit_get_429(ctx, limits):
    c = ctx["client"]
    headers = await register_and_login(c)
    doc = await upload_pdf(c, headers)
    body = {"document_id": doc["id"], "type": "summarize"}

    codes = [(await c.post("/v1/tasks", headers=headers, json=body)).status_code for _ in range(3)]
    assert codes == [202, 202, 202]

    r = await c.post("/v1/tasks", headers=headers, json=body)
    assert r.status_code == 429
    assert 0 < int(r.headers["Retry-After"]) <= 60
    assert r.headers["X-RateLimit-Remaining"] == "0"


async def test_limits_are_per_user(ctx, limits):
    c = ctx["client"]
    alice = await register_and_login(c, "alice@example.com")
    bob = await register_and_login(c, "bob@example.com")
    doc = await upload_pdf(c, alice)
    for _ in range(3):
        await c.post("/v1/tasks", headers=alice, json={"document_id": doc["id"], "type": "summarize"})
    bob_doc = await upload_pdf(c, bob)
    r = await c.post("/v1/tasks", headers=bob, json={"document_id": bob_doc["id"], "type": "summarize"})
    assert r.status_code == 202
    assert r.headers["X-RateLimit-Remaining"] == "2"


async def test_uploads_are_limited(ctx, limits):
    c = ctx["client"]
    headers = await register_and_login(c)
    for i in range(2):
        await upload_pdf(c, headers, data=b"%PDF-1.4 unique " + bytes([i]))
    r = await c.post(
        "/v1/documents", headers=headers, files={"file": ("x.pdf", b"%PDF-1.4 x", "application/pdf")}
    )
    assert r.status_code == 429


async def test_redis_limiter_counts_atomically():
    limiter = RedisRateLimiter("redis://unused")
    limiter._redis = fakeredis.aioredis.FakeRedis()
    decisions = [await limiter.hit("k", 2, 60) for _ in range(3)]
    assert [d.allowed for d in decisions] == [True, True, False]
    assert decisions[-1].retry_after <= 60
    assert 0 < await limiter._redis.ttl("k") <= 60


class BrokenPipeline:
    async def __aenter__(self):
        raise ConnectionError("redis down")

    async def __aexit__(self, *exc):
        return False


class BrokenRedis:
    def pipeline(self, transaction=True):
        return BrokenPipeline()


async def test_redis_outage_fails_open():
    limiter = RedisRateLimiter("redis://unused")
    limiter._redis = BrokenRedis()
    assert (await limiter.hit("k", 1, 60)).allowed
