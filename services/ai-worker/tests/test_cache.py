"""Result cache: identical work is served from Redis; Redis outages never fail tasks."""

import fakeredis.aioredis

from tests.conftest import Env
from worker.cache import RedisCache, cache_key


async def test_repeated_question_is_served_from_cache():
    env = await Env().setup()
    q = "How long is the on-call rotation?"
    first = env.event("qa", {"question": q})
    await env.processor.handle(env.message(first))
    embeds_before = env.embedder.document_calls

    second = env.event("qa", {"question": "  how LONG is the on-call   rotation? "})  # normalised match
    assert await env.processor.handle(env.message(second)) == "ok"

    r1, r2 = env.result(first["data"]["task_id"]), env.result(second["data"]["task_id"])
    assert r2["cache_hit"] is True and r1["cache_hit"] is False
    assert r2["answer"] == r1["answer"]
    assert r2["task_id"] == second["data"]["task_id"]
    assert r2["llm"]["calls"] == 0
    assert set(r2["timings_ms"]) == {"cache"}
    assert r2["question"] == second["data"]["params"]["question"]  # echoes this task's wording
    assert env.embedder.document_calls == embeds_before
    assert env.repo.status[second["data"]["task_id"]] == "completed"


async def test_different_question_or_type_misses():
    env = await Env().setup()
    await env.processor.handle(env.message(env.event("qa", {"question": "How long is the rotation?"})))
    other = env.event("qa", {"question": "Who approves refunds?"})
    await env.processor.handle(env.message(other))
    assert env.result(other["data"]["task_id"])["cache_hit"] is False
    summary = env.event("summarize")
    await env.processor.handle(env.message(summary))
    assert env.result(summary["data"]["task_id"])["cache_hit"] is False


def test_cache_key_covers_models_prompt_and_document():
    base = ("qa", "doc-1", "llama3.2:3b", "nomic", "2", {"question": "Q?"})
    k = cache_key(*base)
    assert k == cache_key("qa", "doc-1", "llama3.2:3b", "nomic", "2", {"question": "  q? "})
    for i, alt in [(1, "doc-2"), (2, "qwen2.5:1.5b"), (3, "other-embed"), (4, "3")]:
        changed = list(base)
        changed[i] = alt
        assert cache_key(*changed) != k


async def test_redis_cache_roundtrip_and_ttl():
    c = RedisCache("redis://unused")
    c._redis = fakeredis.aioredis.FakeRedis()
    await c.set("k", {"a": 1}, ttl_s=60)
    assert await c.get("k") == {"a": 1}
    assert 0 < await c._redis.ttl("k") <= 60


class BrokenRedis:
    async def get(self, key):
        raise ConnectionError("redis down")

    async def set(self, *a, **kw):
        raise ConnectionError("redis down")


async def test_redis_outage_fails_open():
    errors = []
    c = RedisCache("redis://unused", on_error=lambda: errors.append(1))
    c._redis = BrokenRedis()
    env = await Env(cache=c).setup()
    ev = env.event("summarize")
    assert await env.processor.handle(env.message(ev)) == "ok"
    assert env.repo.status[ev["data"]["task_id"]] == "completed"
    assert len(errors) == 2  # one failed get, one failed set; the task never noticed
