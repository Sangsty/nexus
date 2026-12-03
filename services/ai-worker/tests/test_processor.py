import asyncio
import json
import random
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from tests.conftest import Env, FlakyLLM
from worker.events import make_envelope
from worker.pipeline import Usage, is_citation_only
from worker.processor import ShutdownRequested, backoff
from worker.providers import FakeLLM, Generation


async def test_summarize_happy_path(env: Env):
    ev = env.event("summarize")
    task_id = ev["data"]["task_id"]

    assert await env.processor.handle(env.message(ev)) == "ok"

    assert env.repo.status[task_id] == "completed"
    assert env.repo.result_keys[task_id] == f"results/{task_id}.json"
    statuses = [s for t, s in env.repo.stages if t == task_id]
    assert statuses == ["embedding", "generating"]

    result = env.result(task_id)
    assert result["summary"]
    assert result["strategy"] == "single_pass"
    assert result["embedding_cached"] is False
    assert set(result["timings_ms"]) == {"embed", "generate"}

    [completed] = env.repo.outbox
    assert completed.topic == "nexus.tasks.completed"
    assert completed.key == task_id
    assert completed.payload["event_type"] == "task.completed"
    assert completed.payload["data"]["result_s3_key"] == f"results/{task_id}.json"


async def test_qa_retrieves_the_relevant_chunk(env: Env):
    ev = env.event("qa", {"question": "Who approves refunds above 4500 rupees?"})
    assert await env.processor.handle(env.message(ev)) == "ok"

    result = env.result(ev["data"]["task_id"])
    assert result["sources"][0]["chunk_index"] == 1
    assert "finance controller" in result["answer"]
    assert set(result["timings_ms"]) == {"embed", "retrieve", "generate"}


@pytest.mark.parametrize(
    ("question", "expected_chunk"),
    [
        ("How long is the on-call rotation?", 2),
        ("When does the Pune warehouse ship pallets?", 0),
        ("How much did quarterly revenue grow?", 3),
    ],
)
async def test_qa_retrieval_top1(env: Env, question: str, expected_chunk: int):
    ev = env.event("qa", {"question": question})
    await env.processor.handle(env.message(ev))
    assert env.result(ev["data"]["task_id"])["sources"][0]["chunk_index"] == expected_chunk


async def test_second_task_on_same_document_reuses_embeddings(env: Env):
    await env.processor.handle(env.message(env.event("summarize")))
    calls_after_first = env.embedder.document_calls
    assert calls_after_first > 0

    ev = env.event("qa", {"question": "How long is the on-call rotation?"})
    assert await env.processor.handle(env.message(ev)) == "ok"

    assert env.embedder.document_calls == calls_after_first  # no re-embedding
    assert env.result(ev["data"]["task_id"])["embedding_cached"] is True
    assert await env.index.count(env.owner_id, env.document_id) == 4  # upserts never duplicate points


async def test_redelivery_is_a_noop(env: Env):
    ev = env.event("summarize")
    assert await env.processor.handle(env.message(ev)) == "ok"
    assert await env.processor.handle(env.message(ev)) == "duplicate"
    assert len(env.repo.outbox) == 1


async def test_concurrent_duplicates_complete_once(env: Env):
    ev = env.event("summarize")
    outcomes = await asyncio.gather(*(env.processor.handle(env.message(ev)) for _ in range(6)))
    assert outcomes.count("ok") == 1
    assert outcomes.count("duplicate") == 5
    assert len(env.repo.outbox) == 1


async def test_transient_failure_schedules_a_retry_instead_of_blocking():
    env = await Env(llm=FlakyLLM(failures=1), max_attempts=3).setup()
    ev = env.event("summarize")
    task_id = ev["data"]["task_id"]

    assert await env.processor.handle(env.message(ev)) == "retry_scheduled"

    assert env.repo.status[task_id] == "retrying"
    assert env.sleeps == []  # the main consumer never sleeps
    [retry] = env.repo.outbox
    assert retry.topic == "nexus.tasks.retry"
    assert retry.key == task_id
    data = retry.payload["data"]
    assert data["attempt"] == 2
    assert data["original"]["event_id"] == ev["event_id"]  # original carried unchanged
    assert "timeout" in data["last_error"]


async def test_retry_chain_completes_exactly_once():
    env = await Env(llm=FlakyLLM(failures=2), max_attempts=4).setup()
    ev = env.event("summarize")
    task_id = ev["data"]["task_id"]

    outcomes = [await env.processor.handle(env.message(ev))]
    while env.repo.outbox[-1].topic == "nexus.tasks.retry":
        outcomes.append(await env.processor.handle(env.message_from_outbox(env.repo.outbox[-1])))

    assert outcomes == ["retry_scheduled", "retry_scheduled", "ok"]
    assert env.repo.status[task_id] == "completed"
    completed = [o for o in env.repo.outbox if o.topic == "nexus.tasks.completed"]
    assert len(completed) == 1
    assert completed[0].payload["data"]["attempt"] == 3


async def test_retries_exhausted_dead_letters():
    env = await Env(llm=FlakyLLM(failures=99), max_attempts=3).setup()
    ev = env.event("summarize")
    task_id = ev["data"]["task_id"]

    outcomes = [await env.processor.handle(env.message(ev))]
    while env.repo.outbox[-1].topic == "nexus.tasks.retry":
        outcomes.append(await env.processor.handle(env.message_from_outbox(env.repo.outbox[-1])))

    assert outcomes == ["retry_scheduled", "retry_scheduled", "dead_lettered"]
    assert env.llm.calls == 3
    assert env.repo.status[task_id] == "dead_lettered"
    assert "retries exhausted after 3 attempts" in env.repo.errors[task_id]
    dlq = env.repo.outbox[-1]
    assert dlq.topic == "nexus.tasks.dlq"
    assert dlq.payload["data"]["original_event"]["event_id"] == ev["event_id"]


async def test_retry_waits_for_not_before():
    env = await Env(llm=FlakyLLM(failures=1)).setup()
    await env.processor.handle(env.message(env.event("summarize")))
    retry = env.repo.outbox[-1]
    retry.payload["data"]["not_before"] = (datetime.now(UTC) + timedelta(seconds=30)).isoformat()

    assert await env.processor.handle(env.message_from_outbox(retry)) == "ok"
    assert len(env.sleeps) == 1 and 25 < env.sleeps[0] <= 30


async def test_shutdown_while_waiting_leaves_retry_uncommitted():
    env = await Env(llm=FlakyLLM(failures=1)).setup()
    await env.processor.handle(env.message(env.event("summarize")))
    retry = env.repo.outbox[-1]
    retry.payload["data"]["not_before"] = (datetime.now(UTC) + timedelta(seconds=30)).isoformat()

    async def interrupted(seconds: float) -> None:
        raise ShutdownRequested()

    env.processor.sleep = interrupted
    with pytest.raises(ShutdownRequested):
        await env.processor.handle(env.message_from_outbox(retry))
    assert env.repo.outbox[-1] is retry  # nothing new written


async def test_duplicate_retry_event_is_a_noop():
    env = await Env(llm=FlakyLLM(failures=1)).setup()
    await env.processor.handle(env.message(env.event("summarize")))
    retry_msg = env.message_from_outbox(env.repo.outbox[-1])
    assert await env.processor.handle(retry_msg) == "ok"
    assert await env.processor.handle(retry_msg) == "duplicate"
    assert sum(o.topic == "nexus.tasks.completed" for o in env.repo.outbox) == 1


@pytest.mark.parametrize(
    "data", [{"attempt": 2}, {"attempt": 1, "original": {}}, {"original": {}, "attempt": "x"}]
)
async def test_malformed_retry_events_are_dead_lettered(env: Env, data: dict):
    bad = make_envelope("task.retry", {"task_id": str(uuid.uuid4()), **data})
    assert await env.processor.handle(env.message(bad)) == "dead_lettered"


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"chunks_key": "extracted/missing/chunks.jsonl"}, "not found"),
        ({"type": "translate"}, "unknown task type"),
        ({"type": "qa", "params": {}}, "params.question"),
        ({"owner_id": "not-a-uuid"}, "not a UUID"),
    ],
)
async def test_permanent_errors_skip_retries(overrides: dict, reason: str):
    env = await Env(llm=FlakyLLM(failures=0)).setup()
    ev = env.event("summarize", **overrides)
    assert await env.processor.handle(env.message(ev)) == "dead_lettered"
    assert env.llm.calls == 0
    [dlq] = env.repo.outbox
    assert reason in dlq.payload["data"]["reason"]


async def test_malformed_message_is_dead_lettered_by_position(env: Env):
    msg = env.message(b"\x00not json")
    assert await env.processor.handle(msg) == "dead_lettered"
    assert ("ai-worker", f"kafka:{msg.topic}/{msg.partition}/{msg.offset}") in env.repo.processed
    assert env.repo.outbox[0].payload["data"]["original_event"] == "\x00not json"


async def test_other_event_types_are_skipped(env: Env):
    other = env.event()
    other["event_type"] = "task.submitted"
    assert await env.processor.handle(env.message(other)) == "skipped"
    assert env.repo.outbox == []


async def test_database_outage_raises_so_offset_is_not_committed(env: Env):
    env.repo.fail_complete = True
    with pytest.raises(ConnectionError):
        await env.processor.handle(env.message(env.event("summarize")))
    assert env.repo.outbox == []


async def test_tenant_isolation_in_vector_search(env: Env):
    await env.processor.handle(env.message(env.event("summarize")))
    vec = await env.embedder.embed_query("refunds")
    assert await env.index.search(env.owner_id, env.document_id, vec, 4)
    assert await env.index.search("00000000-0000-0000-0000-000000000000", env.document_id, vec, 4) == []


async def test_long_document_uses_map_reduce():
    env = await Env(single_pass_words=10).setup()
    ev = env.event("report")
    assert await env.processor.handle(env.message(ev)) == "ok"
    result = env.result(ev["data"]["task_id"])
    assert result["strategy"] == "map_reduce"
    assert result["chunks_used"] == 3  # max_map_chunks
    assert result["llm"]["calls"] == 4  # 3 map + 1 reduce
    assert "report_markdown" in result


async def test_result_is_valid_json_with_usage(env: Env):
    ev = env.event("summarize")
    await env.processor.handle(env.message(ev))
    raw = env.store.objects[f"results/{ev['data']['task_id']}.json"]
    doc = json.loads(raw)
    assert doc["model"] == "fake-llm"
    assert doc["embed_model"] == "fake-256"
    assert doc["llm"]["calls"] == 1


def test_backoff_uses_equal_jitter_and_is_capped():
    rng = random.Random(7)
    for attempt in range(1, 12):
        step = min(60.0, 5.0 * 2 ** (attempt - 1))
        d = backoff(attempt, 5.0, 60.0, rng)
        assert step / 2 <= d <= step


def test_retry_budget_outlasts_a_one_minute_outage():
    # Worst case (all jitter draws at the minimum) with the production defaults: 6 attempts.
    worst = sum(min(60.0, 5.0 * 2 ** (a - 1)) / 2 for a in range(1, 6))
    assert worst >= 60


async def test_metrics_record_outcomes(env: Env):
    ev = env.event("summarize")
    await env.processor.handle(env.message(ev))
    await env.processor.handle(env.message(ev))
    sample = env.metrics.registry.get_sample_value
    assert sample("ai_events_total", {"result": "ok"}) == 1
    assert sample("ai_events_total", {"result": "duplicate"}) == 1
    assert sample("ai_embedding_cache_total", {"result": "miss"}) == 1
    assert sample("ai_in_flight") == 0


class CitationOnlyFirstLLM(FakeLLM):
    """Reproduces llama3.2:3b's failure mode seen in the eval: the first reply is just "[1]"."""

    def __init__(self, replies: list[str]):
        self.replies = replies
        self.prompts: list[str] = []

    async def generate(self, prompt: str, system: str = "") -> Generation:
        self.prompts.append(prompt)
        return Generation(text=self.replies[min(len(self.prompts), len(self.replies)) - 1], model="m")


async def test_citation_only_answer_is_retried_once():
    llm = CitationOnlyFirstLLM(
        ["[1]", "Refunds above 4500 rupees need the finance controller's approval [1]."]
    )
    env = await Env(llm=llm).setup()
    ev = env.event("qa", {"question": "Who approves large refunds?"})
    assert await env.processor.handle(env.message(ev)) == "ok"
    result = env.result(ev["data"]["task_id"])
    assert result["answer"].startswith("Refunds above 4500")
    assert result["llm"]["calls"] == 2
    assert "only contained a citation" in llm.prompts[1]


async def test_good_answer_is_not_retried():
    llm = CitationOnlyFirstLLM(["The on-call rotation lasts nine days [2]."])
    env = await Env(llm=llm).setup()
    ev = env.event("qa", {"question": "How long is the rotation?"})
    await env.processor.handle(env.message(ev))
    assert env.result(ev["data"]["task_id"])["llm"]["calls"] == 1


@pytest.mark.parametrize(
    ("answer", "citation_only"),
    [
        ("[1]", True),
        (" [1] [2]. ", True),
        ("[11]", True),
        ("Nine days [2].", False),
        ("60 [1]", False),
        ("The document does not say.", False),
        ("Yes, 18% [3]", False),
    ],
)
def test_is_citation_only(answer: str, citation_only: bool):
    assert is_citation_only(answer) is citation_only


def test_tokens_per_second_uses_decode_time():
    u = Usage()
    u.add(Generation(text="x", model="m", output_tokens=40, seconds=20.0, decode_seconds=4.0))
    assert u.tokens_per_second == 10.0


async def test_refusal_is_normalised():
    llm = CitationOnlyFirstLLM(["The document does not say. [1-6]"])
    env = await Env(llm=llm).setup()
    ev = env.event("qa", {"question": "What is the CEO's favourite team?"})
    await env.processor.handle(env.message(ev))
    result = env.result(ev["data"]["task_id"])
    assert result["answer"] == "The document does not say."
    assert result["sources"] == []
