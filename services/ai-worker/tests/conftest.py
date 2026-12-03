import asyncio
import json
import uuid

import pytest
from qdrant_client import AsyncQdrantClient

from worker.cache import InMemoryCache
from worker.errors import TransientError
from worker.events import make_envelope
from worker.metrics import Metrics
from worker.pipeline import Pipeline
from worker.processor import Completion, Config, DeadLetter, Message, Processor, RetryScheduled
from worker.providers import FakeEmbedder, FakeLLM, Generation
from worker.storage import InMemoryStore
from worker.vectors import VectorIndex

TOPICS = {
    0: "The warehouse in Pune ships pallets every Monday. Forklift drivers need a safety certificate.",
    1: "Refunds above 4500 rupees require approval from the finance controller within 3 business days.",
    2: "The on-call rotation lasts nine days and the pager escalates to the platform lead after 15 minutes.",
    3: "Quarterly revenue grew 18 percent, driven by the new cold-chain logistics contract in Chennai.",
}


class FakeRepo:
    """In-memory stand-in for PostgresRepository with the same claim-once semantics."""

    def __init__(self) -> None:
        self.processed: set[tuple[str, str]] = set()
        self.status: dict[str, str] = {}
        self.result_keys: dict[str, str] = {}
        self.errors: dict[str, str] = {}
        self.outbox: list = []
        self.stages: list[tuple[str, str]] = []
        self.fail_complete = False
        self._lock = asyncio.Lock()

    async def is_processed(self, consumer: str, event_id: str) -> bool:
        return (consumer, event_id) in self.processed

    async def set_stage(self, task_id: str, status: str) -> None:
        self.stages.append((task_id, status))
        if self.status.get(task_id) not in ("completed", "dead_lettered"):
            self.status[task_id] = status

    async def complete(self, c: Completion) -> bool:
        if self.fail_complete:
            raise ConnectionError("database is down")
        async with self._lock:
            await asyncio.sleep(0)  # widen the race window for the concurrency test
            if (c.consumer, c.event_id) in self.processed:
                return False
            self.processed.add((c.consumer, c.event_id))
            self.status[c.task_id] = "completed"
            self.result_keys[c.task_id] = c.result_s3_key
            self.outbox.append(c.outbox)
            return True

    async def schedule_retry(self, r: RetryScheduled) -> bool:
        async with self._lock:
            if (r.consumer, r.event_id) in self.processed:
                return False
            self.processed.add((r.consumer, r.event_id))
            self.status[r.task_id] = "retrying"
            self.errors[r.task_id] = r.reason
            self.outbox.append(r.outbox)
            return True

    async def dead_letter(self, d: DeadLetter) -> bool:
        async with self._lock:
            if (d.consumer, d.event_id) in self.processed:
                return False
            self.processed.add((d.consumer, d.event_id))
            if d.task_id:
                self.status[d.task_id] = "dead_lettered"
                self.errors[d.task_id] = d.reason
            self.outbox.append(d.outbox)
            return True


class CountingEmbedder(FakeEmbedder):
    def __init__(self, dim: int = 256):
        super().__init__(dim)
        self.document_calls = 0

    async def embed_documents(self, texts):
        self.document_calls += 1
        return await super().embed_documents(texts)


class FlakyLLM(FakeLLM):
    def __init__(self, failures: int):
        self.failures = failures
        self.calls = 0

    async def generate(self, prompt: str, system: str = "") -> Generation:
        self.calls += 1
        if self.calls <= self.failures:
            raise TransientError("ollama generate: timeout")
        return await super().generate(prompt, system)


def chunks_jsonl(texts: dict[int, str]) -> bytes:
    return "\n".join(json.dumps({"index": i, "text": t}) for i, t in texts.items()).encode()


class Env:
    def __init__(self, llm=None, max_attempts: int = 3, single_pass_words: int = 1500, cache=None):
        self.store = InMemoryStore()
        self.repo = FakeRepo()
        self.embedder = CountingEmbedder(256)
        self.llm = llm or FakeLLM()
        self.qdrant = AsyncQdrantClient(location=":memory:")
        self.index = VectorIndex(self.qdrant, "chunks__test__256", 256)
        self.pipeline = Pipeline(
            self.embedder,
            self.llm,
            self.index,
            qa_top_k=2,
            single_pass_words=single_pass_words,
            max_map_chunks=3,
        )
        self.metrics = Metrics()
        self.cache = cache if cache is not None else InMemoryCache()
        self.sleeps: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            self.sleeps.append(seconds)

        self.processor = Processor(
            Config(max_attempts=max_attempts, base_backoff_s=0, max_backoff_s=0),
            self.pipeline,
            self.store,
            self.repo,
            self.metrics,
            cache=self.cache,
            sleep=fake_sleep,
        )
        self.owner_id = str(uuid.uuid4())
        self.document_id = str(uuid.uuid4())
        self._offset = 0

    async def setup(self, texts: dict[int, str] | None = None) -> "Env":
        await self.index.ensure_collection()
        texts = texts or TOPICS
        self.store.objects[f"extracted/{self.document_id}/chunks.jsonl"] = chunks_jsonl(texts)
        self.store.objects[f"extracted/{self.document_id}/text.txt"] = " ".join(texts.values()).encode()
        return self

    def event(self, task_type: str = "summarize", params: dict | None = None, **overrides) -> dict:
        data = {
            "task_id": str(uuid.uuid4()),
            "owner_id": self.owner_id,
            "document_id": self.document_id,
            "type": task_type,
            "params": params or {},
            "text_key": f"extracted/{self.document_id}/text.txt",
            "chunks_key": f"extracted/{self.document_id}/chunks.jsonl",
            "num_chunks": 4,
        }
        data.update(overrides)
        return make_envelope("document.extracted", data)

    def message(self, envelope: dict | bytes) -> Message:
        self._offset += 1
        raw = envelope if isinstance(envelope, bytes) else json.dumps(envelope).encode()
        return Message("nexus.documents.extracted", 0, self._offset, raw)

    def message_from_outbox(self, outbox_event) -> Message:
        """Simulate the relay publishing an outbox row and Kafka delivering it."""
        self._offset += 1
        return Message(outbox_event.topic, 0, self._offset, json.dumps(outbox_event.payload).encode())

    def result(self, task_id: str) -> dict:
        return json.loads(self.store.objects[f"results/{task_id}.json"])


@pytest.fixture
async def env():
    e = await Env().setup()
    yield e
    await e.qdrant.close()
