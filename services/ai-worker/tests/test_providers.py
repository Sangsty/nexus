import json

import httpx
import pytest

from worker.errors import PermanentError, TransientError
from worker.events import parse_envelope
from worker.pipeline import parse_chunks, sample_evenly
from worker.providers import FakeEmbedder, OllamaEmbedder, OllamaLLM
from worker.vectors import collection_name, point_id


def client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url="http://ollama", transport=httpx.MockTransport(handler))


async def test_ollama_embed_uses_nomic_task_prefixes():
    seen = []

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        seen.append(body)
        return httpx.Response(200, json={"embeddings": [[0.1, 0.2, 0.3]] * len(body["input"])})

    async with client(handler) as c:
        emb = OllamaEmbedder(c, "nomic-embed-text:latest")
        assert await emb.embed_documents(["a", "b"]) == [[0.1, 0.2, 0.3]] * 2
        await emb.embed_query("q")
    assert seen[0]["input"] == ["search_document: a", "search_document: b"]
    assert seen[1]["input"] == ["search_query: q"]
    assert emb.dim == 3


async def test_ollama_generate_parses_usage():
    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        assert body["stream"] is False
        assert body["options"]["num_ctx"] == 2048
        assert body["keep_alive"] == "30m"
        return httpx.Response(
            200,
            json={
                "response": " Hello. ",
                "prompt_eval_count": 12,
                "eval_count": 3,
                "eval_duration": 1_500_000_000,
            },
        )

    async with client(handler) as c:
        g = await OllamaLLM(c, "llama3.2:3b", num_ctx=2048).generate("hi", "sys")
    assert (g.text, g.prompt_tokens, g.output_tokens, g.model) == ("Hello.", 12, 3, "llama3.2:3b")
    assert g.decode_seconds == 1.5


@pytest.mark.parametrize(
    ("status", "exc"),
    [
        (500, TransientError),
        (503, TransientError),
        (429, TransientError),
        (404, TransientError),
        (400, PermanentError),
    ],
)
async def test_ollama_error_classification(status: int, exc: type[Exception]):
    async with client(lambda req: httpx.Response(status, text="boom")) as c:
        with pytest.raises(exc):
            await OllamaLLM(c, "m").generate("p")


async def test_ollama_timeout_and_connection_errors_are_transient():
    def timeout(req):
        raise httpx.ReadTimeout("slow", request=req)

    def refused(req):
        raise httpx.ConnectError("refused", request=req)

    for handler in (timeout, refused):
        async with client(handler) as c:
            with pytest.raises(TransientError):
                await OllamaLLM(c, "m").generate("p")


async def test_ollama_empty_response_is_transient():
    async with client(lambda req: httpx.Response(200, json={"response": "  "})) as c:
        with pytest.raises(TransientError):
            await OllamaLLM(c, "m").generate("p")


async def test_fake_embedder_is_deterministic_and_normalised():
    e = FakeEmbedder(64)
    [a] = await e.embed_documents(["Refunds need approval"])
    assert a == await e.embed_query("Refunds need approval")
    assert abs(sum(x * x for x in a) - 1.0) < 1e-9


def test_point_ids_are_stable_and_distinct():
    assert point_id("doc", 1) == point_id("doc", 1)
    assert point_id("doc", 1) != point_id("doc", 2)
    assert point_id("doc", 1) != point_id("other", 1)


def test_collection_name_is_per_model_and_dimension():
    assert collection_name("chunks", "nomic-embed-text:latest", 768) == "chunks__nomic_embed_text_latest__768"


def test_sample_evenly_keeps_first_and_last():
    assert sample_evenly(list(range(10)), 3) == [0, 4, 9]  # round(4.5) == 4 (banker's rounding)
    assert sample_evenly([1, 2], 5) == [1, 2]
    assert sample_evenly(list(range(10)), 1) == [0]


def test_parse_chunks_sorts_and_rejects_garbage():
    raw = b'{"index": 1, "text": "b"}\n\n{"index": 0, "text": "a"}\n'
    assert [c.text for c in parse_chunks(raw)] == ["a", "b"]
    for bad in (b"", b"not json", b'{"text": "no index"}'):
        with pytest.raises(PermanentError):
            parse_chunks(bad)


def test_envelope_from_go_extractor_parses():
    # Shape produced by services/extractor/internal/event.New
    raw = json.dumps(
        {
            "event_id": "0b0e4a52-1f0c-4c55-9d43-6b8bd5a8f1a1",
            "event_type": "document.extracted",
            "schema_version": 1,
            "occurred_at": "2026-12-03T13:30:56.096Z",
            "data": {"task_id": "x"},
        }
    ).encode()
    env = parse_envelope(raw)
    assert env.event_type == "document.extracted"
    with pytest.raises(PermanentError):
        parse_envelope(raw.replace(b'"schema_version": 1', b'"schema_version": 2'))
