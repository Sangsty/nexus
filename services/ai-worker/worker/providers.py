"""Model providers behind small interfaces, so the pipeline never knows which model runs it.

- Ollama: local models over HTTP (llama3.2:3b for generation, nomic-embed-text for embeddings).
- Fake: deterministic and dependency-free, used by tests and CI. The fake embedder is a real
  (if crude) bag-of-words model via the hashing trick, so retrieval tests are meaningful.
"""

import hashlib
import math
import re
import time
from dataclasses import dataclass
from typing import Protocol

import httpx

from worker.errors import PermanentError, TransientError


@dataclass(frozen=True)
class Generation:
    text: str
    model: str
    prompt_tokens: int = 0
    output_tokens: int = 0
    seconds: float = 0.0  # wall time of the call
    decode_seconds: float = 0.0  # time spent generating output tokens (from the model server)


class Embedder(Protocol):
    name: str
    dim: int

    async def embed_documents(self, texts: list[str]) -> list[list[float]]: ...
    async def embed_query(self, text: str) -> list[float]: ...


class LLM(Protocol):
    name: str

    async def generate(self, prompt: str, system: str = "") -> Generation: ...


# --------------------------------------------------------------------------- fake

_TOKEN = re.compile(r"[a-z0-9]+")
_STOP = frozenset(
    "a an the and or of to in on for is are was were be been it its this that with as by at from "
    "what which who whom how when where why do does did can could should would will".split()
)


def tokens(text: str) -> list[str]:
    return [t for t in _TOKEN.findall(text.lower()) if t not in _STOP]


class FakeEmbedder:
    """Hashing-trick bag of words, L2-normalised. Deterministic across processes and runs."""

    def __init__(self, dim: int = 256):
        self.dim = dim
        self.name = f"fake-{dim}"

    def _vec(self, text: str) -> list[float]:
        v = [0.0] * self.dim
        for tok in tokens(text):
            h = int.from_bytes(hashlib.blake2b(tok.encode(), digest_size=8).digest(), "big")
            v[h % self.dim] += 1.0 if (h >> 63) == 0 else -1.0
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        return [x / norm for x in v]

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._vec(t) for t in texts]

    async def embed_query(self, text: str) -> list[float]:
        return self._vec(text)


class FakeLLM:
    """Extractive stand-in: returns the leading sentences of the prompt's context block."""

    name = "fake-llm"

    async def generate(self, prompt: str, system: str = "") -> Generation:
        body = prompt.split("<<<", 1)[-1].split(">>>", 1)[0]
        sentences = re.split(r"(?<=[.!?])\s+", " ".join(body.split()))
        text = " ".join(sentences[:3]).strip() or "No content."
        return Generation(
            text=text, model=self.name, prompt_tokens=len(prompt.split()), output_tokens=len(text.split())
        )


# --------------------------------------------------------------------------- ollama


def _raise_for(resp: httpx.Response, what: str) -> None:
    if resp.status_code < 400:
        return
    detail = resp.text[:300]
    # 404 = model not pulled. That is an operator fix, not bad input: keep it retryable so the
    # task survives until someone runs `ollama pull`, and dead-letters only after max attempts.
    if resp.status_code == 404 or resp.status_code >= 500 or resp.status_code == 429:
        raise TransientError(f"ollama {what}: HTTP {resp.status_code}: {detail}")
    raise PermanentError(f"ollama {what}: HTTP {resp.status_code}: {detail}")


async def _post(
    client: httpx.AsyncClient, path: str, body: dict, what: str, timeout_s: float | None = None
) -> dict:
    try:
        if timeout_s is None:
            resp = await client.post(path, json=body)
        else:
            resp = await client.post(path, json=body, timeout=timeout_s)
    except httpx.TimeoutException as exc:
        raise TransientError(f"ollama {what}: timeout") from exc
    except httpx.TransportError as exc:
        raise TransientError(f"ollama {what}: {exc.__class__.__name__}: {exc}") from exc
    _raise_for(resp, what)
    return resp.json()


class OllamaEmbedder:
    # nomic-embed-text is trained with task prefixes; using them measurably improves retrieval.
    PREFIXES = {"nomic-embed-text": ("search_document: ", "search_query: ")}

    def __init__(self, client: httpx.AsyncClient, model: str, dim: int | None = None):
        self._client = client
        self.name = model
        self.dim = dim or 0  # discovered on first call if unknown
        base = model.split(":", 1)[0]
        self._doc_prefix, self._query_prefix = self.PREFIXES.get(base, ("", ""))

    async def _embed(self, inputs: list[str]) -> list[list[float]]:
        data = await _post(self._client, "/api/embed", {"model": self.name, "input": inputs}, "embed")
        vecs = data.get("embeddings")
        if not isinstance(vecs, list) or len(vecs) != len(inputs):
            raise TransientError("ollama embed: malformed response")
        self.dim = len(vecs[0]) if vecs else self.dim
        return vecs

    async def probe_dim(self) -> int:
        if not self.dim:
            await self._embed(["dimension probe"])
        return self.dim

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return await self._embed([self._doc_prefix + t for t in texts])

    async def embed_query(self, text: str) -> list[float]:
        return (await self._embed([self._query_prefix + text]))[0]


class OllamaLLM:
    def __init__(
        self,
        client: httpx.AsyncClient,
        model: str,
        *,
        num_ctx: int = 4096,
        max_tokens: int = 400,
        temperature: float = 0.2,
        keep_alive: str = "30m",
        timeout_s: float | None = None,
    ):
        self._client = client
        self.name = model
        self._timeout = timeout_s
        self._options = {"num_ctx": num_ctx, "num_predict": max_tokens, "temperature": temperature}
        self._keep_alive = keep_alive

    async def generate(self, prompt: str, system: str = "") -> Generation:
        started = time.perf_counter()
        data = await _post(
            self._client,
            "/api/generate",
            {
                "model": self.name,
                "prompt": prompt,
                "system": system,
                "stream": False,
                "options": self._options,
                "keep_alive": self._keep_alive,
            },
            "generate",
            self._timeout,
        )
        text = str(data.get("response", "")).strip()
        if not text:
            raise TransientError("ollama generate: empty response")
        return Generation(
            text=text,
            model=self.name,
            prompt_tokens=int(data.get("prompt_eval_count") or 0),
            output_tokens=int(data.get("eval_count") or 0),
            seconds=time.perf_counter() - started,
            decode_seconds=int(data.get("eval_duration") or 0) / 1e9,  # Ollama reports nanoseconds
        )
