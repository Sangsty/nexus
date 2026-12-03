"""The AI work for one task: index the document's chunks, then summarise / answer / report.

CPU budget matters here: a 3B model on a laptop CPU produces ~10 tokens/s, so every LLM call
costs seconds. Short documents are summarised in one call; long ones use map-reduce over at most
`summary_max_map_chunks` evenly spaced chunks, and the result records that it was sampled.
"""

import json
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from worker.errors import PermanentError
from worker.providers import LLM, Embedder, Generation
from worker.vectors import Chunk, Hit, VectorIndex

# Bump when prompts change: cached results from older prompts are then ignored.
PROMPT_VERSION = "2"

SYSTEM = "You are a precise analyst. Use only the provided text. Never invent facts."

SUMMARY_PROMPT = """Summarise the document below in 5-7 sentences. Cover its purpose, main points and any \
concrete numbers or decisions.

Document:
<<<{text}>>>"""

MAP_PROMPT = """Summarise this excerpt in 2-3 sentences, keeping concrete facts and numbers.

Excerpt:
<<<{text}>>>"""

REDUCE_SUMMARY_PROMPT = """These are summaries of consecutive parts of one document. \
Combine them into a single summary of 5-7 sentences without repeating yourself.

Part summaries:
<<<{text}>>>"""

REPORT_PROMPT = """Write a structured report on the document using exactly these Markdown sections:
## Overview
(2-3 sentences)
## Key points
(4-6 bullet points with concrete facts)
## Risks and open questions
(2-4 bullet points; write "None stated" if the text has none)

Source:
<<<{text}>>>"""

QA_PROMPT = """Answer the question using only the numbered context passages.

Rules:
- Reply with one or two complete sentences that state the answer itself (the name, number, day or rule).
- End with the passage numbers you used, like [2].
- If the passages do not contain the answer, reply exactly: The document does not say.

Example of the format (unrelated topic):
Question: What colour are the office walls?
Answer: The office walls are painted pale green [3].

Context passages:
<<<{text}>>>

Question: {question}
Answer:"""

QA_RETRY_PROMPT = """{previous_prompt} {previous_answer}

That reply only contained a citation. Rewrite it as a complete sentence that states the answer itself, \
followed by the citation.
Answer:"""

NOT_FOUND = "The document does not say."

_CITATION = re.compile(r"\[\d+\]")


def is_citation_only(answer: str) -> bool:
    """Small models sometimes copy the citation format and drop the answer ("[1]")."""
    return re.search(r"[A-Za-z0-9]", _CITATION.sub("", answer)) is None


@dataclass
class Usage:
    calls: int = 0
    prompt_tokens: int = 0
    output_tokens: int = 0
    seconds: float = 0.0
    decode_seconds: float = 0.0
    model: str = ""
    models: set[str] = field(default_factory=set)

    def add(self, g: Generation) -> None:
        self.calls += 1
        self.prompt_tokens += g.prompt_tokens
        self.output_tokens += g.output_tokens
        self.seconds += g.seconds
        self.decode_seconds += g.decode_seconds
        self.model = g.model
        self.models.add(g.model)

    @property
    def tokens_per_second(self) -> float | None:
        """Generation speed (output tokens / decode time), excluding prompt processing."""
        t = self.decode_seconds or self.seconds
        return round(self.output_tokens / t, 2) if t and self.output_tokens else None


@dataclass
class Outcome:
    result: dict
    timings_ms: dict[str, int] = field(default_factory=dict)
    usage: Usage = field(default_factory=Usage)
    embedding_cached: bool = False


def parse_chunks(raw: bytes) -> list[Chunk]:
    chunks: list[Chunk] = []
    try:
        for line in raw.decode("utf-8").splitlines():
            if line.strip():
                obj = json.loads(line)
                chunks.append(Chunk(index=int(obj["index"]), text=str(obj["text"])))
    except (ValueError, KeyError, TypeError) as exc:
        raise PermanentError(f"malformed chunks.jsonl: {exc}") from exc
    if not chunks:
        raise PermanentError("document has no chunks")
    return sorted(chunks, key=lambda c: c.index)


def sample_evenly[T](items: list[T], n: int) -> list[T]:
    if len(items) <= n:
        return list(items)
    step = (len(items) - 1) / (n - 1) if n > 1 else 0
    return [items[round(i * step)] for i in range(n)]


def word_count(text: str) -> int:
    return len(text.split())


class Pipeline:
    def __init__(
        self,
        embedder: Embedder,
        llm: LLM,
        index: VectorIndex,
        *,
        embed_batch_size: int = 16,
        qa_top_k: int = 4,
        single_pass_words: int = 1500,
        max_map_chunks: int = 6,
    ):
        self.embedder = embedder
        self.llm = llm
        self.index = index
        self.embed_batch_size = embed_batch_size
        self.qa_top_k = qa_top_k
        self.single_pass_words = single_pass_words
        self.max_map_chunks = max_map_chunks

    # ------------------------------------------------------------------ indexing

    async def ensure_indexed(self, owner_id: str, document_id: str, chunks: list[Chunk]) -> bool:
        """Embed and upsert the chunks unless the document is already fully indexed.
        Returns True if the existing index was reused (no embedding calls made)."""
        if await self.index.count(owner_id, document_id) >= len(chunks):
            return True
        for start in range(0, len(chunks), self.embed_batch_size):
            batch = chunks[start : start + self.embed_batch_size]
            vectors = await self.embedder.embed_documents([c.text for c in batch])
            await self.index.upsert(owner_id, document_id, batch, vectors)
        return False

    # ------------------------------------------------------------------ tasks

    async def run(
        self,
        task_type: str,
        owner_id: str,
        document_id: str,
        chunks: list[Chunk],
        load_text: Callable[[], Awaitable[str]],
        params: dict,
        on_stage: Callable[[str], Awaitable[None]] | None = None,
    ) -> Outcome:
        timings: dict[str, int] = {}

        async def stage(name: str) -> None:
            if on_stage:
                await on_stage(name)

        await stage("embedding")
        t0 = time.perf_counter()
        cached = await self.ensure_indexed(owner_id, document_id, chunks)
        timings["embed"] = _ms(t0)

        await stage("generating")
        usage = Usage()
        if task_type == "qa":
            result = await self._qa(owner_id, document_id, str(params["question"]).strip(), usage, timings)
        elif task_type in ("summarize", "report"):
            t1 = time.perf_counter()
            result = await self._summarize(task_type, chunks, load_text, usage)
            timings["generate"] = _ms(t1)
        else:
            raise PermanentError(f"unknown task type {task_type!r}")
        return Outcome(result=result, timings_ms=timings, usage=usage, embedding_cached=cached)

    async def _qa(self, owner_id: str, document_id: str, question: str, usage: Usage, timings: dict) -> dict:
        t0 = time.perf_counter()
        qvec = await self.embedder.embed_query(question)
        hits = await self.index.search(owner_id, document_id, qvec, self.qa_top_k)
        timings["retrieve"] = _ms(t0)
        if not hits:
            return {"question": question, "answer": NOT_FOUND, "sources": []}

        context = "\n\n".join(f"[{i}] {h.text}" for i, h in enumerate(hits, start=1))
        t1 = time.perf_counter()
        prompt = QA_PROMPT.format(text=context, question=question)
        gen = await self.llm.generate(prompt, SYSTEM)
        usage.add(gen)
        if is_citation_only(gen.text):  # validate the output; one corrective retry
            gen = await self.llm.generate(
                QA_RETRY_PROMPT.format(previous_prompt=prompt, previous_answer=gen.text), SYSTEM
            )
            usage.add(gen)
        timings["generate"] = _ms(t1)
        if gen.text.lower().startswith(NOT_FOUND.lower().rstrip(".")):
            # Small models sometimes append citations to the refusal ("... [1-6]"); keep it exact.
            return {"question": question, "answer": NOT_FOUND, "sources": []}
        return {
            "question": question,
            "answer": gen.text,
            "sources": [_source(i, h) for i, h in enumerate(hits, 1)],
        }

    async def _summarize(
        self, task_type: str, chunks: list[Chunk], load_text: Callable[[], Awaitable[str]], usage: Usage
    ) -> dict:
        final_prompt = REPORT_PROMPT if task_type == "report" else SUMMARY_PROMPT
        text = await load_text()
        total_words = word_count(text)

        if total_words <= self.single_pass_words:
            gen = await self.llm.generate(final_prompt.format(text=text), SYSTEM)
            usage.add(gen)
            strategy, used = "single_pass", len(chunks)
        else:
            picked = sample_evenly(chunks, self.max_map_chunks)
            partials = []
            for c in picked:  # sequential on purpose: parallel calls just queue on one CPU
                g = await self.llm.generate(MAP_PROMPT.format(text=c.text), SYSTEM)
                usage.add(g)
                partials.append(g.text)
            joined = "\n".join(f"- {p}" for p in partials)
            reduce_prompt = REPORT_PROMPT if task_type == "report" else REDUCE_SUMMARY_PROMPT
            gen = await self.llm.generate(reduce_prompt.format(text=joined), SYSTEM)
            usage.add(gen)
            strategy, used = "map_reduce", len(picked)

        key = "report_markdown" if task_type == "report" else "summary"
        return {
            key: gen.text,
            "strategy": strategy,
            "chunks_used": used,
            "chunks_total": len(chunks),
            "words": total_words,
        }


def _source(n: int, h: Hit) -> dict:
    snippet = " ".join(h.text.split())
    return {
        "ref": n,
        "chunk_index": h.chunk_index,
        "score": round(h.score, 4),
        "snippet": snippet[:280] + ("..." if len(snippet) > 280 else ""),
        "text": h.text,  # full passage, so clients can show and verify the citation
    }


def _ms(t0: float) -> int:
    return int((time.perf_counter() - t0) * 1000)
