"""Circuit breaker + fallback model, and how results record which model answered."""

import pytest

from tests.conftest import Env
from worker.errors import PermanentError, TransientError
from worker.providers import FakeLLM, Generation
from worker.resilience import CLOSED, HALF_OPEN, OPEN, CircuitBreaker, FallbackLLM


class Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


class ScriptedLLM(FakeLLM):
    def __init__(self, name: str, fail_with: Exception | None = None):
        self.name = name
        self.fail_with = fail_with
        self.calls = 0

    async def generate(self, prompt: str, system: str = "") -> Generation:
        self.calls += 1
        if self.fail_with:
            raise self.fail_with
        g = await super().generate(prompt, system)
        return Generation(text=g.text, model=self.name, output_tokens=g.output_tokens)


def test_breaker_opens_after_threshold_and_half_opens_after_cooldown():
    clock, states = Clock(), []
    b = CircuitBreaker(failure_threshold=3, cooldown_s=60, clock=clock, on_change=states.append)
    for _ in range(2):
        b.record_failure()
    assert b.state == CLOSED and b.allow()
    b.record_failure()
    assert b.state == OPEN and not b.allow()

    clock.t = 59
    assert not b.allow()
    clock.t = 60
    assert b.state == HALF_OPEN and b.allow()  # one probe allowed

    b.record_failure()  # probe failed -> open again, new cooldown
    assert b.state == OPEN
    clock.t = 120
    assert b.allow()
    b.record_success()
    assert b.state == CLOSED
    assert states == [OPEN, HALF_OPEN, OPEN, HALF_OPEN, CLOSED]


def test_success_resets_the_failure_count():
    b = CircuitBreaker(failure_threshold=3, clock=Clock())
    b.record_failure()
    b.record_failure()
    b.record_success()
    b.record_failure()
    b.record_failure()
    assert b.state == CLOSED


async def test_transient_primary_failure_uses_fallback():
    primary = ScriptedLLM("llama3.2:3b", TransientError("timeout"))
    fallback = ScriptedLLM("qwen2.5:1.5b")
    reasons = []
    llm = FallbackLLM(primary, fallback, CircuitBreaker(3, clock=Clock()), on_fallback=reasons.append)

    g = await llm.generate("<<<Some text.>>>")
    assert g.model == "qwen2.5:1.5b"
    assert reasons == ["primary_error"]


async def test_open_circuit_skips_the_primary_entirely():
    clock = Clock()
    primary = ScriptedLLM("llama3.2:3b", TransientError("down"))
    fallback = ScriptedLLM("qwen2.5:1.5b")
    llm = FallbackLLM(primary, fallback, CircuitBreaker(2, cooldown_s=60, clock=clock))

    for _ in range(5):
        await llm.generate("<<<x.>>>")
    assert primary.calls == 2  # breaker opened after 2 failures; 3 calls went straight to fallback
    assert fallback.calls == 5

    clock.t = 60
    primary.fail_with = None  # primary recovered
    g = await llm.generate("<<<x.>>>")
    assert g.model == "llama3.2:3b"
    assert llm.breaker.state == CLOSED


async def test_permanent_errors_are_not_retried_on_the_fallback():
    primary = ScriptedLLM("p", PermanentError("bad request"))
    fallback = ScriptedLLM("f")
    llm = FallbackLLM(primary, fallback, CircuitBreaker(3, clock=Clock()))
    with pytest.raises(PermanentError):
        await llm.generate("x")
    assert fallback.calls == 0


async def test_without_fallback_the_transient_error_propagates():
    llm = FallbackLLM(ScriptedLLM("p", TransientError("down")), None, CircuitBreaker(3, clock=Clock()))
    with pytest.raises(TransientError):
        await llm.generate("x")


async def test_fallback_answers_are_recorded_and_never_cached():
    primary = ScriptedLLM("llama3.2:3b", TransientError("timeout"))
    llm = FallbackLLM(primary, ScriptedLLM("qwen2.5:1.5b"), CircuitBreaker(3, clock=Clock()))
    env = await Env(llm=llm).setup()

    ev = env.event("qa", {"question": "Who approves refunds above 4500 rupees?"})
    assert await env.processor.handle(env.message(ev)) == "ok"
    result = env.result(ev["data"]["task_id"])
    assert result["model"] == "qwen2.5:1.5b"
    assert result["llm_fallback_used"] is True
    assert env.cache.data == {}  # degraded answer not pinned in the cache
