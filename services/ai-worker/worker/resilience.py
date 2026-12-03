"""LLM resilience: a circuit breaker around the primary model and a fallback model.

Why both: retries alone keep hammering a model server that is down or overloaded, and every task
pays the full timeout first. The breaker stops calling the primary after repeated failures, sends
traffic to a smaller fallback model meanwhile, and probes the primary again after a cooldown.
"""

import logging
import time
from collections.abc import Callable

from worker.errors import PermanentError, TransientError
from worker.providers import LLM, Generation

log = logging.getLogger("nexus.ai.resilience")

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"


class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 3,
        cooldown_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        on_change: Callable[[str], None] | None = None,
    ):
        self.failure_threshold = failure_threshold
        self.cooldown_s = cooldown_s
        self._clock = clock
        self._on_change = on_change
        self._failures = 0
        self._opened_at = 0.0
        self._state = CLOSED

    @property
    def state(self) -> str:
        if self._state == OPEN and self._clock() - self._opened_at >= self.cooldown_s:
            self._set(HALF_OPEN)
        return self._state

    def allow(self) -> bool:
        """Closed: allow. Open: reject until the cooldown passes. Half-open: allow a probe."""
        return self.state != OPEN

    def record_success(self) -> None:
        self._failures = 0
        if self._state != CLOSED:
            self._set(CLOSED)

    def record_failure(self) -> None:
        self._failures += 1
        if self._state == HALF_OPEN or self._failures >= self.failure_threshold:
            self._opened_at = self._clock()
            self._set(OPEN)

    def _set(self, state: str) -> None:
        if state != self._state:
            log.warning("circuit %s -> %s", self._state, state)
            self._state = state
            if self._on_change:
                self._on_change(state)


class FallbackLLM:
    """Primary model behind a breaker; on a transient failure (or an open breaker) use the fallback.
    Permanent errors (a bad request) are not retried on another model."""

    def __init__(
        self,
        primary: LLM,
        fallback: LLM | None,
        breaker: CircuitBreaker,
        on_fallback: Callable[[str], None] | None = None,
    ):
        self.primary = primary
        self.fallback = fallback
        self.breaker = breaker
        self.name = primary.name  # results are cached under the primary model's name
        self._on_fallback = on_fallback

    async def generate(self, prompt: str, system: str = "") -> Generation:
        if self.breaker.allow():
            try:
                gen = await self.primary.generate(prompt, system)
            except TransientError as exc:
                self.breaker.record_failure()
                return await self._use_fallback(prompt, system, "primary_error", exc)
            except PermanentError:
                raise
            self.breaker.record_success()
            return gen
        return await self._use_fallback(
            prompt, system, "circuit_open", TransientError("primary circuit open")
        )

    async def _use_fallback(self, prompt: str, system: str, reason: str, cause: Exception) -> Generation:
        if self.fallback is None:
            raise cause
        log.warning("using fallback model %s (%s): %s", self.fallback.name, reason, cause)
        if self._on_fallback:
            self._on_fallback(reason)
        return await self.fallback.generate(prompt, system)
