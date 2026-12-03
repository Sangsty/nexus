"""Prometheus metrics. Each Metrics instance owns its registry, so tests stay isolated."""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

# CPU LLM calls range from ~1 s to several minutes.
_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 40, 80, 160, 320, 640)


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.events = Counter(
            "ai_events_total", "Events handled, by outcome", ["result"], registry=r
        )  # ok | duplicate | retry_scheduled | dead_lettered | skipped
        self.tasks = Counter("ai_tasks_total", "Completed tasks by type", ["type"], registry=r)
        self.stage_seconds = Histogram(
            "ai_stage_seconds", "Time per pipeline stage", ["stage"], buckets=_BUCKETS, registry=r
        )
        self.llm_tokens = Counter("ai_llm_tokens_total", "LLM tokens", ["model", "kind"], registry=r)
        self.embedding_cache = Counter(
            "ai_embedding_cache_total", "Document index reused vs built", ["result"], registry=r
        )
        self.in_flight = Gauge("ai_in_flight", "Tasks being processed", registry=r)
        self.cache = Counter("ai_result_cache_total", "Result cache lookups", ["result"], registry=r)
        self.cache_errors = Counter("ai_result_cache_errors_total", "Redis failures (fail-open)", registry=r)
        self.llm_fallback = Counter(
            "ai_llm_fallback_total", "Calls served by the fallback model", ["reason"], registry=r
        )
        self.circuit_open = Gauge(
            "ai_llm_circuit_open", "1 while the primary model's breaker is open", registry=r
        )

    def serve(self, port: int) -> None:
        start_http_server(port, registry=self.registry)
