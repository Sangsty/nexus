"""Prometheus metrics for the gateway.

* HTTP request count and latency, labelled by the route *template* (``/v1/tasks/{task_id}``), never
  the raw path, so the label set stays bounded. Implemented as a pure ASGI middleware: Starlette's
  ``BaseHTTPMiddleware`` buffers and breaks streaming responses, and the SSE endpoint must stream.
* Database-derived gauges (tasks per status, outbox backlog and age), refreshed by a background task
  every few seconds instead of querying Postgres inside every scrape.
"""

import asyncio
import logging
import time
from datetime import UTC, datetime

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.models import OutboxEvent, Task, TaskStatus

log = logging.getLogger("nexus.metrics")

# Fast API calls (ms) up to slow uploads (seconds).
_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
# Long-lived or self-referential endpoints must not pollute latency histograms.
_SKIP = {"/metrics", "/v1/tasks/stream"}


class GatewayMetrics:
    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.requests = Counter(
            "gateway_http_requests_total", "HTTP requests", ["method", "route", "status"], registry=r
        )
        self.duration = Histogram(
            "gateway_http_request_duration_seconds",
            "HTTP request latency",
            ["method", "route"],
            buckets=_BUCKETS,
            registry=r,
        )
        self.in_flight = Gauge("gateway_http_in_flight", "Requests being served", registry=r)
        self.tasks = Gauge("nexus_tasks", "Tasks currently in each status", ["status"], registry=r)
        self.outbox_pending = Gauge(
            "nexus_outbox_pending", "Outbox events not yet published to Kafka", registry=r
        )
        self.outbox_oldest = Gauge(
            "nexus_outbox_oldest_pending_seconds", "Age of the oldest unpublished outbox event", registry=r
        )

    def render(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST

    async def refresh_db(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        async with sessionmaker() as session:
            rows = await session.execute(select(Task.status, func.count()).group_by(Task.status))
            counts = dict(rows.all())
            unpublished = select(func.count(), func.min(OutboxEvent.created_at)).where(
                OutboxEvent.published_at.is_(None)
            )
            pending = (await session.execute(unpublished)).one()
        for status in TaskStatus:  # emit zeros too, so a drained state is a flat line and not a gap
            self.tasks.labels(status.value).set(counts.get(status, 0))
        self.outbox_pending.set(pending[0])
        oldest = pending[1]
        if oldest is None:
            self.outbox_oldest.set(0)
        else:
            if oldest.tzinfo is None:
                oldest = oldest.replace(tzinfo=UTC)
            self.outbox_oldest.set(max(0.0, (datetime.now(UTC) - oldest).total_seconds()))

    async def run_db_refresher(
        self, sessionmaker: async_sessionmaker[AsyncSession], every_s: float = 5.0
    ) -> None:
        while True:
            try:
                await self.refresh_db(sessionmaker)
            except Exception:
                log.exception("metrics refresh failed")  # never let observability take the API down
            await asyncio.sleep(every_s)


class MetricsMiddleware:
    def __init__(self, app: ASGIApp, metrics: GatewayMetrics):
        self.app = app
        self.metrics = metrics

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in _SKIP:
            await self.app(scope, receive, send)
            return
        status = 500  # if the app raises before responding, count it as a 500
        started = time.perf_counter()
        self.metrics.in_flight.inc()

        async def send_wrapper(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            self.metrics.in_flight.dec()
            route = getattr(scope.get("route"), "path", None) or "unmatched"
            method = scope["method"]
            self.metrics.requests.labels(method, route, str(status)).inc()
            self.metrics.duration.labels(method, route).observe(time.perf_counter() - started)
