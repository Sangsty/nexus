"""Nexus API gateway."""

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from app.config import get_settings
from app.db import get_engine, get_sessionmaker, init_engine
from app.metrics import GatewayMetrics, MetricsMiddleware
from app.ratelimit import RateLimiter, RedisRateLimiter
from app.routers import auth, documents, tasks
from app.storage import ObjectStore, S3ObjectStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def create_app(store: ObjectStore | None = None, rate_limiter: RateLimiter | None = None) -> FastAPI:
    settings = get_settings()
    metrics = GatewayMetrics()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_engine(settings.database_url)
        app.state.store = store or S3ObjectStore(settings)
        await app.state.store.ensure_bucket()
        app.state.rate_limiter = rate_limiter or (
            RedisRateLimiter(settings.redis_url) if settings.rate_limit_enabled else None
        )
        refresher = asyncio.create_task(metrics.run_db_refresher(get_sessionmaker()))
        yield
        refresher.cancel()
        if isinstance(app.state.rate_limiter, RedisRateLimiter):
            await app.state.rate_limiter.close()
        await get_engine().dispose()

    app = FastAPI(
        title="Nexus API Gateway",
        version="0.1.0",
        description="Distributed AI document-processing platform. Tasks are accepted "
        "asynchronously and processed by workers via Kafka.",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["Idempotent-Replayed", "Retry-After", "X-RateLimit-Limit", "X-RateLimit-Remaining"],
    )
    app.state.metrics = metrics
    # Added last so it is the outermost middleware and also times CORS and error responses.
    app.include_router(auth.router)
    app.include_router(documents.router)
    app.include_router(tasks.router)

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics() -> Response:
        body, content_type = metrics.render()
        return Response(body, media_type=content_type)

    @app.get("/healthz", tags=["ops"])
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz", tags=["ops"])
    async def readyz() -> dict:
        async with get_engine().connect() as conn:
            await conn.execute(text("SELECT 1"))
        return {"status": "ready"}

    app.add_middleware(MetricsMiddleware, metrics=metrics)
    return app


app = create_app()
