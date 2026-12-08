"""Nexus API gateway."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from app.config import get_settings
from app.db import get_engine, init_engine
from app.ratelimit import RateLimiter, RedisRateLimiter
from app.routers import auth, documents, tasks
from app.storage import ObjectStore, S3ObjectStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def create_app(store: ObjectStore | None = None, rate_limiter: RateLimiter | None = None) -> FastAPI:
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_engine(settings.database_url)
        app.state.store = store or S3ObjectStore(settings)
        await app.state.store.ensure_bucket()
        app.state.rate_limiter = rate_limiter or (
            RedisRateLimiter(settings.redis_url) if settings.rate_limit_enabled else None
        )
        yield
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
    app.include_router(auth.router)
    app.include_router(documents.router)
    app.include_router(tasks.router)

    @app.get("/healthz", tags=["ops"])
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz", tags=["ops"])
    async def readyz() -> dict:
        async with get_engine().connect() as conn:
            await conn.execute(text("SELECT 1"))
        return {"status": "ready"}

    return app


app = create_app()
