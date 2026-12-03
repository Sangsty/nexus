"""Nexus API gateway."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import text

from app.config import get_settings
from app.db import get_engine, init_engine
from app.routers import auth, documents, tasks
from app.storage import ObjectStore, S3ObjectStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def create_app(store: ObjectStore | None = None) -> FastAPI:
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_engine(settings.database_url)
        app.state.store = store or S3ObjectStore(settings)
        await app.state.store.ensure_bucket()
        yield
        await get_engine().dispose()

    app = FastAPI(
        title="Nexus API Gateway",
        version="0.1.0",
        description="Distributed AI document-processing platform. Tasks are accepted "
        "asynchronously and processed by workers via Kafka.",
        lifespan=lifespan,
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
