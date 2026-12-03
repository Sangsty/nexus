import os

os.environ.setdefault("NEXUS_JWT_SECRET", "test-secret-test-secret-test-secret")

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.db import Base, get_engine, get_sessionmaker, init_engine
from app.main import create_app
from app.ratelimit import InMemoryRateLimiter
from app.storage import InMemoryObjectStore

PDF_BYTES = b"%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF"


@pytest.fixture
async def ctx(tmp_path):
    get_settings.cache_clear()
    init_engine(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    async with get_engine().begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    store = InMemoryObjectStore()
    app = create_app(store=store)
    app.state.store = store  # ASGITransport doesn't run lifespan; wire state directly
    app.state.rate_limiter = InMemoryRateLimiter()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield {"client": client, "store": store, "sessionmaker": get_sessionmaker(), "app": app}
    await get_engine().dispose()


async def register_and_login(client: AsyncClient, email: str = "jai@example.com") -> dict:
    r = await client.post("/v1/auth/register", json={"email": email, "password": "s3cure-pass"})
    assert r.status_code == 201, r.text
    r = await client.post("/v1/auth/token", data={"username": email, "password": "s3cure-pass"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


async def upload_pdf(client: AsyncClient, headers: dict, data: bytes = PDF_BYTES) -> dict:
    r = await client.post(
        "/v1/documents", headers=headers, files={"file": ("report.pdf", data, "application/pdf")}
    )
    assert r.status_code in (200, 201), r.text
    return r.json()
