import uuid

from sqlalchemy import update

from app.models import OutboxEvent, Task, TaskStatus
from tests.conftest import PDF_BYTES, register_and_login


async def scrape(client) -> str:
    r = await client.get("/metrics")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    return r.text


def sample(text: str, name: str, **labels) -> float | None:
    for line in text.splitlines():
        if line.startswith(name) and all(f'{k}="{v}"' in line for k, v in labels.items()):
            return float(line.rsplit(" ", 1)[1])
    return None


async def test_requests_are_counted_by_route_template_not_raw_path(ctx):
    c = ctx["client"]
    h = await register_and_login(c)
    for _ in range(3):
        await c.get(f"/v1/tasks/{uuid.uuid4()}", headers=h)  # 404s, each with a different raw path
    text = await scrape(c)
    assert sample(text, "gateway_http_requests_total", route="/v1/tasks/{task_id}", status="404") == 3
    assert "/v1/tasks/" + str(uuid.uuid4())[:4] not in text  # no per-id label explosion
    assert sample(text, "gateway_http_request_duration_seconds_count", route="/v1/tasks/{task_id}") == 3


async def test_unknown_paths_collapse_into_one_label(ctx):
    c = ctx["client"]
    for i in range(5):
        await c.get(f"/nope/{i}")
    text = await scrape(c)
    assert sample(text, "gateway_http_requests_total", route="unmatched", status="404") == 5


async def test_scrapes_are_not_counted_and_stream_is_excluded(ctx):
    c = ctx["client"]
    await scrape(c)
    text = await scrape(c)
    assert 'route="/metrics"' not in text
    assert 'route="/v1/tasks/stream"' not in text


async def test_db_gauges_reflect_tasks_and_outbox(ctx):
    c, sm = ctx["client"], ctx["sessionmaker"]
    h = await register_and_login(c)
    up = await c.post("/v1/documents", headers=h, files={"file": ("a.pdf", PDF_BYTES, "application/pdf")})
    doc_id = up.json()["id"]
    for i in range(3):
        r = await c.post(
            "/v1/tasks",
            headers={**h, "Idempotency-Key": f"k{i}"},
            json={"document_id": doc_id, "type": "summarize"},
        )
        assert r.status_code == 202
    async with sm() as s:  # pretend the worker finished one
        first = (await s.execute(Task.__table__.select().limit(1))).first()
        await s.execute(update(Task).where(Task.id == first.id).values(status=TaskStatus.COMPLETED))
        await s.commit()

    await ctx["app"].state.metrics.refresh_db(sm)
    text = await scrape(c)
    assert sample(text, "nexus_tasks", status="completed") == 1
    assert sample(text, "nexus_tasks", status="pending") == 2
    assert sample(text, "nexus_tasks", status="failed") == 0  # zeros are emitted
    assert sample(text, "nexus_outbox_pending") == 3
    assert sample(text, "nexus_outbox_oldest_pending_seconds") >= 0

    async with sm() as s:  # relay publishes everything
        from datetime import UTC, datetime

        await s.execute(update(OutboxEvent).values(published_at=datetime.now(UTC)))
        await s.commit()
    await ctx["app"].state.metrics.refresh_db(sm)
    text = await scrape(c)
    assert sample(text, "nexus_outbox_pending") == 0
    assert sample(text, "nexus_outbox_oldest_pending_seconds") == 0
