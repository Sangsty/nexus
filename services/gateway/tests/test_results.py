"""GET /v1/tasks/{id}/result serves the AI worker's output once the task is completed."""

import json
import uuid

from app.models import Task, TaskStatus
from tests.conftest import register_and_login, upload_pdf


async def _task(ctx, email="jai@example.com"):
    c = ctx["client"]
    headers = await register_and_login(c, email)
    doc = await upload_pdf(c, headers)
    r = await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "summarize"})
    return c, headers, r.json()["id"]


async def _complete(ctx, task_id: str, result: dict) -> None:
    key = f"results/{task_id}.json"
    await ctx["store"].put(key, json.dumps(result).encode(), "application/json")
    async with ctx["sessionmaker"]() as s:
        task = await s.get(Task, uuid.UUID(task_id))
        task.status = TaskStatus.COMPLETED
        task.result_s3_key = key
        await s.commit()


async def test_result_conflicts_until_completed(ctx):
    c, headers, task_id = await _task(ctx)
    r = await c.get(f"/v1/tasks/{task_id}/result", headers=headers)
    assert r.status_code == 409
    assert "pending" in r.json()["detail"]


async def test_result_returned_when_completed(ctx):
    c, headers, task_id = await _task(ctx)
    await _complete(ctx, task_id, {"summary": "Short.", "model": "llama3.2:3b"})
    r = await c.get(f"/v1/tasks/{task_id}/result", headers=headers)
    assert r.status_code == 200
    assert r.json() == {"summary": "Short.", "model": "llama3.2:3b"}


async def test_result_is_owner_scoped(ctx):
    c, _, task_id = await _task(ctx)
    await _complete(ctx, task_id, {"summary": "secret"})
    other = await register_and_login(c, "mallory@example.com")
    r = await c.get(f"/v1/tasks/{task_id}/result", headers=other)
    assert r.status_code == 404
