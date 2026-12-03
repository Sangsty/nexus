"""Workers (Go extractor, Python AI worker) write task statuses with raw SQL. Every status they can
write must be loadable by the gateway's model, or GET /v1/tasks/{id} fails with a 500."""

import pathlib
import re

import pytest
from sqlalchemy import text

from app.models import TaskStatus
from tests.conftest import register_and_login, upload_pdf

ROOT = pathlib.Path(__file__).resolve().parents[3]
WORKER_SOURCES = [
    *(ROOT / "services/extractor/internal/repo").glob("*.go"),
    *(ROOT / "services/ai-worker/worker").glob("*.py"),
]


def statuses_written_by_workers() -> set[str]:
    found: set[str] = set()
    for path in WORKER_SOURCES:
        if path.name.endswith("_test.go"):
            continue
        src = path.read_text()
        found |= set(re.findall(r"status\s*=\s*'([a-z_]+)'", src))
        found |= set(re.findall(r"set_stage\([^,]+,\s*\"([a-z_]+)\"", src))
        found |= set(re.findall(r'stage\("([a-z_]+)"\)', src))
    return found


def test_worker_statuses_are_known_to_the_gateway():
    written = statuses_written_by_workers()
    assert {"extracting", "extracted", "embedding", "generating", "completed", "dead_lettered"} <= written
    assert written <= {s.value for s in TaskStatus}, written - {s.value for s in TaskStatus}


@pytest.mark.parametrize("status", sorted(s.value for s in TaskStatus))
async def test_task_readable_in_every_status(ctx, status):
    c = ctx["client"]
    headers = await register_and_login(c)
    doc = await upload_pdf(c, headers)
    task_id = (
        await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "summarize"})
    ).json()["id"]
    async with ctx["sessionmaker"]() as s:  # write it the way the workers do: raw SQL, plain string
        await s.execute(text("UPDATE tasks SET status = :s"), {"s": status})
        await s.commit()
    r = await c.get(f"/v1/tasks/{task_id}", headers=headers)
    assert r.status_code == 200, r.text
    assert r.json()["status"] == status
