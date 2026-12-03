"""Event envelope shared with the gateway (app/events.py) and the Go extractor (internal/event)."""

import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from worker.errors import PermanentError

SCHEMA_VERSION = 1

DOCUMENT_EXTRACTED = "document.extracted"
TASK_COMPLETED = "task.completed"
TASK_DEAD_LETTERED = "task.dead_lettered"
TASK_RETRY = "task.retry"

TASK_TYPES = ("summarize", "qa", "report")


def make_envelope(event_type: str, data: dict) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": SCHEMA_VERSION,
        "occurred_at": datetime.now(UTC).isoformat(),
        "data": data,
    }


@dataclass(frozen=True)
class Envelope:
    event_id: str
    event_type: str
    data: dict


def parse_envelope(raw: bytes) -> Envelope:
    try:
        obj = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise PermanentError(f"invalid JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise PermanentError("envelope is not an object")
    for key in ("event_id", "event_type", "data"):
        if not obj.get(key):
            raise PermanentError(f"envelope missing {key}")
    if obj.get("schema_version") != SCHEMA_VERSION:
        raise PermanentError(f"unsupported schema_version {obj.get('schema_version')!r}")
    if not isinstance(obj["data"], dict):
        raise PermanentError("envelope data is not an object")
    return Envelope(str(obj["event_id"]), str(obj["event_type"]), obj["data"])


@dataclass(frozen=True)
class DocumentExtracted:
    task_id: str
    owner_id: str
    document_id: str
    type: str
    chunks_key: str
    text_key: str
    num_chunks: int
    params: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_data(cls, data: dict) -> "DocumentExtracted":
        required = ("task_id", "owner_id", "document_id", "type", "chunks_key", "text_key")
        missing = [k for k in required if not data.get(k)]
        if missing:
            raise PermanentError(f"document.extracted missing {', '.join(missing)}")
        for k in ("task_id", "owner_id", "document_id"):
            try:
                uuid.UUID(str(data[k]))
            except ValueError as exc:
                raise PermanentError(f"{k} is not a UUID") from exc
        if data["type"] not in TASK_TYPES:
            raise PermanentError(f"unknown task type {data['type']!r}")
        params = data.get("params") or {}
        if not isinstance(params, dict):
            raise PermanentError("params is not an object")
        if data["type"] == "qa" and not str(params.get("question", "")).strip():
            raise PermanentError("qa task without params.question")
        return cls(
            task_id=str(data["task_id"]),
            owner_id=str(data["owner_id"]),
            document_id=str(data["document_id"]),
            type=str(data["type"]),
            chunks_key=str(data["chunks_key"]),
            text_key=str(data["text_key"]),
            num_chunks=int(data.get("num_chunks") or 0),
            params=params,
        )
