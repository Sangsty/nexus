"""Vector index on Qdrant.

- One collection per embedding model+dimension, so changing the model never mixes vector spaces.
- Point IDs are uuid5(document_id, chunk_index): re-indexing overwrites instead of duplicating,
  which makes the embedding step idempotent under Kafka redelivery.
- Every search filters on owner_id AND document_id: tenant isolation is enforced in the query,
  not trusted to the caller.
"""

import re
import uuid
from dataclasses import dataclass

from qdrant_client import AsyncQdrantClient, models

POINT_NAMESPACE = uuid.UUID("7d0c4a2e-5b1f-4c3e-9a57-2f4e0c1b9d11")


def point_id(document_id: str, chunk_index: int) -> str:
    return str(uuid.uuid5(POINT_NAMESPACE, f"{document_id}:{chunk_index}"))


def collection_name(prefix: str, model: str, dim: int) -> str:
    safe = re.sub(r"[^a-zA-Z0-9]+", "_", model).strip("_").lower()
    return f"{prefix}__{safe}__{dim}"


@dataclass(frozen=True)
class Chunk:
    index: int
    text: str


@dataclass(frozen=True)
class Hit:
    chunk_index: int
    text: str
    score: float


class VectorIndex:
    def __init__(self, client: AsyncQdrantClient, collection: str, dim: int):
        self._client = client
        self.collection = collection
        self.dim = dim

    async def ensure_collection(self) -> None:
        if await self._client.collection_exists(self.collection):
            return
        try:
            await self._client.create_collection(
                self.collection,
                vectors_config=models.VectorParams(size=self.dim, distance=models.Distance.COSINE),
            )
        except Exception:
            # Another replica created it between our check and create.
            if not await self._client.collection_exists(self.collection):
                raise
        for field in ("owner_id", "document_id"):
            await self._client.create_payload_index(
                self.collection, field_name=field, field_schema=models.PayloadSchemaType.KEYWORD
            )

    @staticmethod
    def _doc_filter(owner_id: str, document_id: str) -> models.Filter:
        return models.Filter(
            must=[
                models.FieldCondition(key="owner_id", match=models.MatchValue(value=owner_id)),
                models.FieldCondition(key="document_id", match=models.MatchValue(value=document_id)),
            ]
        )

    async def count(self, owner_id: str, document_id: str) -> int:
        res = await self._client.count(
            self.collection, count_filter=self._doc_filter(owner_id, document_id), exact=True
        )
        return res.count

    async def upsert(
        self, owner_id: str, document_id: str, chunks: list[Chunk], vectors: list[list[float]]
    ) -> None:
        points = [
            models.PointStruct(
                id=point_id(document_id, c.index),
                vector=v,
                payload={
                    "owner_id": owner_id,
                    "document_id": document_id,
                    "chunk_index": c.index,
                    "text": c.text,
                },
            )
            for c, v in zip(chunks, vectors, strict=True)
        ]
        await self._client.upsert(self.collection, points=points, wait=True)

    async def search(self, owner_id: str, document_id: str, vector: list[float], k: int) -> list[Hit]:
        res = await self._client.query_points(
            self.collection,
            query=vector,
            query_filter=self._doc_filter(owner_id, document_id),
            limit=k,
            with_payload=True,
        )
        return [
            Hit(chunk_index=int(p.payload["chunk_index"]), text=str(p.payload["text"]), score=float(p.score))
            for p in res.points
        ]
