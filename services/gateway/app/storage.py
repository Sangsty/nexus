"""Object storage abstraction. S3ObjectStore talks to MinIO locally and AWS S3 in the cloud."""

from typing import Protocol

from starlette.concurrency import run_in_threadpool

from app.config import Settings


class ObjectStore(Protocol):
    async def put(self, key: str, data: bytes, content_type: str) -> None: ...
    async def get(self, key: str) -> bytes: ...


class S3ObjectStore:
    def __init__(self, settings: Settings):
        import boto3

        self._bucket = settings.s3_bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            region_name=settings.s3_region,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
        )

    async def put(self, key: str, data: bytes, content_type: str) -> None:
        # boto3 is blocking; keep it off the event loop.
        await run_in_threadpool(
            self._client.put_object, Bucket=self._bucket, Key=key, Body=data, ContentType=content_type
        )

    async def get(self, key: str) -> bytes:
        obj = await run_in_threadpool(self._client.get_object, Bucket=self._bucket, Key=key)
        return obj["Body"].read()


class InMemoryObjectStore:
    """Used in tests."""

    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, str]] = {}

    async def put(self, key: str, data: bytes, content_type: str) -> None:
        self.objects[key] = (data, content_type)

    async def get(self, key: str) -> bytes:
        return self.objects[key][0]
