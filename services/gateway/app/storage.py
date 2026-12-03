"""Object storage abstraction. S3ObjectStore talks to SeaweedFS locally and AWS S3 in the cloud
(same S3 API, switched by NEXUS_S3_ENDPOINT_URL)."""

import asyncio
import logging
from typing import Protocol

from starlette.concurrency import run_in_threadpool

from app.config import Settings

log = logging.getLogger("nexus.storage")


class ObjectStore(Protocol):
    async def ensure_bucket(self) -> None: ...
    async def put(self, key: str, data: bytes, content_type: str) -> None: ...
    async def get(self, key: str) -> bytes: ...


class S3ObjectStore:
    def __init__(self, settings: Settings):
        import boto3
        from botocore.config import Config

        self._bucket = settings.s3_bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            region_name=settings.s3_region,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            # Path-style URLs (http://host/bucket/key) work with local S3 servers;
            # virtual-host style would need DNS for bucket.host.
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}),
        )

    async def ensure_bucket(self, timeout_s: float = 60.0, interval_s: float = 2.0) -> None:
        """Create the bucket if missing. Retries while the storage server is still starting,
        so the gateway doesn't need a separate init container or a startup-order guarantee."""
        from botocore.exceptions import ClientError, EndpointConnectionError

        deadline = asyncio.get_running_loop().time() + timeout_s
        while True:
            try:
                await run_in_threadpool(self._client.head_bucket, Bucket=self._bucket)
                return
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code in ("404", "NoSuchBucket", "NotFound"):
                    try:
                        await run_in_threadpool(self._client.create_bucket, Bucket=self._bucket)
                        log.info("created bucket %s", self._bucket)
                        return
                    except ClientError as create_exc:
                        err = create_exc.response.get("Error", {}).get("Code", "")
                        if err in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                            return  # another replica won the race
                        raise
                raise
            except EndpointConnectionError:
                if asyncio.get_running_loop().time() > deadline:
                    raise
                log.info("object store not reachable yet, retrying in %.0fs", interval_s)
                await asyncio.sleep(interval_s)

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

    async def ensure_bucket(self) -> None:
        return None

    async def put(self, key: str, data: bytes, content_type: str) -> None:
        self.objects[key] = (data, content_type)

    async def get(self, key: str) -> bytes:
        return self.objects[key][0]
