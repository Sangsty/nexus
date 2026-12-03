"""S3 access (SeaweedFS locally, AWS S3 in the cloud). boto3 is blocking, so calls run in threads."""

import asyncio

from worker.errors import PermanentError

MAX_OBJECT_BYTES = 64 * 1024 * 1024


class S3Store:
    def __init__(self, endpoint_url: str | None, region: str, access_key: str, secret_key: str, bucket: str):
        import boto3
        from botocore.config import Config

        self._bucket = bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=region,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}),
        )

    async def get(self, key: str) -> bytes:
        from botocore.exceptions import ClientError

        def _get() -> bytes:
            obj = self._client.get_object(Bucket=self._bucket, Key=key)
            if obj.get("ContentLength", 0) > MAX_OBJECT_BYTES:
                raise PermanentError(f"object {key} exceeds {MAX_OBJECT_BYTES} bytes")
            return obj["Body"].read()

        try:
            return await asyncio.to_thread(_get)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404", "NotFound"):
                raise PermanentError(f"object {key} not found") from exc
            raise

    async def put(self, key: str, data: bytes, content_type: str) -> None:
        await asyncio.to_thread(
            self._client.put_object, Bucket=self._bucket, Key=key, Body=data, ContentType=content_type
        )


class InMemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    async def get(self, key: str) -> bytes:
        if key not in self.objects:
            raise PermanentError(f"object {key} not found")
        return self.objects[key]

    async def put(self, key: str, data: bytes, content_type: str) -> None:
        self.objects[key] = data
