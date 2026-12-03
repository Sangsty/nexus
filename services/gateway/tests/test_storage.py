"""S3ObjectStore against a mocked S3 API (moto)."""

import pytest
from moto import mock_aws

from app.config import Settings
from app.storage import S3ObjectStore


@pytest.fixture
def store():
    with mock_aws():
        yield S3ObjectStore(Settings(s3_endpoint_url=None, s3_bucket="nexus-test"))


async def test_ensure_bucket_creates_once_and_is_idempotent(store):
    await store.ensure_bucket()
    await store.ensure_bucket()  # second call: bucket exists, must not raise
    buckets = store._client.list_buckets()["Buckets"]
    assert [b["Name"] for b in buckets] == ["nexus-test"]


async def test_put_get_roundtrip(store):
    await store.ensure_bucket()
    await store.put("documents/u/d/original", b"%PDF-1.4 hello", "application/pdf")
    assert await store.get("documents/u/d/original") == b"%PDF-1.4 hello"
