"""Runtime configuration, loaded from environment variables (12-factor)."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="NEXUS_", env_file=".env", extra="ignore")

    env: str = "dev"
    database_url: str = "postgresql+asyncpg://nexus:nexus@localhost:5432/nexus"

    # Auth
    jwt_secret: str = "change-me-in-production-please-32b"
    jwt_algorithm: str = "HS256"
    jwt_ttl_minutes: int = 60

    # Object storage (SeaweedFS locally, AWS S3 in the cloud: same API)
    s3_endpoint_url: str | None = "http://localhost:8333"
    s3_region: str = "us-east-1"
    s3_access_key: str = "nexus"
    s3_secret_key: str = "nexus-secret"
    s3_bucket: str = "nexus-documents"

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    topic_tasks_submitted: str = "nexus.tasks.submitted"

    # Uploads
    max_upload_bytes: int = 25 * 1024 * 1024
    allowed_content_types: tuple[str, ...] = (
        "application/pdf",
        "text/plain",
        "text/markdown",
    )

    # Dashboard (browser) access and live status stream
    cors_origins: tuple[str, ...] = ("http://localhost:3000", "http://localhost:5173")
    sse_poll_interval_s: float = 1.0
    sse_heartbeat_s: float = 15.0

    # Rate limiting (per user, per minute; 0 disables a bucket)
    redis_url: str = "redis://localhost:6379/0"
    rate_limit_enabled: bool = True
    rate_limit_tasks_per_minute: int = 60
    rate_limit_uploads_per_minute: int = 20

    # Outbox relay
    outbox_batch_size: int = 100
    outbox_poll_interval_s: float = 0.5


@lru_cache
def get_settings() -> Settings:
    return Settings()
