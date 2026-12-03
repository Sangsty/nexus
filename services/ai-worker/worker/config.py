"""Runtime configuration from environment variables. Shares the NEXUS_ prefix with the gateway
so one compose env block configures every service."""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="NEXUS_", env_file=".env", extra="ignore")

    database_url: str = "postgresql://nexus:nexus@localhost:5432/nexus"

    # Object storage
    s3_endpoint_url: str | None = "http://localhost:8333"
    s3_region: str = "us-east-1"
    s3_access_key: str = "nexus"
    s3_secret_key: str = "nexus-secret"
    s3_bucket: str = "nexus-documents"

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    topic_documents_extracted: str = "nexus.documents.extracted"
    topic_tasks_completed: str = "nexus.tasks.completed"
    topic_tasks_dlq: str = "nexus.tasks.dlq"
    topic_tasks_retry: str = "nexus.tasks.retry"
    ai_consumer_group: str = "nexus-ai-worker"
    ai_retry_consumer_group: str = "nexus-ai-worker-retry"

    # Vector store
    qdrant_url: str = "http://localhost:6333"
    qdrant_collection_prefix: str = "chunks"

    # Models. "fake" needs no model server: deterministic, used by tests and CI.
    llm_provider: Literal["ollama", "fake"] = "ollama"
    ollama_url: str = "http://localhost:11434"
    llm_model: str = "llama3.2:3b"
    embed_model: str = "nomic-embed-text"
    llm_timeout_s: float = 300.0  # CPU inference is slow; a long map-reduce call can take minutes
    llm_fallback_model: str = "qwen2.5:1.5b"  # empty string disables the fallback
    llm_primary_timeout_s: float = 120.0  # past this, give up on the primary and use the fallback
    llm_breaker_failures: int = 3
    llm_breaker_cooldown_s: float = 60.0
    llm_num_ctx: int = 4096
    llm_max_tokens: int = 400
    llm_temperature: float = 0.2
    llm_keep_alive: str = "30m"  # keep the model in RAM between tasks (cold load is ~10 s)
    fake_embed_dim: int = 256

    # Pipeline
    embed_batch_size: int = 16
    qa_top_k: int = 4
    summary_single_pass_words: int = 1500  # below this, summarise in one LLM call
    summary_max_map_chunks: int = 6  # above it, sample this many chunks for map-reduce (CPU budget)

    # Reliability (retries go through nexus.tasks.retry; see ADR-0007)
    ai_max_attempts: int = 6
    ai_base_backoff_s: float = 5.0
    ai_max_backoff_s: float = 60.0
    shutdown_grace_s: float = 90.0

    # Result cache
    redis_url: str = "redis://localhost:6379/0"
    cache_enabled: bool = True
    cache_ttl_s: int = 86_400

    metrics_port: int = 9101

    @property
    def asyncpg_dsn(self) -> str:
        # The gateway uses SQLAlchemy's "postgresql+asyncpg://" form; asyncpg wants plain "postgresql://".
        return self.database_url.replace("postgresql+asyncpg://", "postgresql://", 1)


@lru_cache
def get_settings() -> Settings:
    return Settings()
