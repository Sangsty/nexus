"""Outbox relay process: `python -m app.relay`. Runs as its own deployment so it can be
scaled and restarted independently of the API (and so API latency never depends on Kafka)."""

import asyncio
import logging

from app.config import get_settings
from app.db import get_sessionmaker, init_engine
from app.events import KafkaPublisher, run_relay_forever

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


async def main() -> None:
    settings = get_settings()
    init_engine(settings.database_url)
    publisher = KafkaPublisher(settings.kafka_bootstrap_servers)
    await publisher.start()
    try:
        await run_relay_forever(
            get_sessionmaker(), publisher, settings.outbox_batch_size, settings.outbox_poll_interval_s
        )
    finally:
        await publisher.stop()


if __name__ == "__main__":
    asyncio.run(main())
