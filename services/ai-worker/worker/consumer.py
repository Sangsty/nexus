"""Kafka consumer loop with manual offset commits and graceful shutdown.

One message at a time per loop: LLM inference on CPU is the bottleneck and parallel calls
would only queue inside Ollama. Throughput scales with replicas (up to the 6 partitions).

Shutdown: once `stop` is set, no new record is started; the one in progress finishes and is
committed, then the consumer leaves the group immediately (no 10 s session-timeout wait).
"""

import asyncio
import logging

from aiokafka import AIOKafkaConsumer, TopicPartition

from worker.processor import Message, Processor, ShutdownRequested

log = logging.getLogger("nexus.ai.consumer")


class Consumer:
    def __init__(self, processor: Processor, bootstrap: str, group: str, topic: str):
        self._processor = processor
        self._topic = topic
        self._consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap,
            group_id=group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=1,
            # Heartbeats run in the background, so a slow LLM call doesn't look like a dead worker.
            # Long tasks only need max_poll_interval to exceed the worst-case task time.
            session_timeout_ms=10_000,
            heartbeat_interval_ms=3_000,
            max_poll_interval_ms=1_800_000,
        )

    async def run(self, stop: asyncio.Event, retry_delay_s: float = 5.0) -> None:
        await self._consumer.start()
        log.info("consuming %s", self._topic)
        try:
            while not stop.is_set():
                batch = await self._consumer.getmany(timeout_ms=1000, max_records=1)
                for tp, records in batch.items():
                    for rec in records:
                        if stop.is_set():
                            self._consumer.seek(tp, rec.offset)  # not started: leave it for the next owner
                            break
                        await self._process(tp, rec, retry_delay_s)
        finally:
            await self._consumer.stop()  # commits nothing extra; sends LeaveGroup
            log.info("left consumer group for %s", self._topic)

    async def _process(self, tp: TopicPartition, rec, retry_delay_s: float) -> None:
        msg = Message(rec.topic, rec.partition, rec.offset, rec.value or b"")
        try:
            outcome = await self._processor.handle(msg)
        except ShutdownRequested:
            self._consumer.seek(tp, rec.offset)  # delayed retry not started; redelivered after restart
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            # Infrastructure failure: do not commit. Rewind so the same record is fetched again.
            log.exception("infra failure at %s/%d@%d; will retry", rec.topic, rec.partition, rec.offset)
            self._consumer.seek(tp, rec.offset)
            await asyncio.sleep(retry_delay_s)
            return
        # Commit only after the database transaction succeeded.
        await self._consumer.commit({tp: rec.offset + 1})
        log.info("%s %s/%d@%d", outcome, rec.topic, rec.partition, rec.offset)
