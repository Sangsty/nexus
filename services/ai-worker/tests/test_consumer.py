"""Offset handling: commit only after successful handling, rewind on infrastructure failure."""

from types import SimpleNamespace

from aiokafka import TopicPartition

from worker.consumer import Consumer
from worker.processor import ShutdownRequested


class StubKafka:
    def __init__(self):
        self.commits, self.seeks = [], []

    async def commit(self, offsets):
        self.commits.append(offsets)

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))


class StubProcessor:
    def __init__(self, fail: bool | Exception):
        self.fail = fail

    async def handle(self, msg):
        if isinstance(self.fail, Exception):
            raise self.fail
        if self.fail:
            raise ConnectionError("db down")
        return "ok"


def make(fail: bool | Exception) -> tuple[Consumer, StubKafka]:
    c = Consumer.__new__(Consumer)
    c._processor = StubProcessor(fail)
    c._consumer = StubKafka()
    return c, c._consumer


REC = SimpleNamespace(topic="t", partition=2, offset=41, value=b"{}")
TP = TopicPartition("t", 2)


async def test_commits_next_offset_after_success():
    c, k = make(fail=False)
    await c._process(TP, REC, retry_delay_s=0)
    assert k.commits == [{TP: 42}]
    assert k.seeks == []


async def test_infra_failure_rewinds_and_does_not_commit():
    c, k = make(fail=True)
    await c._process(TP, REC, retry_delay_s=0)
    assert k.commits == []
    assert k.seeks == [(TP, 41)]


async def test_shutdown_during_retry_wait_rewinds_without_commit():
    c, k = make(fail=ShutdownRequested())
    await c._process(TP, REC, retry_delay_s=0)
    assert k.commits == []
    assert k.seeks == [(TP, 41)]
