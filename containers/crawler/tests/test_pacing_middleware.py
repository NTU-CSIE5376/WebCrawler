import asyncio
from unittest.mock import Mock
import pytest
from scrapy.exceptions import NotConfigured
from containers.crawler.crawler.middlewares import pacing


def test_zero_disables_pacer():
    with pytest.raises(NotConfigured):
        pacing.PacingMiddleware(0)


def test_shared_admission_limit_and_no_idle_credit(monkeypatch):
    clock = [10.]
    async def sleep(seconds):
        clock[0] += seconds
    monkeypatch.setattr(pacing, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(pacing, 'asyncio', Mock(Lock=asyncio.Lock, sleep=sleep))
    pacer = pacing.PacingMiddleware(2)
    async def run():
        for _ in range(3):
            await pacer.process_request(object())
        assert clock[0] == 11.
        clock[0] += 10
        await pacer.process_request(object())
        await pacer.process_request(object())
        assert clock[0] == 21.5
    asyncio.run(run())
