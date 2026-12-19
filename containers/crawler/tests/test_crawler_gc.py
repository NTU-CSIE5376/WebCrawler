import gc
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from scrapy import signals
from scrapy.exceptions import NotConfigured
from scrapy.settings import Settings

from containers.crawler.crawler.worker_lifecycle import CrawlerGC


def test_gc_threshold_is_opt_in():
    with pytest.raises(NotConfigured):
        CrawlerGC.from_crawler(SimpleNamespace(settings=Settings()))


@pytest.mark.parametrize("value", ["0", "-1", "invalid"])
def test_cannot_disable_gc_while_tuning(value):
    with pytest.raises(ValueError):
        CrawlerGC.from_crawler(SimpleNamespace(settings=Settings({"GC_THRESHOLD0": value})))


def test_gc_threshold_follows_engine_lifecycle():
    crawler = SimpleNamespace(settings=Settings({"GC_THRESHOLD0": "7000"}), signals=Mock())
    previous = gc.get_threshold()
    extension = CrawlerGC.from_crawler(crawler)
    crawler.signals.connect.assert_any_call(extension.start, signal=signals.engine_started)
    crawler.signals.connect.assert_any_call(extension.stop, signal=signals.engine_stopped)
    assert gc.get_threshold() == previous
    try:
        extension.start()
        assert gc.get_threshold() == (7000, *previous[1:])
    finally:
        extension.stop()
    assert gc.get_threshold() == previous
