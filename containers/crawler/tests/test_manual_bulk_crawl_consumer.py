"""Keep download capacity busy across jobs while preserving per-job ownership."""
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from scrapy import Spider
from scrapy.core.downloader import Downloader
from scrapy.http import HtmlResponse
from scrapy.settings import Settings
from scrapy.utils.test import get_crawler
from twisted import internet
from twisted.internet.defer import Deferred, maybeDeferred
from twisted.python.filepath import FilePath

from containers.crawler.crawler.manual_bulk_crawls import ManualBulkCrawlConsumer
from containers.crawler.crawler.site_policies import SitePolicies
from libs.ipc import manual_bulk_crawl as storage
from libs.ipc.manual_bulk_crawl import next_batch, prepare_job, job_status


@pytest.fixture
def queue(tmp_path, monkeypatch):
    from containers.crawler.crawler import manual_bulk_crawls as feeder

    monkeypatch.setattr(feeder, "deferToThread", maybeDeferred)
    pending = tmp_path / "pending"
    pending.mkdir()

    def enqueue(job_id, count=0, *, urls=None, processing_mode="fetch"):
        urls = urls if urls is not None else [f"https://example.com/{job_id}/{i}" for i in range(count)]
        path = pending / f"{job_id}.json"
        path.write_text(json.dumps({"version": 2 if processing_mode == "ingest" else 1,
                                   "processing_mode": processing_mode,
                                   "urls": urls,
                                   "crawler_ids": [0] * len(urls),
                                   "result_dir": str(tmp_path / "results")}))
        prepare_job(path, json.loads(path.read_text()))
        return path

    def consumer(concurrency=2, *, domain_concurrency=None, slot_settings=None, site_policies=None, **limits):
        monkeypatch.setattr(SitePolicies, "load", classmethod(lambda cls: site_policies or SitePolicies({})))
        requests = []
        spider = SimpleNamespace(crawler_id=0, logger=Mock(), crawler=SimpleNamespace(
            settings=Settings({"CONCURRENT_REQUESTS": concurrency,
                               "CONCURRENT_REQUESTS_PER_DOMAIN": domain_concurrency or concurrency,
                               "DOWNLOAD_SLOTS": slot_settings or {},
                               "MANUAL_BULK_CRAWL_QUEUE_DIR": str(pending),
                               **{f"MANUAL_BULK_CRAWL_{name.upper()}": value for name, value in limits.items()}}),
            engine=SimpleNamespace(crawl=requests.append),
        ))
        return ManualBulkCrawlConsumer(spider), requests

    return enqueue, consumer, tmp_path


def complete(consumer, request, body=b"<html>saved</html>"):
    consumer.parse(HtmlResponse(request.url, request=request, body=body,
                                headers={"Content-Type": "text/html"}))


@pytest.mark.parametrize("concurrency", [256, 10, 1])
def test_manual_alone_can_fill_all_download_capacity(queue, concurrency):
    enqueue, factory, _ = queue
    enqueue("a", 1)
    enqueue("b", 300)
    consumer, requests = factory(concurrency=concurrency)
    try:
        consumer.poll()
        assert len(requests) == concurrency
        assert len(consumer.inflight) == concurrency
        complete(consumer, requests[0])
        assert len(requests) == concurrency + 1
        assert len(consumer.inflight) == concurrency
    finally:
        consumer.close()


def test_next_job_finishes_while_earlier_job_still_has_a_slow_url(queue):
    enqueue, factory, root = queue
    first = enqueue("a", 2)
    second = enqueue("b", 1)
    consumer, requests = factory(concurrency=2)
    try:
        consumer.poll()
        slow, fast = requests
        assert len(requests) == 2
        complete(consumer, fast)
        # URL a/0 is still outstanding. Its completion must not gate job b.
        assert requests[-1].meta["manual_bulk_crawl_job_id"] == "b"
        assert len(consumer.inflight) == 2
        complete(consumer, requests[-1], body=b"job b")
        assert not (second.parent / "crawler_00" / second.name).exists()
        assert first.exists()
        assert (root / "results/b/crawler_00/00000.html").read_bytes() == b"job b"
        assert json.loads((root / "results/a/crawler_00/progress.json").read_text())["completed_at"] is None
        complete(consumer, slow, body=b"job a")
        assert not (first.parent / "crawler_00" / first.name).exists()
        assert (root / "results/a/crawler_00/00000.html").read_bytes() == b"job a"
        assert not consumer.inflight
    finally:
        consumer.close()


def test_large_job_keeps_a_bounded_backlog_and_refills_on_completion(queue):
    enqueue, factory, root = queue
    enqueue("a", 6)
    consumer, requests = factory(concurrency=2)
    try:
        consumer.poll()
        assert len(requests) == 2
        # Leave the first URL slow while the rest repeatedly refill its sibling slot.
        for position in range(1, 6):
            complete(consumer, requests[position])
            assert len(consumer.inflight) <= 2
        assert len(requests) == 6
        assert json.loads((root / "results/a/crawler_00/progress.json").read_text())["completed_at"] is None
        complete(consumer, requests[0])
        status = job_status("a", json.loads((root / "pending/a.json").read_text()), root / "results/a")
        assert status["completed_urls"] == 6
        assert len({(request.meta["manual_bulk_crawl_job_id"], request.meta["manual_bulk_crawl_index"])
                    for request in requests}) == 6
    finally:
        consumer.close()


def test_empty_queue_is_not_rescanned_by_each_outstanding_response(queue, monkeypatch):
    from containers.crawler.crawler import manual_bulk_crawls as feeder

    enqueue, factory, _ = queue
    enqueue("a", 4)
    # Unrelated jobs remain in the shared queue when this crawler is done.
    other = enqueue("other-worker", 4)
    payload = json.loads(other.read_text())
    payload["crawler_ids"] = [1] * 4
    other.write_text(json.dumps(payload))
    monkeypatch.setattr(feeder, "monotonic", lambda: 100.0)
    scan = Mock(wraps=feeder.iter_batches)
    monkeypatch.setattr(feeder, "iter_batches", scan)
    consumer, requests = factory(concurrency=8)
    try:
        consumer.poll()
        assert scan.call_count == 1
        for request in requests[:-1]:
            complete(consumer, request)
        assert scan.call_count == 1
        complete(consumer, requests[-1])
        # Below the job cap, finishing a request waits for the next poll.
        assert scan.call_count == 1
        assert not consumer.inflight
        consumer.poll()
        assert scan.call_count == 2
    finally:
        consumer.close()


def test_manifest_publication_wakes_only_its_assigned_consumer(queue, monkeypatch):
    enqueue, factory, root = queue
    consumer, requests = factory()
    notifier = Mock()
    moved_to = 0x80
    monkeypatch.setattr(internet, "inotify", SimpleNamespace(
        INotify=Mock(return_value=notifier), INotifyError=type("INotifyError", (Exception,), {}),
        IN_MOVED_TO=moved_to, IN_DELETE_SELF=0x400, IN_UNMOUNT=0x2000, IN_IGNORED=0x8000,
    ), raising=False)
    consumer.job_arrival = Mock()
    try:
        consumer._watch_job_publications()
        assert notifier.watch.call_args.args[0].path == str(root / "pending")
        callback, = notifier.watch.call_args.kwargs["callbacks"]
        consumer.job_arrival.schedule.reset_mock()
        accepted = enqueue("a" * 32, 1)
        callback(None, FilePath(str(accepted.with_suffix(".json.tmp"))), moved_to)
        callback(None, FilePath(str(accepted.with_name("b" * 32 + ".json"))), moved_to)
        consumer.job_arrival.schedule.assert_not_called()

        consumer.next_job_scan = float("inf")
        callback(None, FilePath(str(accepted)), moved_to)
        consumer.job_arrival.schedule.assert_called_once_with()
        consumer._admit_published_jobs()
        assert [request.meta["manual_bulk_crawl_job_id"] for request in requests] == ["a" * 32]
    finally:
        consumer.close()
    notifier.loseConnection.assert_called_once_with()


def test_reconciliation_recovers_job_when_no_notification_arrives(queue, monkeypatch):
    from containers.crawler.crawler import manual_bulk_crawls as feeder

    enqueue, factory, _ = queue
    consumer, requests = factory()
    consumer.job_watch = Mock()
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(feeder, "monotonic", clock)
    try:
        consumer.poll()
        enqueue("a", 1)
        clock.return_value = 101.0
        consumer.poll()
        assert not requests
        clock.return_value = 100 + feeder.JOB_RECONCILE_SECONDS
        consumer.poll()
        assert [request.meta["manual_bulk_crawl_job_id"] for request in requests] == ["a"]
    finally:
        consumer.close()


def test_next_poll_discovers_new_jobs_while_an_old_response_is_outstanding(queue):
    enqueue, factory, _ = queue
    enqueue("a", 2)
    consumer, requests = factory(concurrency=8)
    try:
        consumer.poll()
        enqueue("b", 1)
        complete(consumer, requests[0])
        assert len(requests) == 2
        consumer.poll()
        assert len(requests) == 3
        assert requests[-1].meta["manual_bulk_crawl_job_id"] == "b"
        assert len(consumer.inflight) == 2
    finally:
        consumer.close()


def test_active_job_limit_releases_capacity_without_waiting_for_other_jobs(queue):
    enqueue, factory, _ = queue
    for name in ("a", "b", "c"):
        enqueue(name, 1)
    consumer, requests = factory(concurrency=10, max_active_jobs=2)
    try:
        consumer.poll()
        assert len(requests) == 2
        assert len(consumer.jobs) == 2
        complete(consumer, requests[1])
        assert requests[-1].meta["manual_bulk_crawl_job_id"] == "c"
        assert len(consumer.jobs) == 2
        assert "a" in consumer.jobs
    finally:
        consumer.close()


def test_storage_failure_retains_ownership_until_that_jobs_callbacks_drain(queue, monkeypatch):
    enqueue, factory, root = queue
    path = enqueue("a", 4)
    consumer, requests = factory(concurrency=2)
    try:
        consumer.poll()
        monkeypatch.setattr(consumer.jobs["a"].batch, "save", Mock(side_effect=OSError("disk full")))
        complete(consumer, requests[0])
        assert "a" in consumer.jobs
        assert len(requests) == 2, "Unscheduled URLs must wait for the failed attempt to drain"
        complete(consumer, requests[1])
        assert not consumer.jobs
        retry = next_batch(path.parent)
        try:
            assert retry.remaining == {0, 1, 2, 3}
        finally:
            retry.close()
    finally:
        consumer.close()


def test_failed_job_does_not_block_results_from_another_job(queue, monkeypatch):
    enqueue, factory, root = queue
    enqueue("a", 2)
    enqueue("b", 1)
    consumer, requests = factory(concurrency=3)
    try:
        consumer.poll()
        monkeypatch.setattr(consumer.jobs["a"].batch, "save", Mock(side_effect=OSError("disk full")))
        complete(consumer, requests[0])
        complete(consumer, requests[2], body=b"unrelated job")
        assert (root / "results/b/crawler_00/00000.html").read_bytes() == b"unrelated job"
        assert "a" in consumer.jobs
        assert len(consumer.inflight) == 1
    finally:
        consumer.close()


def test_publication_retry_resumes_saved_results_without_refetching(queue, monkeypatch):
    enqueue, factory, root = queue
    path = enqueue("a", 1)
    consumer, requests = factory(concurrency=2)
    original = storage.os.replace

    def fail_publication(source, target):
        if target == root / "results/a/crawler_00/progress.json":
            raise OSError("publication interrupted")
        return original(source, target)

    try:
        consumer.poll()
        with monkeypatch.context() as patch:
            patch.setattr(storage.os, "replace", fail_publication)
            complete(consumer, requests[0])
        assert path.exists()
        consumer.retry_after.clear()
        consumer.poll()
        assert not (path.parent / "crawler_00" / path.name).exists()
        assert len(requests) == 1
        assert (root / "results/a/crawler_00/00000.html").read_bytes() == b"<html>saved</html>"
    finally:
        consumer.close()


def test_shutdown_releases_every_job_and_ignores_stale_callbacks(queue):
    enqueue, factory, root = queue
    first = enqueue("a", 1)
    enqueue("b", 1)
    consumer, requests = factory(concurrency=2)
    consumer.poll()
    consumer.close()
    complete(consumer, requests[0])
    consumer.poll()
    assert len(requests) == 2
    assert not consumer.jobs
    retry_a = next_batch(first.parent)
    retry_b = next_batch(first.parent, exclude_job_ids={retry_a.path.stem})
    try:
        assert {retry_a.path.stem, retry_b.path.stem} == {"a", "b"}
    finally:
        retry_a.close()
        retry_b.close()


def test_scheduling_failure_does_not_release_an_inflight_request_claim(queue):
    enqueue, factory, root = queue
    path = enqueue("a", 2)
    consumer, requests = factory(concurrency=2)

    def schedule(request):
        if requests:
            raise RuntimeError("scheduler unavailable")
        requests.append(request)

    consumer.spider.crawler.engine.crawl = schedule
    try:
        consumer.poll()
        assert len(requests) == 1
        assert "a" in consumer.jobs
        complete(consumer, requests[0])
        retry = next_batch(path.parent)
        assert retry is not None
        retry.close()
    finally:
        consumer.close()


def test_temporary_queue_scan_error_does_not_stop_processing(queue, monkeypatch):
    enqueue, factory, _ = queue
    enqueue("a", 1)
    consumer, requests = factory()
    original = Path.glob
    failed = False

    def fail_once(path, pattern, *args, **kwargs):
        nonlocal failed
        if path == consumer.pending_dir / "crawler_00" and not failed:
            failed = True
            raise OSError("temporarily unavailable")
        return original(path, pattern, *args, **kwargs)

    monkeypatch.setattr(Path, "glob", fail_once)
    try:
        consumer.refill()
        assert failed, "The worker partition scan must exercise the injected error"
        assert not requests
        assert not consumer.jobs
        consumer.spider.logger.exception.assert_called_once_with("manual_bulk_crawl.queue_failed")
        consumer.poll()
        assert len(requests) == 1
        complete(consumer, requests[0])
        assert not consumer.jobs
    finally:
        consumer.close()


@pytest.mark.parametrize("name", ["max_active_jobs"])
@pytest.mark.parametrize("value", [0, -1, True, 1.5, None])
def test_invalid_prefetch_configuration_fails_at_startup(queue, name, value):
    _, factory, _ = queue
    with pytest.raises(ValueError, match=f"MANUAL_BULK_CRAWL_{name.upper()}"):
        factory(**{name: value})


@pytest.mark.parametrize("value", [-1, True, 1.5, None])
def test_invalid_host_headroom_fails_at_startup(queue, value):
    _, factory, _ = queue
    with pytest.raises(ValueError, match="MANUAL_BULK_CRAWL_HOST_HEADROOM"):
        factory(host_headroom=value)


def slots(consumer, **hosts):
    """Live downloader slots: host -> (concurrency, delay)."""
    consumer.spider.crawler.engine.downloader = SimpleNamespace(slots={
        host: SimpleNamespace(concurrency=concurrency, delay=delay)
        for host, (concurrency, delay) in hosts.items()})


@pytest.mark.parametrize("headroom", [0, 1, 2])
# (2.0, 0.5, 4) is AutoThrottle at TARGET_CONCURRENCY 4: the cap follows the target.
@pytest.mark.parametrize("latency,delay,in_transfer",
                         [(2.5, 1.0, 3), (3.5, 1.75, 2), (1.0, 4.0, 1), (2.0, 0.5, 4)])
def test_host_cap_follows_the_slot_delay(queue, headroom, latency, delay, in_transfer):
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://slow.example/{i}" for i in range(30)])
    consumer, requests = factory(concurrency=32, host_headroom=headroom)
    slots(consumer, **{"slow.example": (16, delay)})
    try:
        consumer.poll()
        consumer.domains["slow.example"].latency = latency
        consumer.poll()
        assert len(requests) == in_transfer + headroom
    finally:
        consumer.close()


def test_manual_and_normal_requests_share_the_hostname_slot(queue, monkeypatch):
    # One slot per hostname means one AutoThrottle delay, so manual work cannot add a second rate.
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from crawler.spiders.spider import HtmlSpider

    enqueue, factory, _ = queue
    enqueue("a", urls=["https://www.espn.com/nba/1"])
    consumer, requests = factory()
    crawler = get_crawler(Spider, {"AUTOTHROTTLE_ENABLED": True, "DOWNLOAD_DELAY": 0.25,
                                   "CONCURRENT_REQUESTS_PER_DOMAIN": 16})
    crawler.spider = Spider(name="slot-test")
    downloader = Downloader(crawler)
    spider = SimpleNamespace(_domain_pending={}, parse=None, errback=None, demand_tracker=None)
    normal = HtmlSpider._build_request(spider, "https://www.espn.com/nba/2", 7)
    try:
        consumer.poll()
        manual_key, manual_slot = downloader._get_slot(requests[0])
        normal_key, normal_slot = downloader._get_slot(normal)
        assert manual_key == normal_key == "www.espn.com"
        assert manual_slot is normal_slot
    finally:
        consumer.close()
        downloader.close()


def test_host_cap_never_exceeds_slot_concurrency_and_zero_delay_is_uncapped(queue):
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://narrow.example/{i}" for i in range(30)])
    enqueue("b", urls=[f"https://open.example/{i}" for i in range(30)])
    consumer, _ = factory(concurrency=32)
    slots(consumer, **{"narrow.example": (2, 0.1), "open.example": (12, 0)})
    try:
        consumer.poll()
        consumer.domains["narrow.example"].latency = 5.0
        consumer.domains["open.example"].latency = 5.0
        consumer.poll()
        assert consumer.domains["narrow.example"].outstanding == 2
        assert consumer.domains["open.example"].outstanding == 12
    finally:
        consumer.close()


def test_longer_delay_shrinks_the_host_cap_without_cancelling_requests(queue):
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://slow.example/{i}" for i in range(30)])
    consumer, requests = factory(concurrency=32, host_headroom=0)
    slots(consumer, **{"slow.example": (16, 1.0)})
    try:
        consumer.poll()
        consumer.domains["slow.example"].latency = 2.5
        consumer.poll()
        assert len(requests) == 3
        consumer.spider.crawler.engine.downloader.slots["slow.example"].delay = 5.0
        consumer.poll()
        complete(consumer, requests[0])
        complete(consumer, requests[1])
        assert len(requests) == 3, "Two outstanding still exceed the new cap of one"
        complete(consumer, requests[2])
        assert len(requests) == 4
    finally:
        consumer.close()


def test_a_failure_without_response_leaves_the_latency_estimate(queue):
    from twisted.internet.error import TimeoutError
    from twisted.python.failure import Failure

    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://dead.example/{i}" for i in range(4)])
    consumer, requests = factory(concurrency=4)
    try:
        consumer.poll()
        error = TimeoutError()
        error.request = requests[0]
        failure = Failure(error)
        failure.request = requests[0]
        consumer.fetch_failed(failure)
        assert consumer.domains["dead.example"].latency == 1.0
    finally:
        consumer.close()


def test_full_capacity_spreads_over_many_hosts_at_their_caps(queue):
    enqueue, factory, _ = queue
    hosts = [f"h{i:03d}.example" for i in range(100)]
    for i, host in enumerate(hosts):
        enqueue(f"j{i:03d}", urls=[f"https://{host}/{n}" for n in range(10)])
    consumer, requests = factory(concurrency=256, max_active_jobs=100,
                                 slot_settings={host: {"delay": 0.5, "concurrency": 16} for host in hosts})
    try:
        consumer.poll()
        assert len(requests) == 256
        outstanding = [consumer.domains[host].outstanding for host in hosts if host in consumer.domains]
        assert max(outstanding) == 3, "latency 1.0 / delay 0.5 + 1 headroom"
        assert sum(count > 0 for count in outstanding) >= 86
    finally:
        consumer.close()


def test_longest_remaining_host_goes_first_across_jobs(queue):
    enqueue, factory, _ = queue
    enqueue("old", urls=[f"https://small.example/{i}" for i in range(2)])
    consumer, requests = factory(concurrency=1)
    try:
        consumer.poll()
        assert requests[0].url.startswith("https://small.example/")
        enqueue("new", urls=[f"https://big.example/{i}" for i in range(200)])
        consumer.poll()
        complete(consumer, requests[0])
        # 200 URLs left outrank 1, however long the older job has waited.
        assert requests[1].url.startswith("https://big.example/")
    finally:
        consumer.close()


def test_a_host_at_its_cap_leaves_free_slots_to_smaller_hosts(queue):
    enqueue, factory, _ = queue
    enqueue("old", urls=[f"https://small.example/{i}" for i in range(2)])
    enqueue("new", urls=[f"https://big.example/{i}" for i in range(200)])
    consumer, requests = factory(concurrency=4, slot_settings={
        "big.example": {"delay": 0.5, "concurrency": 16}})
    try:
        consumer.poll()
        hosts = [request.url.split("/")[2] for request in requests]
        # big.example goes first but stops at its cap of 3 (latency 1.0 / delay 0.5 + 1).
        assert hosts == ["big.example"] * 3 + ["small.example"]
    finally:
        consumer.close()


def test_job_message_selects_its_output_directory_without_api_configuration(queue, monkeypatch):
    enqueue, factory, root = queue
    monkeypatch.setenv("API_CONFIG_PATH", str(root / "missing-api-config.yml"))
    first = enqueue("a", 1)
    second = enqueue("b", 1)
    output = root / "upstream-selected-results"
    payload = json.loads(second.read_text())
    payload["result_dir"] = str(output)
    second.write_text(json.dumps(payload))
    prepare_job(second, payload)
    consumer, requests = factory(concurrency=2)
    try:
        consumer.poll()
        complete(consumer, requests[1], body=b"upstream output")
        complete(consumer, requests[0], body=b"original output")
        assert not (first.parent / "crawler_00" / first.name).exists() and not (second.parent / "crawler_00" / second.name).exists()
        assert (root / "results/a/crawler_00/00000.html").read_bytes() == b"original output"
        assert (output / "b/crawler_00/00000.html").read_bytes() == b"upstream output"
        assert not (root / "results/b/crawler_00/00000.html").exists()
    finally:
        consumer.close()


@pytest.mark.parametrize("expire", [False, True])
def test_deleted_or_expired_job_stops_refill_and_discards_inflight_responses(queue, expire):
    from datetime import datetime, timedelta, timezone
    import shutil

    enqueue, factory, root = queue
    job_id = "a" * 32
    path = enqueue(job_id, 6)
    consumer, requests = factory(concurrency=2)
    staging = root / "results" / job_id
    try:
        consumer.poll()
        assert len(requests) == 2
        if expire:
            payload = consumer.jobs[job_id].batch.payload
            payload["expires_at"] = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
            path.write_text(json.dumps(payload))
        else:
            # Simulate the shared files disappearing after API deletion.
            # The consumer must not depend on the API service or its packages.
            path.unlink()
            shutil.rmtree(staging)
        consumer.poll()
        assert len(requests) == 2
        for request in list(requests):
            complete(consumer, request)
        assert len(requests) == 2
        assert not consumer.jobs and not consumer.inflight
        consumer.spider.logger.exception.assert_not_called()
        assert not (staging / "crawler_00/00000.html").exists()
        if expire:
            # Cleanup belongs to API GC; the consumer must leave no late output.
            assert path.exists()
            assert not list(staging.glob("[0-9]*"))
        else:
            assert not staging.exists()
    finally:
        consumer.close()


def test_service_time_prioritizes_a_smaller_but_slower_domain(queue):
    enqueue, factory, _ = queue
    enqueue("fast", urls=[f"https://fast.example/{i}" for i in range(10)])
    enqueue("slow", urls=[f"https://slow.example/{i}" for i in range(3)])
    consumer, requests = factory(concurrency=1, slot_settings={
        "fast.example": {"delay": 1, "concurrency": 1},
        "slow.example": {"delay": 10, "concurrency": 1},
    })
    try:
        consumer.poll()
        assert requests[0].url == "https://slow.example/0", "30s of work outranks 10s"
        complete(consumer, requests[0])
        assert requests[1].url == "https://slow.example/1", "Keep the bottleneck supplied at its QPS"
    finally:
        consumer.close()


def test_single_domain_prefix_cannot_hide_other_domains_in_same_job(queue):
    enqueue, factory, _ = queue
    enqueue("mixed", urls=[f"https://wiki.example/{i}" for i in range(100)]
            + ["https://other.example/0", "https://third.example/0"])
    consumer, requests = factory(concurrency=6, domain_concurrency=2)
    try:
        consumer.poll()
        assert [request.url for request in requests[:2]] == [
            "https://wiki.example/0", "https://wiki.example/1"]
        assert {request.url for request in requests[2:]} == {
            "https://other.example/0", "https://third.example/0"}
        assert len(requests) == 4, "Only two wiki URLs should be admitted"
        wiki = [request for request in requests if "wiki.example" in request.url]
        complete(consumer, wiki[0])
        assert requests[-1].url == "https://wiki.example/2", "Refill wiki immediately"
        assert consumer.domains["wiki.example"].outstanding == 2
    finally:
        consumer.close()


def test_later_jobs_supply_other_domains_without_draining_wiki_job(queue):
    enqueue, factory, _ = queue
    enqueue("wiki", urls=[f"https://wiki.example/{i}" for i in range(100)])
    enqueue("other", urls=["https://other.example/0"])
    consumer, requests = factory(concurrency=8, domain_concurrency=2)
    try:
        consumer.poll()
        assert len(consumer.jobs) == 2
        assert any(request.url == "https://other.example/0" for request in requests)
        assert len(requests) == 3
        assert len(consumer.jobs["wiki"].pending) == 98
    finally:
        consumer.close()


def test_a_redirected_url_releases_its_original_host_once(queue):
    # RedirectMiddleware keeps download_slot, so the hop stays on the original slot.
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://origin.example/{i}" for i in range(2)])
    consumer, requests = factory(concurrency=1)
    try:
        consumer.poll()
        final = requests[0].replace(url="https://elsewhere.example/landing")
        final.meta["redirect_times"] = 2
        complete(consumer, final)
        assert len(requests) == 2
        assert consumer.domains["origin.example"].outstanding == 1
        assert "elsewhere.example" not in consumer.domains
        complete(consumer, final)
        assert consumer.domains["origin.example"].outstanding == 1
    finally:
        consumer.close()


def test_domain_cap_is_shared_across_jobs_and_failure_releases_it(queue):
    from twisted.python.failure import Failure
    from twisted.internet.error import TimeoutError

    enqueue, factory, _ = queue
    enqueue("a", 4)
    enqueue("b", 4)
    consumer, requests = factory(concurrency=8, domain_concurrency=2)
    try:
        consumer.poll()
        assert len(requests) == 2
        error = TimeoutError()
        error.request = requests[0]
        failure = Failure(error)
        failure.request = requests[0]
        consumer.fetch_failed(failure)
        assert len(requests) == 3
        assert consumer.domains["example.com"].outstanding == 2
        for request in requests:
            assert "download_slot" not in request.meta, "Do not pin redirect requests to original slots"
    finally:
        consumer.close()


@pytest.mark.parametrize("failure", [False, True])
def test_language_hosts_share_configured_slot_backlog_and_dispatch_cap(queue, failure):
    from twisted.python.failure import Failure
    from twisted.internet.error import TimeoutError

    enqueue, factory, _ = queue
    manifests = [
        enqueue("english", urls=[f"https://en.wikipedia.org/wiki/{i}" for i in range(3)]),
        enqueue("chinese", urls=[f"https://zh.wikipedia.org/wiki/{i}" for i in range(3)]),
        enqueue("other", urls=["https://other.example/0"]),
    ]
    # This scenario assumes English was submitted first. Give manifests distinct
    # timestamps: a filesystem mtime tie otherwise puts "chinese" first by name.
    submitted_at = manifests[0].stat().st_mtime
    for offset, manifest in enumerate(manifests):
        os.utime(manifest, (submitted_at + offset, submitted_at + offset))
    registry = SitePolicies({"domains": {"wikipedia.org": {"request_limits": {
        "download_slot": "wikipedia", "max_concurrent_requests": 2}}}})
    consumer, requests = factory(concurrency=8, site_policies=registry,
                                 slot_settings={"wikipedia": {"concurrency": 2, "delay": 10}})
    try:
        consumer._load_jobs()
        assert set(consumer.domains) == {"wikipedia", "other.example"}
        shared = consumer.domains["wikipedia"]
        shared.jitter = 0
        consumer._refresh_ready()
        assert len(shared.pending) == 6
        assert consumer.ready["fetch"]["wikipedia"] == 60

        consumer.refill()
        assert len(requests) == 3  # Two Wikipedia URLs plus the unrelated host.
        assert shared.outstanding == 2
        assert len(shared.pending) == 4
        assert "wikipedia" not in consumer.ready["fetch"]
        assert all("download_slot" not in request.meta for request in requests)
        # Once language hosts share a slot, completions can admit the next
        # language/job while retaining the original job and result index.
        for request in list(requests[:2]):
            complete(consumer, request)
        assert requests[-1].url == "https://zh.wikipedia.org/wiki/0"
        assert requests[-1].meta["manual_bulk_crawl_job_id"] == "chinese"
        assert requests[-1].meta["manual_bulk_crawl_index"] == 0

        request = requests[-1]
        before = len(requests)
        if failure:
            error = Failure(TimeoutError())
            error.request = request
            consumer.fetch_failed(error)
        else:
            request.meta["download_latency"] = 5
            # Release the original admission slot even after a cross-host redirect.
            consumer.parse(HtmlResponse("https://external.example/redirected", request=request,
                                        body=b"<html>saved</html>",
                                        headers={"Content-Type": "text/html"}))
            assert shared.latency == pytest.approx(1.8)
        assert len(requests) == before + 1
        assert shared.outstanding == 2
        assert set(consumer.inflight_domains.values()) == {"wikipedia", "other.example"}
    finally:
        consumer.close()


def test_shared_slot_uses_live_autothrottle_delay_for_service_time(queue):
    enqueue, factory, _ = queue
    enqueue("wiki", urls=["https://en.wikipedia.org/wiki/0", "https://zh.wikipedia.org/wiki/1"])
    enqueue("other", urls=[f"https://other.example/{i}" for i in range(5)])
    registry = SitePolicies({"domains": {"wikipedia.org": {"request_limits": {
        "download_slot": "wikipedia", "max_concurrent_requests": 2}}}})
    consumer, requests = factory(concurrency=1, site_policies=registry,
                                 slot_settings={"wikipedia": {"concurrency": 8, "delay": 0}})
    live = SimpleNamespace(concurrency=2, delay=10)
    consumer.spider.crawler.engine.downloader = SimpleNamespace(slots={"wikipedia": live})
    try:
        consumer._load_jobs()
        consumer.domains["wikipedia"].jitter = 0
        consumer._refresh_ready()
        assert consumer.ready["fetch"]["wikipedia"] == 20
        consumer.refill()
        assert requests[0].url == "https://en.wikipedia.org/wiki/0"
        live.delay = 0
        complete(consumer, requests[0])
        assert requests[1].url.startswith("https://other.example/"), "Live delay changes must reprioritize work"
    finally:
        consumer.close()


def test_shared_slot_live_concurrency_caps_all_language_hosts(queue):
    enqueue, factory, _ = queue
    enqueue("wiki", urls=[f"https://{language}.wikipedia.org/wiki/{i}"
                          for i, language in enumerate(("en", "zh", "fr", "de"))])
    registry = SitePolicies({"domains": {"wikipedia.org": {"request_limits": {
        "download_slot": "wikipedia", "max_concurrent_requests": 8}}}})
    consumer, requests = factory(concurrency=8, site_policies=registry,
                                 slot_settings={"wikipedia": {"concurrency": 8, "delay": 0}})
    live = SimpleNamespace(concurrency=1, delay=0)
    consumer.spider.crawler.engine.downloader = SimpleNamespace(slots={"wikipedia": live})
    try:
        consumer.poll()
        assert len(requests) == 1
        assert consumer.domains["wikipedia"].outstanding == 1
        live.concurrency = 2
        consumer.poll()
        assert len(requests) == 2
        assert consumer.domains["wikipedia"].outstanding == 2
        live.concurrency = 1
        complete(consumer, requests[0])
        assert len(requests) == 2, "Do not refill while the remaining request fills the reduced cap"
        complete(consumer, requests[1])
        assert len(requests) == 3
        assert requests[-1].url == "https://fr.wikipedia.org/wiki/2"
    finally:
        consumer.close()


def test_slot_grouping_respects_exact_host_overrides(queue):
    enqueue, factory, _ = queue
    enqueue("wiki", urls=[f"https://{language}.wikipedia.org/wiki/0" for language in ("en", "zh", "fr")])
    registry = SitePolicies({
        "domains": {"wikipedia.org": {"request_limits": {"download_slot": "wikipedia"}}},
        "hosts": {"fr.wikipedia.org": {"request_limits": {"download_slot": "french"}}},
    })
    consumer, _ = factory(site_policies=registry)
    try:
        consumer._load_jobs()
        assert set(consumer.domains) == {"wikipedia", "french"}
        assert list(consumer.domains["wikipedia"].pending) == [("wiki", 0), ("wiki", 1)]
        assert list(consumer.domains["french"].pending) == [("wiki", 2)]
    finally:
        consumer.close()


def test_remaining_service_time_aggregates_domains_across_jobs(queue):
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://shared.example/a/{i}" for i in range(3)])
    enqueue("b", urls=[f"https://shared.example/b/{i}" for i in range(3)])
    enqueue("c", urls=[f"https://other.example/{i}" for i in range(5)])
    consumer, requests = factory(concurrency=1)
    try:
        consumer.poll()
        assert requests[0].url.startswith("https://shared.example/"), "6 URLs outrank 5"
    finally:
        consumer.close()


def test_zero_delay_domains_use_concurrency_and_observed_latency(queue):
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://serial.example/{i}" for i in range(10)])
    enqueue("b", urls=[f"https://parallel.example/{i}" for i in range(20)])
    consumer, requests = factory(concurrency=1, slot_settings={
        "serial.example": {"delay": 0, "concurrency": 1},
        "parallel.example": {"delay": 0, "concurrency": 10},
    })
    try:
        consumer.poll()
        assert requests[0].url.startswith("https://serial.example/")
        requests[0].meta["download_latency"] = 5.0
        complete(consumer, requests[0])
        assert consumer.domains["serial.example"].latency == pytest.approx(1.8)
        assert requests[1].url.startswith("https://serial.example/"), "The measured slower domain remains the bottleneck"
    finally:
        consumer.close()


def test_live_slot_settings_override_static_config_and_refresh_on_poll(queue):
    enqueue, factory, _ = queue
    enqueue("a", urls=[f"https://a.example/{i}" for i in range(20)])
    enqueue("b", urls=[f"https://b.example/{i}" for i in range(4)])
    consumer, requests = factory(concurrency=4, slot_settings={
        "a.example": {"delay": 100, "concurrency": 4},
        "b.example": {"delay": 1, "concurrency": 4},
    })
    consumer.spider.crawler.engine.downloader = SimpleNamespace(
        get_slot_key=lambda request: request.url.split("/")[2],
        slots={"a.example": SimpleNamespace(concurrency=1, delay=0),
               "b.example": SimpleNamespace(concurrency=0, delay=100)},
    )
    try:
        consumer.poll()
        assert len(requests) == 1
        consumer.spider.crawler.engine.downloader.slots["b.example"].concurrency = 2
        consumer.poll()
        assert len(requests) == 3
        assert all("b.example" in request.url for request in requests[1:])
    finally:
        consumer.close()


def test_deleting_job_removes_its_domain_backlog_without_blocking_other_jobs(queue):
    enqueue, factory, _ = queue
    path = enqueue("a", urls=[f"https://a.example/{i}" for i in range(10)])
    enqueue("b", urls=[f"https://b.example/{i}" for i in range(3)])
    consumer, requests = factory(concurrency=2, domain_concurrency=1)
    try:
        consumer.poll()
        path.unlink()
        consumer.poll()
        for request in list(requests):
            complete(consumer, request)
        assert all("b.example" in request.url for request in requests[2:])
        position = 2
        while position < len(requests):
            complete(consumer, requests[position])
            position += 1
        assert not consumer.jobs and not consumer.domains and not consumer.inflight_domains
    finally:
        consumer.close()


def test_resumed_job_keeps_original_result_indexes_after_domain_reordering(queue):
    enqueue, factory, root = queue
    path = enqueue("mixed", urls=["https://a.example/0", "https://a.example/1", "https://b.example/2"])
    batch = next_batch(path.parent)
    batch.save(0, final_url=batch.urls[0], status_code=200, body=b"already fetched")
    batch.close()
    consumer, requests = factory(concurrency=2, domain_concurrency=1)
    try:
        consumer.poll()
        assert {request.meta["manual_bulk_crawl_index"] for request in requests} == {1, 2}
        for request in requests:
            complete(consumer, request)
        output = root / "results/mixed/crawler_00"
        assert (output / "00000.html").read_bytes() == b"already fetched"
        assert json.loads((output / "00002.json").read_text())["url"] == "https://b.example/2"
        assert not consumer.domains
    finally:
        consumer.close()


@pytest.mark.parametrize("policy", ["balanced", "manual_first", "normal_first"])
def test_legacy_job_policy_is_not_propagated_to_requests(queue, policy):
    enqueue, factory, _ = queue
    path = enqueue("a", 2)
    payload = json.loads(path.read_text())
    payload["scheduling_policy"] = policy
    path.write_text(json.dumps(payload))
    consumer, requests = factory()
    try:
        consumer.poll()
        assert len(requests) == 2
        assert all("manual_bulk_crawl_scheduling_policy" not in request.meta for request in requests)
    finally:
        consumer.close()


def test_job_without_policy_does_not_add_request_policy(queue):
    enqueue, factory, _ = queue
    enqueue("a", 1)
    consumer, requests = factory()
    try:
        consumer.poll()
        assert "manual_bulk_crawl_scheduling_policy" not in requests[0].meta
    finally:
        consumer.close()


@pytest.mark.parametrize("url,expected", [
    ("https://EXAMPLE.com:8443?x=1", "example.com"),
    ("https://[2606:4700:4700::1111]:8443/a", "2606:4700:4700::1111"),
    ("https://xn--bcher-kva.example/a", "xn--bcher-kva.example"),
])
def test_loading_job_groups_by_hostname_without_allocating_requests(queue, monkeypatch, url, expected):
    enqueue, factory, _ = queue
    enqueue("a", urls=[url])
    consumer, _ = factory()
    request = Mock(side_effect=AssertionError("Hostname extraction must not create a Request"))
    monkeypatch.setattr("containers.crawler.crawler.manual_bulk_crawls.scrapy.Request", request)
    try:
        consumer._load_jobs()
        assert set(consumer.domains) == {expected}
        assert list(consumer.domains[expected].pending) == [("a", 0)]
        request.assert_not_called()
    finally:
        consumer.close()


@pytest.mark.parametrize("a_jitter,b_jitter,first", [
    (0.1, 0.9, "b"),
    (0.9, 0.1, "a"),
])
def test_fixed_domain_jitter_breaks_ties_and_survives_updates(queue, a_jitter, b_jitter, first):
    enqueue, factory, _ = queue
    enqueue("mixed", urls=[f"https://{host}.example/{i}" for host in ("a", "b") for i in range(3)])
    consumer, requests = factory(concurrency=1)
    try:
        consumer._load_jobs()
        assert all(0 <= domain.jitter < 1 for domain in consumer.domains.values())
        consumer.domains["a.example"].jitter = a_jitter
        consumer.domains["b.example"].jitter = b_jitter
        consumer.poll()
        assert requests[0].url == f"https://{first}.example/0"
        consumer.poll()
        complete(consumer, requests[0])
        other = "b" if first == "a" else "a"
        assert requests[1].url == f"https://{other}.example/0", "One more second of work outweighs jitter"
        assert consumer.domains["a.example"].jitter == a_jitter
        assert consumer.domains["b.example"].jitter == b_jitter
    finally:
        consumer.close()


def test_priority_updates_replace_entries_and_capped_domains_leave_queue(queue):
    enqueue, factory, _ = queue
    enqueue("mixed", urls=[f"https://{host}.example/{i}" for host in ("a", "b") for i in range(5)])
    consumer, requests = factory(concurrency=1)
    try:
        consumer._load_jobs()
        for latency in range(1, 101):
            consumer.domains["a.example"].latency = latency
            consumer._refresh_ready(["a.example"])
            assert set(consumer.ready["fetch"]) == {"a.example", "b.example"}
        consumer.refill()
        assert requests[0].url == "https://a.example/0"
        assert "a.example" not in consumer.ready["fetch"], "The domain is at its prefetch cap"

        # A changed estimate must replace the previous priority on completion.
        consumer.domains["a.example"].latency = 0.01
        complete(consumer, requests[0])
        assert requests[1].url == "https://b.example/0"
        assert set(consumer.ready["fetch"]) == {"a.example"}
    finally:
        consumer.close()


def test_releasing_shared_capacity_does_not_rescan_unrelated_sites(queue):
    enqueue, factory, _ = queue
    enqueue("many-sites", urls=[f"https://site{i}.example/{j}" for i in range(100) for j in range(3)])
    consumer, requests = factory(concurrency=4, domain_concurrency=1)
    try:
        consumer.poll()
        assert len(requests) == 4
        assert len(consumer.ready["fetch"]) == 96
        consumer._domain_limits = Mock(wraps=consumer._domain_limits)

        complete(consumer, requests[0])

        assert len(requests) == 5
        assert consumer._domain_limits.call_count == 3
    finally:
        consumer.close()


def test_ingest_job_holds_capacity_until_output_acknowledgement(queue):
    import asyncio
    from unittest.mock import AsyncMock
    enqueue, factory, root = queue
    enqueue("ingest", 2, processing_mode="ingest")
    consumer, requests = factory(concurrency=1)
    consumer.spider.parse = AsyncMock(return_value=[{"url": "page", "content": "html"}])
    try:
        consumer.poll()
        request = requests[0]
        response = HtmlResponse(request.url, request=request)
        items = asyncio.run(consumer.parse_ingest(response))
        assert consumer.spider.parse.await_count == 1
        assert len(requests) == 1 and len(consumer.inflight) == 1
        assert not (root / "results/ingest/crawler_00/00000.json").exists()
        consumer.item_saved(items[0], response)
        assert len(requests) == 2
        result = json.loads((root / "results/ingest/crawler_00/00000.json").read_text())
        assert result["html_file"] is None and result["error"] is None
        consumer.item_saved(items[0], response)  # Duplicate signal cannot acknowledge another URL.
        assert len(consumer.inflight) == 1
    finally:
        consumer.close()


@pytest.mark.parametrize("release_on_download", [False, True])
def test_ingest_output_failure_retries_only_unacknowledged_urls(queue, release_on_download):
    import asyncio
    from unittest.mock import AsyncMock
    enqueue, factory, root = queue
    path = enqueue("ingest", 2, processing_mode="ingest")
    consumer, requests = factory(concurrency=1)
    consumer.release_ingest_on_download = release_on_download
    consumer.spider.parse = AsyncMock(side_effect=lambda r: [{"url": r.url, "content": "html"}])
    try:
        consumer.poll()
        response = HtmlResponse(requests[0].url, request=requests[0])
        item = asyncio.run(consumer.parse_ingest(response))[0]
        consumer.item_saved(item, response)
        response = HtmlResponse(requests[1].url, request=requests[1])
        item = asyncio.run(consumer.parse_ingest(response))[0]
        consumer.item_failed(item, response)
        assert not consumer.inflight and not consumer.jobs
        retry = next_batch(path.parent)
        assert retry.remaining == {1}
        retry.close()
        assert not (root / "results/ingest/crawler_00/00001.json").exists()
    finally:
        consumer.close()


@pytest.mark.parametrize("release_on_download", [False, True])
def test_ingest_parse_failure_leaves_job_retryable(queue, release_on_download):
    import asyncio
    from unittest.mock import AsyncMock
    enqueue, factory, _ = queue
    path = enqueue("ingest", 1, processing_mode="ingest")
    consumer, requests = factory(concurrency=1)
    consumer.release_ingest_on_download = release_on_download
    consumer.spider.parse = AsyncMock(side_effect=ValueError("parser failed"))
    try:
        consumer.poll()
        with pytest.raises(ValueError, match="parser failed"):
            asyncio.run(consumer.parse_ingest(HtmlResponse(requests[0].url, request=requests[0])))
        assert not consumer.inflight
        retry = next_batch(path.parent)
        assert retry.remaining == {0}
        retry.close()
    finally:
        consumer.close()


@pytest.mark.parametrize("release_on_download", [False, True])
def test_ingest_network_failure_is_acknowledged_after_failure_record_is_saved(queue, release_on_download):
    from twisted.python.failure import Failure
    enqueue, factory, root = queue
    enqueue("ingest", 1, processing_mode="ingest")
    consumer, requests = factory(concurrency=1)
    consumer.release_ingest_on_download = release_on_download
    consumer.spider.errback = Mock(return_value=[{"content": None, "fail_reason": "TimeoutError"}])
    try:
        consumer.poll()
        failure = Failure(TimeoutError())
        failure.request = requests[0]
        item = consumer.fetch_failed(failure)[0]
        assert len(consumer.inflight) == 1
        consumer.item_saved(item, response=None)
        result = json.loads((root / "results/ingest/crawler_00/00000.json").read_text())
        assert result["error"] == "TimeoutError" and result["status_code"] is None
        assert not consumer.inflight
    finally:
        consumer.close()


def test_ingest_refills_downloads_before_output_but_bounds_waiting_work(queue):
    import asyncio
    from unittest.mock import AsyncMock

    enqueue, factory, root = queue
    enqueue("ingest", 6, processing_mode="ingest")
    consumer, requests = factory(concurrency=2)
    consumer.release_ingest_on_download = True
    consumer.spider.parse = AsyncMock(side_effect=lambda r: [{"url": r.url}])

    def downloaded(position):
        request = requests[position]
        return asyncio.run(consumer.parse_ingest(HtmlResponse(request.url, request=request)))[0]

    try:
        consumer.poll()
        assert len(requests) == 2
        first = downloaded(0)
        assert len(requests) == 3
        assert consumer.processing_ingest == 1
        assert not (root / "results/ingest/crawler_00/00000.json").exists()

        second = downloaded(1)
        third = downloaded(2)
        assert len(requests) == 3
        assert consumer.processing_ingest == 3
        assert not consumer.inflight_domains

        consumer.item_saved(first)
        assert len(requests) == 3
        consumer.item_saved(second)
        assert len(requests) == 5
        consumer.item_saved(third)
        for position in range(3, 6):
            consumer.item_saved(downloaded(position))
        assert not consumer.inflight and not consumer.inflight_domains
    finally:
        consumer.close()


@pytest.mark.parametrize("first_outcome", ["saved", "cancelled", "storage_error"])
def test_ingest_checkpoint_writes_are_serial_and_hold_processing_credits(queue, monkeypatch, first_outcome):
    from containers.crawler.crawler import manual_bulk_crawls as feeder

    enqueue, factory, root = queue
    enqueue("ingest", 2, processing_mode="ingest")
    consumer, requests = factory(concurrency=2)
    consumer.release_ingest_on_download = True
    writes = []

    def defer_write(write, *args, **kwargs):
        deferred = Deferred()
        writes.append((deferred, write, args, kwargs))
        return deferred

    def finish_write(index):
        deferred, write, args, kwargs = writes[index]
        write(*args, **kwargs)
        deferred.callback(None)

    monkeypatch.setattr(feeder, "deferToThread", defer_write)
    try:
        consumer.poll()
        for request in requests:
            consumer._ingest_download_finished(request.meta)
        items = [{"ingest_job": consumer._item_context(request)} for request in requests]
        first, second = [consumer.item_saved(item) for item in items]
        completed = []
        first.addCallback(lambda _: completed.append(0))
        second.addCallback(lambda _: completed.append(1))
        assert consumer.item_saved(items[0]) is None
        assert len(writes) == 1
        assert consumer.processing_ingest == 2
        assert completed == []
        if first_outcome == "storage_error":
            writes[0][0].errback(OSError("write failed"))
            assert len(writes) == 1
            assert consumer.processing_ingest == 0
            assert sorted(completed) == [0, 1]
            retry = next_batch(root / "pending")
            assert retry.remaining == {0, 1}
            retry.close()
            return
        if first_outcome == "cancelled":
            first.addErrback(lambda _: completed.append("cancelled"))
            first.cancel()
            assert len(writes) == 1
            assert consumer.processing_ingest == 2

        finish_write(0)
        assert len(writes) == 2
        assert consumer.processing_ingest == 1
        first_result = "cancelled" if first_outcome == "cancelled" else 0
        assert completed == [first_result]
        finish_write(1)
        progress = root / "results/ingest/crawler_00/progress.json"
        assert json.loads(progress.read_text())["completed_urls"] == 2
        assert consumer.processing_ingest == 0
        assert completed == [first_result, 1]
    finally:
        consumer.close()


def test_older_fetch_backlog_cannot_hide_ingest_work_in_same_site(queue):
    enqueue, factory, _ = queue
    enqueue("fetch", urls=[f"https://example.com/fetch/{i}" for i in range(100)])
    enqueue("ingest", urls=[f"https://example.com/ingest/{i}" for i in range(100)],
            processing_mode="ingest")
    consumer, requests = factory(concurrency=32, domain_concurrency=7)
    try:
        consumer.poll()
        modes = [r.meta["crawl_job_mode"] for r in requests]
        assert modes.count("fetch") == 1
        assert modes.count("ingest") == 6
        for r in list(requests):
            consumer.save(r.meta["manual_bulk_crawl_job_id"], r.meta["manual_bulk_crawl_index"],
                          final_url=r.url, status_code=200)
        assert consumer.outstanding_by_mode == {"fetch": 1, "ingest": 6}
        assert len(consumer.inflight) == 7
    finally:
        consumer.close()


def test_global_prefetch_reserves_ingest_capacity_despite_many_older_fetch_sites(queue):
    enqueue, factory, _ = queue
    enqueue("fetch", urls=[f"https://site{i}.example/page" for i in range(100)])
    enqueue("ingest", urls=[f"https://ingest.example/{i}" for i in range(100)], processing_mode="ingest")
    consumer, requests = factory(concurrency=10, domain_concurrency=10)
    try:
        consumer.poll()
        assert consumer.outstanding_by_mode == {"fetch": 2, "ingest": 8}
        assert len(requests) == 10
    finally:
        consumer.close()


def test_single_capacity_shares_fetch_and_ingest_instead_of_starving_either(queue):
    enqueue, factory, _ = queue
    enqueue("fetch", 100)
    enqueue("ingest", 100, processing_mode="ingest")
    consumer, requests = factory(concurrency=1)
    try:
        consumer.poll()
        observed = []
        for _ in range(10):
            request = requests[-1]
            observed.append(request.meta["crawl_job_mode"])
            consumer.save(request.meta["manual_bulk_crawl_job_id"], request.meta["manual_bulk_crawl_index"],
                          final_url=request.url, status_code=200)
        assert observed.count("fetch") == 2
        assert observed.count("ingest") == 8
    finally:
        consumer.close()


def test_feedback_measures_admission_through_persisted_result_not_headers(queue,monkeypatch):
    from containers.crawler.crawler import manual_bulk_crawls as module
    enqueue,factory,_=queue
    path=enqueue('ingest',1,processing_mode='ingest')
    import json
    payload=json.loads(path.read_text());payload['client_reference']='offerer/0/domain/1944/unique';path.write_text(json.dumps(payload))
    clock=[100.0];monkeypatch.setattr(module,'monotonic',lambda:clock[0])
    consumer,requests=factory(concurrency=1)
    try:
        consumer.poll()
        clock[0]=105.0
        consumer.save('ingest',0,download_latency=.1,final_url=requests[0].url,status_code=200)
        domain=consumer.processing_feedback.snapshot()['domains']['1944']
        assert domain['service_latency_sec']==5.0
        assert domain['observed_parallelism']==1
    finally:consumer.close()


def test_feedback_splits_site_and_shared_blocking_by_domain(queue):
    enqueue, factory, _ = queue
    for key, domain, host in (("first", 1944, "a.example"), ("second", 270, "b.example")):
        path = enqueue(key, urls=[f"https://{host}/{i}" for i in range(3)], processing_mode="ingest")
        payload = json.loads(path.read_text())
        payload["client_reference"] = f"offerer/0/domain/{domain}/batch/10000"
        path.write_text(json.dumps(payload))
    enqueue("manual", 4)
    consumer, _ = factory(concurrency=2, domain_concurrency=1)
    scraper = SimpleNamespace(needs_backout=lambda: True)
    downloader = SimpleNamespace(needs_backout=lambda: True, slots={})
    consumer.spider.crawler.engine.scraper = SimpleNamespace(slot=scraper)
    consumer.spider.crawler.engine.downloader = downloader
    try:
        consumer._load_jobs()
        consumer.domains["a.example"].outstanding = 1
        snapshot = consumer._performance_snapshot()
        assert snapshot["queue"] == {
            "ready_urls": 0,
            "site_blocked_urls": 3,
            "downloader_blocked_urls": 0,
            "processing_blocked_urls": 3,
            "awaiting_output_urls": 0,
            "active_downloads": 0,
            "downloader_saturated": True,
            "processing_saturated": True,
        }
        assert snapshot["domains"]["1944"]["queue"]["site_blocked_urls"] == 3
        assert snapshot["domains"]["270"]["queue"]["processing_blocked_urls"] == 3

        scraper.needs_backout = lambda: False
        assert consumer._performance_snapshot()["queue"]["downloader_blocked_urls"] == 3
        downloader.needs_backout = lambda: False
        assert consumer._performance_snapshot()["domains"]["270"]["queue"]["ready_urls"] == 3

        consumer._discard_pending("second", consumer.jobs["second"])
        assert "270" not in consumer._performance_snapshot()["domains"]
    finally:
        consumer.close()
