"""Feed bounded API work into the existing downloader and domain slots."""
import logging
import math
import re
from collections import Counter, deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from random import random
from time import monotonic

import scrapy
from pqdict import pqdict
from twisted.internet.task import LoopingCall

from libs.ipc.manual_bulk_crawl import (
    JobUnavailable, ManualBulkCrawlBatch, iter_batches, is_expired,
)
from libs.ipc.processing_feedback import ProcessingFeedback
from libs.ipc.manual_bulk_crawl import write_json
from libs.urls import host_of
from .site_policies import SitePolicies

logger = logging.getLogger("crawler")


@dataclass
class _ActiveJob:
    batch: ManualBulkCrawlBatch
    pending: set[int]
    inflight: set[int] = field(default_factory=set)
    failed: bool = False
    domain_id: int | None = None


@dataclass
class _DomainQueue:
    pending: deque[tuple[str, int]] = field(default_factory=deque)
    outstanding: int = 0
    feedback_pending: Counter[int] = field(default_factory=Counter)
    latency: float = 1.0  # Bootstrap estimate until a response supplies download_latency.
    jitter: float = field(default_factory=random)  # Fixed [0, 1) seconds per downloader slot.


def _int_setting(settings, name, default, minimum):
    value = settings[name] if name in settings else default
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name} must be an integer of at least {minimum}")
    return value


class ManualBulkCrawlConsumer:
    def __init__(self, spider):
        self.spider = spider
        self.policies = SitePolicies.load()
        settings = spider.crawler.settings
        self.pending_dir = Path(settings["MANUAL_BULK_CRAWL_QUEUE_DIR"])
        self.concurrency = settings.getint("CONCURRENT_REQUESTS", 64)
        self.max_active_jobs = _int_setting(settings, "MANUAL_BULK_CRAWL_MAX_ACTIVE_JOBS", 64, 1)
        self.host_headroom = _int_setting(settings, "MANUAL_BULK_CRAWL_HOST_HEADROOM", 1, 0)
        self.jobs: dict[str, _ActiveJob] = {}
        self.processing_feedback = ProcessingFeedback()
        self.admitted_at = {}
        self.inflight: set[tuple[str, int]] = set()
        self.saves = 0
        self.save_seconds = 0.0
        self.domains: dict[str, _DomainQueue] = {}  # Keyed by resolved downloader slot.
        self.inflight_domains: dict[tuple[str, int], str] = {}
        self.ready = pqdict(reverse=True)
        self.next_job_scan = 0.0
        self.finished = set()
        self.retry_after = {}
        self.closed = False
        self.filling = False
        self.poller = LoopingCall(self.poll)

    def start(self):
        self.poller.start(1, now=False)

    def close(self):
        self.closed = True
        if self.poller.running:
            self.poller.stop()
        for job in self.jobs.values():
            job.batch.close()
        self.jobs.clear()
        self.admitted_at.clear()
        self.inflight.clear()
        self.inflight_domains.clear()
        self.domains.clear()
        self.ready.clear()

    def poll(self):
        if self.closed:
            return
        # Forget finished entries once this crawler has removed its queue marker.
        try:
            self.finished.intersection_update(path.stem for path in (self.pending_dir / f"crawler_{self.spider.crawler_id:02d}").glob("*.json"))
        except OSError:
            self.spider.logger.exception("manual_bulk_crawl.queue_failed")
        for job_id, job in list(self.jobs.items()):
            if not job.batch.path.exists() or is_expired(job.batch.payload):
                job.failed = True
                self._discard_pending(job_id, job)
                self.release_if_drained(job_id, job)
        # Re-read live slot delays, including AutoThrottle changes.
        self._refresh_priorities()
        self.next_job_scan = 0.0
        self.refill()
        try:
            feedback = self.pending_dir / "feedback"
            feedback.mkdir(parents=True, exist_ok=True)
            write_json(feedback / f"crawler_{self.spider.crawler_id:02d}.json",
                       self._performance_snapshot())
        except OSError:
            logger.exception("crawler.processing_feedback_error",
                             extra={"event": "crawler.processing_feedback_error"})

    def _performance_snapshot(self):
        snapshot = self.processing_feedback.snapshot()
        engine = self.spider.crawler.engine
        downloader = getattr(engine, "downloader", None)
        scraper_slot = getattr(getattr(engine, "scraper", None), "slot", None)
        processing_blocked = getattr(scraper_slot, "needs_backout", lambda: False)()
        downloader_blocked = (len(self.inflight) >= self.concurrency
                              or getattr(downloader, "needs_backout", lambda: False)())
        queue = dict(ready_urls=0, site_blocked_urls=0,
                     downloader_blocked_urls=0, processing_blocked_urls=0)
        for slot_key, domain in self.domains.items():
            if not domain.pending:
                continue
            limit, _ = self._domain_limits(slot_key, domain)
            slot = getattr(downloader, "slots", {}).get(slot_key)
            if (domain.outstanding >= limit or getattr(slot, "latercall", None)
                    or slot is not None and len(getattr(slot, "transferring", ())) >= slot.concurrency):
                reason = "site_blocked_urls"
            elif processing_blocked:
                reason = "processing_blocked_urls"
            elif downloader_blocked:
                reason = "downloader_blocked_urls"
            else:
                reason = "ready_urls"
            queue[reason] += len(domain.pending)
            for domain_id, count in domain.feedback_pending.items():
                key = str(domain_id)
                domains = snapshot["domains"]
                if key not in domains and len(domains) >= self.processing_feedback.max_domains:
                    continue
                stats = domains.setdefault(key, {})
                summary = stats.setdefault("queue", dict.fromkeys(queue, 0))
                summary[reason] += count
        snapshot["queue"] = {
            **queue,
            "downloader_saturated": downloader_blocked,
            "processing_saturated": processing_blocked,
        }
        return snapshot

    def _domain_limits(self, slot_key, domain):
        settings = self.spider.crawler.settings
        downloader = getattr(self.spider.crawler.engine, "downloader", None)
        slot = getattr(downloader, "slots", {}).get(slot_key)
        if slot is not None:
            concurrency, delay = slot.concurrency, slot.delay
        else:
            overrides = settings.getdict("DOWNLOAD_SLOTS").get(slot_key, {})
            concurrency = overrides.get("concurrency", settings.getint("CONCURRENT_REQUESTS_PER_IP")
                                        or settings.getint("CONCURRENT_REQUESTS_PER_DOMAIN"))
            delay = overrides.get("delay", settings.getfloat("AUTOTHROTTLE_START_DELAY")
                                  if settings.getbool("AUTOTHROTTLE_ENABLED")
                                  else settings.getfloat("DOWNLOAD_DELAY"))
        # Inverse QPS: delay-bound or latency/concurrency-bound, whichever is slower.
        seconds_per_url = max(delay, domain.latency / max(1, concurrency))
        if delay > 0:
            # A slot starts one request per delay, so beyond about latency / delay in
            # transfer, more outstanding requests only wait in the slot and hold capacity.
            concurrency = min(concurrency, math.ceil(domain.latency / delay - 1e-9) + self.host_headroom)
        return concurrency, seconds_per_url

    def _refresh_priorities(self, slot_keys: Iterable[str] | None = None) -> None:
        """Update queue eligibility and scores for selected slots, or all slots."""
        for slot_key in list(self.domains) if slot_keys is None else slot_keys:
            domain = self.domains[slot_key]
            if not domain.pending:
                self.ready.pop(slot_key, None)
                if not domain.outstanding:
                    del self.domains[slot_key]
                continue
            limit, seconds_per_url = self._domain_limits(slot_key, domain)
            if domain.outstanding >= limit:
                self.ready.pop(slot_key, None)
                continue
            remaining = len(domain.pending) + domain.outstanding
            # Prefer the longest remaining service time. A capped slot yields to others.
            self.ready[slot_key] = remaining * seconds_per_url + domain.jitter

    @staticmethod
    def _remove_feedback_pending(domain, domain_id, count=1):
        domain.feedback_pending[domain_id] -= count
        if domain.feedback_pending[domain_id] == 0:
            del domain.feedback_pending[domain_id]

    def _discard_pending(self, job_id, job):
        if not job.pending:
            return
        job.pending.clear()
        touched = set()
        for slot_key, domain in self.domains.items():
            pending = deque(entry for entry in domain.pending if entry[0] != job_id)
            if len(pending) != len(domain.pending):
                if job.domain_id is not None:
                    self._remove_feedback_pending(domain, job.domain_id, len(domain.pending) - len(pending))
                domain.pending = pending
                touched.add(slot_key)
        self._refresh_priorities(touched)

    def _load_jobs(self):
        if monotonic() < self.next_job_scan or len(self.jobs) >= self.max_active_jobs:
            return
        self.next_job_scan = monotonic() + 1
        touched = set()
        try:
            batches = iter_batches(
                self.pending_dir, self.spider.crawler_id,
                exclude_job_ids=self.finished | self.jobs.keys() | self.retry_after.keys(),
            )
            for batch in islice(batches, self.max_active_jobs - len(self.jobs)):
                job_id = batch.path.stem
                match = re.fullmatch(r"offerer/\d+/domain/(\d+)(?:/[^/]+(?:/\d+)?)?", batch.payload.get("client_reference") or "")
                domain_id = int(match[1]) if match else None
                self.jobs[job_id] = _ActiveJob(batch=batch, pending=set(batch.remaining), domain_id=domain_id)
                for index in sorted(batch.remaining):
                    host = host_of(batch.urls[index])
                    slot_key = self.policies.resolve(host).request_limits.download_slot or host
                    domain = self.domains.get(slot_key)
                    if domain is None:
                        domain = self.domains[slot_key] = _DomainQueue()
                    domain.pending.append((job_id, index))
                    if domain_id is not None:
                        domain.feedback_pending[domain_id] += 1
                    touched.add(slot_key)
        except Exception:
            self.spider.logger.exception("manual_bulk_crawl.queue_failed")
        finally:
            self._refresh_priorities(touched)

    def refill(self):
        if self.closed or self.filling:
            return
        self.filling = True
        try:
            self.retry_after = {job_id: deadline for job_id, deadline in self.retry_after.items()
                                if deadline > monotonic()}
            self._load_jobs()
            while len(self.inflight) < self.concurrency and self.ready:
                slot_key, _ = self.ready.popitem()
                domain = self.domains[slot_key]
                job_id, index = domain.pending[0]
                job = self.jobs[job_id]
                if not job.batch.path.exists() or is_expired(job.batch.payload):
                    job.failed = True
                    self._discard_pending(job_id, job)
                    self.release_if_drained(job_id, job)
                    continue
                domain.pending.popleft()
                if job.domain_id is not None:
                    self._remove_feedback_pending(domain, job.domain_id)
                job.pending.remove(index)
                domain.outstanding += 1
                self.inflight_domains[job_id, index] = slot_key
                job.inflight.add(index)
                self.inflight.add((job_id, index))
                if job.domain_id is not None:
                    self.admitted_at[job_id, index] = monotonic()
                    active = sum(len(j.inflight) for j in self.jobs.values() if j.domain_id == job.domain_id)
                    self.processing_feedback.admitted(job.domain_id, active)
                self._refresh_priorities([slot_key])
                try:
                    self.spider.crawler.engine.crawl(scrapy.Request(
                        job.batch.urls[index], callback=self.parse, errback=self.fetch_failed,
                        dont_filter=True,
                        meta={"manual_bulk_crawl_job_id": job_id, "manual_bulk_crawl_index": index},
                    ))
                except Exception:
                    job.failed = True
                    job.inflight.discard(index)
                    self.inflight.discard((job_id, index))
                    self._release_domain(job_id, index)
                    self._discard_pending(job_id, job)
                    self.spider.logger.exception("manual_bulk_crawl.schedule_failed")
                    self.release_if_drained(job_id, job)
        finally:
            self.filling = False

    def parse(self, response):
        content_type = response.headers.get(b"Content-Type", b"").split(b";", 1)[0].strip().lower()
        html = content_type in {b"text/html", b"application/xhtml+xml"}
        error = None if 200 <= response.status < 300 else f"HTTP {response.status}"
        if not html:
            error = error or "NonHTML content-type"
        self.save(response.meta["manual_bulk_crawl_job_id"], response.meta["manual_bulk_crawl_index"],
                  download_latency=response.meta.get("download_latency"),
                  final_url=response.url, status_code=response.status,
                  body=response.body if html else None, error=error)

    def fetch_failed(self, failure):
        response = getattr(failure.value, "response", None)
        logger.warning("request.fail", extra={
            "event": "request.fail", "url": failure.request.url, "domain": host_of(failure.request.url),
            "fail_reason": f"HttpError {response.status}" if response is not None else failure.type.__name__,
            "status": response.status if response is not None else None, "source": "manual",
        })
        if response is not None:
            return self.parse(response)
        meta = failure.request.meta
        self.save(meta["manual_bulk_crawl_job_id"], meta["manual_bulk_crawl_index"],
                  final_url=failure.request.url, status_code=None, error=failure.type.__name__)

    def _release_domain(self, job_id, index, latency=None):
        self.admitted_at.pop((job_id, index), None)
        slot_key = self.inflight_domains.pop((job_id, index))
        domain = self.domains[slot_key]
        domain.outstanding -= 1
        if latency is not None and latency > 0:
            domain.latency = 0.8 * domain.latency + 0.2 * latency
        self._refresh_priorities([slot_key])

    def save(self, job_id, index, *, download_latency=None, **result):
        job = self.jobs.get(job_id)
        if job is None or index not in job.inflight:
            return
        try:
            if not job.failed:
                started = monotonic()
                job.batch.save(index, **result)
                admitted = self.admitted_at.get((job_id, index))
                if admitted is not None and job.domain_id is not None:
                    status = result.get("status_code")
                    self.processing_feedback.completed(
                        job.domain_id, monotonic() - admitted,
                        http_success=status is not None and 200 <= status < 300,
                    )
                # Saves run on the reactor thread; the heartbeat reports their total time.
                self.saves += 1
                self.save_seconds += monotonic() - started
        except JobUnavailable:
            job.failed = True
        except Exception:
            job.failed = True
            self.spider.logger.exception("manual_bulk_crawl.storage_failed")
        finally:
            job.inflight.discard(index)
            self.inflight.discard((job_id, index))
            self._release_domain(job_id, index, download_latency)
            if job.failed:
                self._discard_pending(job_id, job)
            self.release_if_drained(job_id, job)
            # Refill immediately, even while other URLs in this job are slow.
            self.refill()

    def release_if_drained(self, job_id, job):
        if job.inflight or (job.pending and not job.failed):
            return
        job.batch.close()
        del self.jobs[job_id]
        self.next_job_scan = 0.0
        if job.failed:
            # Drain this job's callbacks before retrying its partition. Retry on
            # a later poll rather than spinning on a broken queue or disk.
            self.retry_after[job_id] = monotonic() + 1
        else:
            self.finished.add(job_id)
