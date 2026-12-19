"""Feed bounded API work into the existing downloader and domain slots."""
import logging
import math
import os
import re
from collections import Counter, deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from time import monotonic
from random import random

import scrapy
from scrapy import signals
from scrapy.utils.reactor import CallLaterOnce
from pqdict import pqdict
from twisted.internet.defer import Deferred, DeferredLock, maybeDeferred
from twisted.internet.task import LoopingCall
from twisted.internet.threads import deferToThread

from libs.ipc.manual_bulk_crawl import (
    JobUnavailable, ManualBulkCrawlBatch, iter_batches, is_expired,
)
from libs.urls import host_of
from libs.ipc.processing_feedback import ProcessingFeedback
from libs.ipc.manual_bulk_crawl import write_json
from .site_policies import SitePolicies
from .dispatch_defaults import MANUAL_SHARE_PERCENT

logger = logging.getLogger("crawler")
JOB_POLL_INTERVAL_SECONDS = 5
FEEDBACK_INTERVAL_SECONDS = 5
JOB_RECONCILE_SECONDS = 30


@dataclass
class _ActiveJob:
    batch: ManualBulkCrawlBatch
    pending: set[int]
    inflight: set[int] = field(default_factory=set)
    failed: bool = False
    domain_id: int | None = None
    ack_lock: DeferredLock = field(default_factory=DeferredLock)
    acknowledging: set[int] = field(default_factory=set)


@dataclass
class _DomainQueue:
    pending: deque[tuple[str, int]] = field(default_factory=deque)
    ingest_pending: deque[tuple[str, int]] = field(default_factory=deque)
    outstanding: int = 0
    ingest_outstanding: int = 0
    passes: dict = field(default_factory=lambda: {"fetch": 0, "ingest": 0})
    jitter: float = field(default_factory=random)
    feedback_pending: Counter[int] = field(default_factory=Counter)
    latency: float = 1.0  # Bootstrap estimate until a response supplies download_latency.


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
        # Scrapy copies the entire slot map on getdict(). Only live slots
        # change under AutoThrottle, so read the bootstrap settings once.
        self.slot_settings = settings.getdict("DOWNLOAD_SLOTS")
        self.default_slot_concurrency = (
            settings.getint("CONCURRENT_REQUESTS_PER_IP") or settings.getint("CONCURRENT_REQUESTS_PER_DOMAIN")
        )
        self.default_slot_delay = settings.getfloat(
            "AUTOTHROTTLE_START_DELAY" if settings.getbool("AUTOTHROTTLE_ENABLED") else "DOWNLOAD_DELAY"
        )
        self.pending_dir = Path(settings["MANUAL_BULK_CRAWL_QUEUE_DIR"])
        self.worker_queue = self.pending_dir / f"crawler_{spider.crawler_id:02d}"
        self.concurrency = settings.getint("CONCURRENT_REQUESTS", 64)
        self.release_ingest_on_download = settings.getbool("IPC_JOB_INGEST_RELEASE_ON_DOWNLOAD", False)
        self.max_active_jobs = _int_setting(settings, "MANUAL_BULK_CRAWL_MAX_ACTIVE_JOBS", 64, 1)
        self.host_headroom = _int_setting(settings, "MANUAL_BULK_CRAWL_HOST_HEADROOM", 1, 0)
        self.jobs: dict[str, _ActiveJob] = {}
        self.processing_feedback = ProcessingFeedback(response_window_sec=30)
        self.admitted_at = {}
        self.pending_by_mode = {"fetch": 0, "ingest": 0}
        self.outstanding_by_mode = {"fetch": 0, "ingest": 0}
        self.mode_passes = {"fetch": 0, "ingest": 0}
        policy = settings.get("MANUAL_BULK_CRAWL_SCHEDULING_POLICY", "weighted")
        self.share = 50 if policy == "balanced" else settings.getint("MANUAL_BULK_CRAWL_SHARE_PERCENT", MANUAL_SHARE_PERCENT)
        self.reserve_sources = policy in ("weighted", "balanced")
        self.inflight: set[tuple[str, int]] = set()  # Until output is acknowledged.
        self.saves = 0
        self.save_seconds = 0.0
        self.domains: dict[str, _DomainQueue] = {}  # Keyed by resolved downloader slot.
        self.inflight_domains: dict[tuple[str, int], str] = {}  # Requests holding admission credits.
        self.ready = {mode: pqdict(reverse=True) for mode in ("fetch", "ingest")}
        self.next_job_scan = 0.0
        self.next_finished_cleanup = 0.0
        self.finished = set()
        self.retry_after = {}
        self.closed = False
        self.filling = False
        self.poller = LoopingCall(self.poll)
        self.slot_poller = LoopingCall(self._refresh_slots)
        self.feedback_poller = LoopingCall(self._publish_feedback)
        self.job_watch = None
        self.job_arrival = CallLaterOnce(self._admit_published_jobs)
        signal_manager = getattr(spider.crawler, "signals", None)
        if signal_manager is not None:
            signal_manager.connect(self.item_saved, signal=signals.item_scraped)
            signal_manager.connect(self.item_failed, signal=signals.item_error)
            signal_manager.connect(self.item_failed, signal=signals.item_dropped)

    def start(self):
        self._watch_job_publications()
        # Dispatch only after spider_opened handlers finish installing their hooks.
        if self.job_watch is None:
            self.poller.clock.callLater(0, self.poll)
        self.poller.start(JOB_POLL_INTERVAL_SECONDS, now=False)
        self.slot_poller.start(1, now=False)
        self.feedback_poller.start(FEEDBACK_INTERVAL_SECONDS, now=False)

    def _watch_job_publications(self):
        try:
            from twisted.internet import inotify
            from twisted.python.filepath import FilePath
        except (ImportError, OSError):
            return

        watcher = None
        try:
            watcher = inotify.INotify()
            # The API and offerer rename the root manifest only after publishing
            # the partitions. Watching partition creation would wake up too soon.
            watcher.watch(FilePath(str(self.pending_dir)), mask=inotify.IN_MOVED_TO,
                          callbacks=[self._job_published])
            watcher.startReading()
        except (OSError, inotify.INotifyError):
            if watcher is not None:
                watcher.loseConnection()
            logger.info("manual_bulk_crawl.job_watch_unavailable", exc_info=True)
            return
        self.job_watch = watcher
        self.job_arrival.schedule()

    def _job_published(self, _watch, path, mask):
        from twisted.internet import inotify

        if self.closed:
            return
        if mask & (inotify.IN_DELETE_SELF | inotify.IN_IGNORED | inotify.IN_UNMOUNT):
            if self.job_watch is not None:
                self.job_watch.loseConnection()
                self.job_watch = None
            return
        name = os.fsdecode(path.basename())
        if mask & inotify.IN_MOVED_TO and re.fullmatch(r"[a-f0-9]{32}\.json", name):
            if (self.worker_queue / name).is_file():
                self.job_arrival.schedule()

    def _admit_published_jobs(self):
        self.next_job_scan = 0.0
        self.refill()

    def close(self):
        self.closed = True
        self.job_arrival.cancel()
        if self.job_watch is not None:
            self.job_watch.loseConnection()
            self.job_watch = None
        if self.poller.running:
            self.poller.stop()
        if self.slot_poller.running:
            self.slot_poller.stop()
        if self.feedback_poller.running:
            self.feedback_poller.stop()
        for job in self.jobs.values():
            job.batch.close()
        self.jobs.clear()
        self.admitted_at.clear()
        self.inflight.clear()
        self.inflight_domains.clear()
        self.domains.clear()
        for queue in self.ready.values():
            queue.clear()

    def _refresh_slots(self):
        # A live AutoThrottle delay can expire between filesystem polls.
        if self.closed or not self.domains or len(self.inflight_domains) >= self.concurrency:
            return
        self._refresh_ready()
        self.refill()

    def poll(self):
        if self.closed:
            return
        now = monotonic()
        if self.finished and (self.job_watch is None or now >= self.next_finished_cleanup):
            self.next_finished_cleanup = now + JOB_RECONCILE_SECONDS
            try:
                self.finished.intersection_update(path.stem for path in self.worker_queue.glob("*.json"))
            except OSError:
                self.spider.logger.exception("manual_bulk_crawl.queue_failed")
        for job_id, job in list(self.jobs.items()):
            if not job.batch.path.exists() or is_expired(job.batch.payload):
                job.failed = True
                self._discard_pending(job_id, job)
                self.release_if_drained(job_id, job)
        # Re-read live slot delays, including AutoThrottle changes.
        self._refresh_ready()
        if self.job_watch is None:
            self.next_job_scan = 0.0
        self.refill()

    def _publish_feedback(self):
        if self.closed:
            return
        if (self.processing_feedback.domains
                or self.pending_by_mode["ingest"]
                or self.spider.crawler.settings.getbool("IPC_JOB_INGEST_ENABLED", False)):
            try:
                feedback = self.pending_dir / "feedback"
                feedback.mkdir(parents=True, exist_ok=True)
                write_json(feedback / f"crawler_{self.spider.crawler_id:02d}.json",
                           self._performance_snapshot())
            except OSError:
                logger.exception("crawler.processing_feedback_error",
                                 extra={"event":"crawler.processing_feedback_error"})

    def _performance_snapshot(self):
        snapshot = self.processing_feedback.snapshot()
        engine = self.spider.crawler.engine
        downloader = getattr(engine, "downloader", None)
        scraper_slot = getattr(getattr(engine, "scraper", None), "slot", None)
        processing_blocked = (self._processing_limit_reached()
                              or getattr(scraper_slot, "needs_backout", lambda: False)())
        downloader_blocked = (len(self.inflight_domains) >= self.concurrency
                              or not self._global_mode_available("ingest")
                              or getattr(downloader, "needs_backout", lambda: False)())
        queue = dict(ready_urls=0, site_blocked_urls=0,
                     downloader_blocked_urls=0, processing_blocked_urls=0)
        next_service = {}
        active_downloads = 0
        delayed_urls = Counter()
        inflight_urls = Counter(
            str(self.jobs[job_id].domain_id)
            for job_id, _ in self.inflight if self.jobs[job_id].domain_id is not None
        )
        for slot_key, domain in self.domains.items():
            slot = getattr(downloader, "slots", {}).get(slot_key)
            active_downloads += sum(
                request.meta.get("crawl_job_mode") == "ingest"
                for request in getattr(slot, "transferring", ())
            )
            timer = getattr(slot, "latercall", None)
            service_at = timer.getTime() if hasattr(timer, "getTime") else 0
            if service_at > snapshot["generated_at"]:
                for request, _ in slot.queue:
                    key = (request.meta.get("manual_bulk_crawl_job_id"),
                           request.meta.get("manual_bulk_crawl_index"))
                    if self.inflight_domains.get(key) == slot_key:
                        domain_id = self.jobs[key[0]].domain_id
                        if domain_id is not None:
                            key = str(domain_id)
                            delayed_urls[key] += 1
                            inflight_urls[key] -= 1
                            next_service[key] = min(next_service.get(key, service_at), service_at)
            if not domain.ingest_pending:
                continue
            limit, _ = self._domain_limits(slot_key, domain)
            if (not self._slot_mode_available(domain, "ingest", limit) or getattr(slot, "latercall", None)
                    or slot is not None and len(getattr(slot, "transferring", ())) >= slot.concurrency):
                reason = "site_blocked_urls"
            elif processing_blocked:
                reason = "processing_blocked_urls"
            elif downloader_blocked:
                reason = "downloader_blocked_urls"
            else:
                reason = "ready_urls"
            queue[reason] += len(domain.ingest_pending)
            for domain_id, count in domain.feedback_pending.items():
                key = str(domain_id)
                domains = snapshot["domains"]
                if key not in domains and len(domains) >= self.processing_feedback.max_domains:
                    continue
                stats = domains.setdefault(key, {})
                summary = stats.setdefault("queue", dict.fromkeys(queue, 0))
                summary[reason] += count
                next_service[key] = min(next_service.get(key, service_at), service_at)
                if service_at > snapshot["generated_at"]:
                    delayed_urls[key] += count
        domains = snapshot["domains"]
        for key, service_at in next_service.items():
            if service_at > snapshot["generated_at"] and (
                key in domains or len(domains) < self.processing_feedback.max_domains
            ):
                domains.setdefault(key, {}).update(
                    service_unavailable_until=service_at,
                    service_unavailable_urls=delayed_urls[key],
                    inflight_urls=inflight_urls[key],
                )
        snapshot["queue"] = {
            **queue,
            "awaiting_output_urls": self.processing_ingest,
            "active_downloads": active_downloads,
            "downloader_saturated": downloader_blocked,
            "processing_saturated": processing_blocked,
        }
        crawler_rate = self.processing_feedback.crawler_successful_response_qps()
        if crawler_rate is not None:
            snapshot["queue"]["crawler_successful_response_qps"] = crawler_rate
        return snapshot

    @property
    def processing_ingest(self) -> int:
        return len(self.inflight) - len(self.inflight_domains)

    def _work_limit_reached(self) -> bool:
        limit = 2 * self.concurrency if self.release_ingest_on_download else self.concurrency
        return len(self.inflight) >= limit

    def _processing_limit_reached(self) -> bool:
        # Reserve at most one additional download window for work awaiting output.
        # Every admitted download may finish even if processing is already backed up.
        return self.release_ingest_on_download and (
            self.processing_ingest >= self.concurrency
            or self._work_limit_reached()
        )

    def _domain_limits(self, slot_key, domain):
        downloader = getattr(self.spider.crawler.engine, "downloader", None)
        slot = getattr(downloader, "slots", {}).get(slot_key)
        if slot is not None:
            concurrency, delay = slot.concurrency, slot.delay
        else:
            overrides = self.slot_settings.get(slot_key, {})
            concurrency = overrides.get("concurrency", self.default_slot_concurrency)
            delay = overrides.get("delay", self.default_slot_delay)
        # Inverse QPS: delay-bound or latency/concurrency-bound, whichever is slower.
        seconds_per_url = max(delay, domain.latency / max(1, concurrency))
        if delay > 0:
            # A slot starts one request per delay, so beyond about latency / delay in
            # transfer, more outstanding requests only wait in the slot and hold capacity.
            concurrency = min(concurrency, math.ceil(domain.latency / delay - 1e-9) + self.host_headroom)
        return concurrency, seconds_per_url

    def _admission_limits(self, slot_key, domain):
        concurrency, seconds_per_url = self._domain_limits(slot_key, domain)
        downloader = getattr(self.spider.crawler.engine, "downloader", None)
        slot = getattr(downloader, "slots", {}).get(slot_key)
        if getattr(slot, "latercall", None) and slot.queue:
            # Scrapy already has work ready for this slot when its timer fires.
            # Leave additional URLs in the job queue so other sites can use the credits.
            return 0, seconds_per_url
        return concurrency, seconds_per_url

    @staticmethod
    def _queue(domain, mode):
        return domain.ingest_pending if mode == "ingest" else domain.pending

    def _source_limit(self, total, mode, other_has_work):
        if self.reserve_sources and total > 1 and other_has_work:
            fetch = max(1, min(total - 1, total * self.share // 100))
            return fetch if mode == "fetch" else total - fetch
        return total

    def _global_mode_available(self, mode):
        other = "ingest" if mode == "fetch" else "fetch"
        other_work = self.pending_by_mode[other] or self.outstanding_by_mode[other]
        if self.outstanding_by_mode[mode] >= self._source_limit(self.concurrency, mode, other_work):
            return False
        if self.concurrency == 1 and self.reserve_sources and self.pending_by_mode[other]:
            return mode == min(self.mode_passes, key=lambda m: (self.mode_passes[m], m))
        return True

    def _slot_mode_available(self, domain, mode, limit):
        if not self._queue(domain, mode) or domain.outstanding >= limit:
            return False
        other = "ingest" if mode == "fetch" else "fetch"
        own = domain.ingest_outstanding if mode == "ingest" else domain.outstanding - domain.ingest_outstanding
        other_active = domain.outstanding - own
        if own >= self._source_limit(limit, mode, bool(self._queue(domain, other) or other_active)):
            return False
        if limit == 1 and self.reserve_sources and self._queue(domain, other):
            return mode == min(domain.passes, key=lambda m: (domain.passes[m], m))
        return True

    def _refresh_ready(self, slot_keys: Iterable[str] | None = None) -> None:
        """Index site eligibility without tying every entry to shared credits."""
        for slot_key in list(self.domains) if slot_keys is None else slot_keys:
            domain = self.domains[slot_key]
            if not domain.pending and not domain.ingest_pending:
                for queue in self.ready.values():
                    queue.pop(slot_key, None)
                if not domain.outstanding:
                    del self.domains[slot_key]
                continue
            limit, seconds_per_url = self._admission_limits(slot_key, domain)
            remaining = len(domain.pending) + len(domain.ingest_pending) + domain.outstanding
            priority = remaining * seconds_per_url + domain.jitter
            for mode, queue in self.ready.items():
                if self._slot_mode_available(domain, mode, limit):
                    queue[slot_key] = priority
                else:
                    queue.pop(slot_key, None)

    def _next_ready(self):
        candidates = []
        for mode, queue in self.ready.items():
            if not queue or not self._global_mode_available(mode):
                continue
            if mode == "ingest" and self._processing_limit_reached():
                continue
            slot_key, priority = queue.topitem()
            candidates.append((priority, -self.domains[slot_key].passes[mode], mode == "fetch", slot_key, mode))
        if candidates:
            _, _, _, slot_key, mode = max(candidates)
            return slot_key, mode
        return None

    @staticmethod
    def _remove_feedback_pending(domain, domain_id, count=1):
        domain.feedback_pending[domain_id] -= count
        if domain.feedback_pending[domain_id] == 0:
            del domain.feedback_pending[domain_id]

    def _discard_pending(self, job_id, job):
        if not job.pending:
            return
        self.pending_by_mode[job.batch.processing_mode] -= len(job.pending)
        job.pending.clear()
        touched = set()
        for slot_key, domain in self.domains.items():
            for mode in ("fetch", "ingest"):
                previous = self._queue(domain, mode)
                pending = deque(entry for entry in previous if entry[0] != job_id)
                if len(pending) != len(previous):
                    if job.domain_id is not None:
                        self._remove_feedback_pending(domain, job.domain_id, len(previous) - len(pending))
                    if mode == "ingest":
                        domain.ingest_pending = pending
                    else:
                        domain.pending = pending
                    touched.add(slot_key)
        self._refresh_ready(touched)

    def _load_jobs(self):
        now = monotonic()
        if now < self.next_job_scan or len(self.jobs) >= self.max_active_jobs:
            return
        interval = JOB_RECONCILE_SECONDS if self.job_watch is not None else math.inf
        self.next_job_scan = min(now + interval, min(self.retry_after.values(), default=math.inf))
        touched = set()
        try:
            batches = iter_batches(
                self.pending_dir, self.spider.crawler_id,
                exclude_job_ids=self.finished | self.jobs.keys() | self.retry_after.keys(),
            )
            for batch in islice(batches, self.max_active_jobs - len(self.jobs)):
                job_id = batch.path.stem
                match = re.fullmatch(r"offerer/\d+/domain/(\d+)(?:/[^/]+(?:/\d+)?)?", batch.payload.get("client_reference") or "")
                domain_id = int(match[1]) if match and batch.processing_mode == "ingest" else None
                self.jobs[job_id] = _ActiveJob(batch=batch, pending=set(batch.remaining), domain_id=domain_id)
                self.pending_by_mode[batch.processing_mode] += len(batch.remaining)
                for index in sorted(batch.remaining):
                    host = host_of(batch.urls[index])
                    slot_key = self.policies.resolve(host).request_limits.download_slot or host
                    domain = self.domains.get(slot_key)
                    if domain is None:
                        domain = self.domains[slot_key] = _DomainQueue()
                    self._queue(domain, batch.processing_mode).append((job_id, index))
                    if domain_id is not None:
                        domain.feedback_pending[domain_id] += 1
                    touched.add(slot_key)
        except Exception:
            self.next_job_scan = now + 1
            self.spider.logger.exception("manual_bulk_crawl.queue_failed")
        finally:
            self._refresh_ready(touched)

    def refill(self):
        """Admit URLs from published jobs to the local downloader."""
        if self.closed or self.filling:
            return
        self.filling = True
        try:
            self.retry_after = {job_id: deadline for job_id, deadline in self.retry_after.items()
                                if deadline > monotonic()}
            self._load_jobs()
            while (len(self.inflight_domains) < self.concurrency
                   and not self._work_limit_reached()):
                candidate = self._next_ready()
                if candidate is None:
                    break
                slot_key, mode = candidate
                domain = self.domains[slot_key]
                limit, _ = self._admission_limits(slot_key, domain)
                if not self._slot_mode_available(domain, mode, limit):
                    self._refresh_ready([slot_key])
                    continue
                job_id, index = self._queue(domain, mode)[0]
                job = self.jobs[job_id]
                if not job.batch.path.exists() or is_expired(job.batch.payload):
                    job.failed = True
                    self._discard_pending(job_id, job)
                    self.release_if_drained(job_id, job)
                    continue
                self._queue(domain, mode).popleft()
                if job.domain_id is not None:
                    self._remove_feedback_pending(domain, job.domain_id)
                self.pending_by_mode[mode] -= 1
                self.outstanding_by_mode[mode] += 1
                other = "fetch" if mode == "ingest" else "ingest"
                for passes in (domain.passes, self.mode_passes):
                    passes[other] = max(passes[other], passes[mode])
                    passes[mode] += self.share if mode == "ingest" else 100 - self.share
                job.pending.remove(index)
                domain.outstanding += 1
                domain.ingest_outstanding += int(mode == "ingest")
                self.inflight_domains[job_id, index] = slot_key
                job.inflight.add(index)
                self.inflight.add((job_id, index))
                if job.domain_id is not None:
                    self.admitted_at[job_id,index] = monotonic()
                    active = sum(len(j.inflight) for j in self.jobs.values() if j.domain_id == job.domain_id)
                    self.processing_feedback.admitted(job.domain_id, active)
                self._refresh_ready([slot_key])
                try:
                    self.spider.crawler.engine.crawl(scrapy.Request(
                        job.batch.urls[index],
                        callback=self.parse_ingest if job.batch.processing_mode == "ingest" else self.parse,
                        errback=self.fetch_failed,
                        dont_filter=True,
                        meta={"manual_bulk_crawl_job_id": job_id, "manual_bulk_crawl_index": index,
                              "crawl_job_mode": job.batch.processing_mode},
                    ))
                except Exception:
                    job.failed = True
                    job.inflight.discard(index)
                    self._finish_admission(job_id, index)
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

    async def parse_ingest(self, response):
        """Reuse normal parsing; the item-saved signal acknowledges persistence."""
        self._record_fetch_outcome(response.meta, response.status)
        self._ingest_download_finished(response.meta)
        try:
            items = await self.spider.parse(response)
            for item in items:
                item["ingest_job"] = self._item_context(response.request, response)
            return items
        except Exception:
            self._output_failed(response.meta["manual_bulk_crawl_job_id"],
                                response.meta["manual_bulk_crawl_index"])
            raise

    @staticmethod
    def _item_context(request, response=None):
        return dict(job_id=request.meta["manual_bulk_crawl_job_id"],
                    index=request.meta["manual_bulk_crawl_index"],
                    final_url=response.url if response is not None else request.url,
                    status_code=response.status if response is not None else None,
                    download_latency=request.meta.get("download_latency"))

    def item_saved(self, item, response=None, spider=None):
        context = item.get("ingest_job")
        if context:
            acknowledge = self._save_ingest if self.release_ingest_on_download else self.save
            return acknowledge(context["job_id"], context["index"],
                               download_latency=context["download_latency"],
                               final_url=context["final_url"], status_code=context["status_code"],
                               error=item.get("fail_reason"))
        return None

    def item_failed(self, item, response=None, spider=None, **kwargs):
        context = item.get("ingest_job")
        if context:
            self._output_failed(context["job_id"], context["index"])

    def _output_failed(self, job_id, index):
        """Leave failed output unacknowledged so the existing job retry resumes it."""
        job = self.jobs.get(job_id)
        if job is None or index not in job.inflight or index in job.acknowledging:
            return
        job.failed = True
        job.inflight.discard(index)
        self._finish_admission(job_id, index)
        self._discard_pending(job_id, job)
        self.release_if_drained(job_id, job)
        self.refill()

    def fetch_failed(self, failure):
        meta = failure.request.meta
        job = self.jobs.get(meta["manual_bulk_crawl_job_id"])
        response = getattr(failure.value, "response", None)
        if job is not None and job.batch.processing_mode == "ingest":
            self._record_fetch_outcome(meta, response.status if response is not None else None)
            self._ingest_download_finished(meta)
            # HTTP/network failures produce the same failure records as ordinary
            # crawling and are acknowledged only after those records are written.
            try:
                items = list(self.spider.errback(failure))
            except Exception:
                self._output_failed(failure.request.meta["manual_bulk_crawl_job_id"],
                                    failure.request.meta["manual_bulk_crawl_index"])
                raise
            for item in items:
                item["ingest_job"] = self._item_context(failure.request, getattr(failure.value, "response", None))
            return items
        logger.warning("request.fail", extra={
            "event": "request.fail", "url": failure.request.url, "domain": host_of(failure.request.url),
            "fail_reason": f"HttpError {response.status}" if response is not None else failure.type.__name__,
            "status": response.status if response is not None else None, "source": "manual",
        })
        if response is not None:
            return self.parse(response)
        self.save(meta["manual_bulk_crawl_job_id"], meta["manual_bulk_crawl_index"],
                  final_url=failure.request.url, status_code=None, error=failure.type.__name__)

    def _ingest_download_finished(self, meta):
        if not self.release_ingest_on_download:
            return
        job_id = meta["manual_bulk_crawl_job_id"]
        index = meta["manual_bulk_crawl_index"]
        slot_key = self._release_domain(job_id, index, meta.get("download_latency"))
        if slot_key is not None:
            self._refresh_ready([slot_key])
            self.refill()

    def _finish_admission(self, job_id, index, latency=None):
        key = (job_id, index)
        self.admitted_at.pop(key, None)
        self.inflight.discard(key)
        slot_key = self._release_domain(job_id, index, latency)
        if slot_key is not None:
            self._refresh_ready([slot_key])

    def _release_domain(self, job_id, index, latency=None):
        slot_key = self.inflight_domains.pop((job_id, index), None)
        if slot_key is None:
            return
        domain = self.domains[slot_key]
        domain.outstanding -= 1
        mode = self.jobs[job_id].batch.processing_mode
        domain.ingest_outstanding -= int(mode == "ingest")
        self.outstanding_by_mode[mode] -= 1
        if latency is not None and latency > 0:
            domain.latency = 0.8 * domain.latency + 0.2 * latency
        return slot_key

    def save(self, job_id, index, *, download_latency=None, **result):
        job = self.jobs.get(job_id)
        if job is None or index not in job.inflight or index in job.acknowledging:
            return
        try:
            if not job.failed:
                started = monotonic()
                job.batch.save(index, **result)
                self._record_save(job_id, index, job, started)
        except JobUnavailable:
            job.failed = True
        except Exception:
            job.failed = True
            self.spider.logger.exception("manual_bulk_crawl.storage_failed")
        finally:
            self._finish_save(job_id, index, job, download_latency)

    def _save_ingest(self, job_id, index, *, download_latency=None, **result):
        job = self.jobs.get(job_id)
        if job is None or index not in job.inflight or index in job.acknowledging:
            return None
        job.acknowledging.add(index)
        acknowledged = Deferred()

        def write():
            if job.failed or self.closed:
                return None
            started = monotonic()
            saved = maybeDeferred(deferToThread, job.batch.save, index, **result)
            saved.addCallback(lambda _: self._record_save(job_id, index, job, started))
            saved.addErrback(write_failed)
            return saved

        def write_failed(failure):
            job.failed = True
            if not failure.check(JobUnavailable):
                self.spider.logger.error("manual_bulk_crawl.storage_failed",
                                         exc_info=(failure.type, failure.value, failure.tb))

        def write_finished(_):
            job.acknowledging.discard(index)
            try:
                if self.jobs.get(job_id) is job:
                    self._finish_save(job_id, index, job, download_latency)
            except Exception:
                if acknowledged.called:
                    self.spider.logger.exception("manual_bulk_crawl.acknowledgement_failed")
                else:
                    acknowledged.errback()
            else:
                if not acknowledged.called:
                    acknowledged.callback(None)

        # Keep the internal write alive if Scrapy cancels the signal waiter.
        # Returning its credit early would let a retry race the actual write.
        job.ack_lock.run(write).addBoth(write_finished)
        return acknowledged

    def _record_fetch_outcome(self, meta, status):
        job_id = meta["manual_bulk_crawl_job_id"]
        index = meta["manual_bulk_crawl_index"]
        admitted = self.admitted_at.get((job_id, index))
        job = self.jobs.get(job_id)
        if admitted is None or job is None or job.domain_id is None or meta.get("download_feedback_recorded"):
            return
        meta["download_feedback_recorded"] = True
        self.processing_feedback.downloaded(
            job.domain_id, monotonic() - admitted, http_success=status is not None and 200 <= status < 300,
        )

    def _record_save(self, job_id, index, job, started):
        now = monotonic()
        admitted = self.admitted_at.get((job_id, index))
        if admitted is not None and job.domain_id is not None:
            self.processing_feedback.completed(job.domain_id, now - admitted)
        self.saves += 1
        self.save_seconds += now - started

    def _finish_save(self, job_id, index, job, download_latency):
        job.inflight.discard(index)
        self._finish_admission(job_id, index, download_latency)
        if job.failed:
            self._discard_pending(job_id, job)
        self.release_if_drained(job_id, job)
        self.refill()

    def release_if_drained(self, job_id, job):
        if job.inflight or (job.pending and not job.failed):
            return
        job.batch.close()
        # Only a full scan that hit the job cap may have left queued work.
        if len(self.jobs) == self.max_active_jobs:
            self.next_job_scan = 0.0
        del self.jobs[job_id]
        if job.failed:
            # Drain this job's callbacks before retrying its partition. Retry on
            # a later poll rather than spinning on a broken queue or disk.
            self.retry_after[job_id] = monotonic() + 1
            self.next_job_scan = min(self.next_job_scan, self.retry_after[job_id])
        else:
            self.finished.add(job_id)
