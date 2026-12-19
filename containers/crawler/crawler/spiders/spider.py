from __future__ import annotations

import logging
from concurrent.futures.process import BrokenProcessPool

from w3lib.url import canonicalize_url
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import scrapy
from scrapy import signals
from scrapy.exceptions import DontCloseSpider, IgnoreRequest
from scrapy.spidermiddlewares.httperror import HttpError
from twisted.internet import task as twisted_task

from crawler.items import PageItem
from crawler.dispatch_defaults import is_api_request
from crawler.queue_consumer import QueueConsumer
from crawler.manual_bulk_crawls import ManualBulkCrawlConsumer
from crawler.spiders.parser import CanonicalLinkExtractor, HtmlParserPool
from libs.obslog import configure as configure_logging
from libs.urls import domain_of, host_of

logger = logging.getLogger("crawler")

ACCEPTED_CONTENT_TYPES = ["text/html", "application/xhtml+xml"]

MAX_HEADER_VALUE_LEN = 500


def _source(request) -> str:
    return "manual" if is_api_request(request) else "normal"

class HtmlSpider(scrapy.Spider):
    name = "html_spider"

    def __init__(self, crawler_id: int = 0, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.crawler_id = int(crawler_id)
        configure_logging(service="crawler", worker_id=self.crawler_id)
        self._max_slot_active = 0
        self._max_transferring = 0
        self._max_slot_queue = 0
        self._pending_requests = 0
        self._max_pending_requests = 0
        self._domain_pending: dict[int, int] = {}
        self._heartbeat_task: twisted_task.LoopingCall | None = None
        self._top_up_task: twisted_task.LoopingCall | None = None
        # Results written to crawl_result since the last heartbeat (JsonPipeline).
        self.items_written = 0
        self.items_ok = 0
        self._parser_failed = False

    @classmethod
    def from_crawler(cls, crawler, *args, **kwargs):
        spider = super().from_crawler(crawler, *args, **kwargs)

        qtpl = crawler.settings["URL_QUEUE_TEMPLATE"]
        job_input = spider._job_input = crawler.settings.getbool("IPC_JOB_INGEST_ENABLED", False)
        spider.queue = None if job_input else QueueConsumer(queue_dir=qtpl.format(id=spider.crawler_id))
        spider.manual_bulk_crawls = ManualBulkCrawlConsumer(spider)
        spider.html_parser_pool = HtmlParserPool(
            crawler.settings.getint("PARSER_PROCESSES", 4),
            on_broken=spider._parser_pool_broken,
        )

        spider.domain_low_watermark = max(
            0, crawler.settings.getint("IPC_DOMAIN_LOW_WATERMARK", 10)
        )

        crawler.signals.connect(spider.on_idle, signal=signals.spider_idle)
        crawler.signals.connect(spider.req_scheduled, signal=signals.request_scheduled)
        crawler.signals.connect(spider.req_start, signal=signals.request_reached_downloader)
        crawler.signals.connect(spider.req_end, signal=signals.response_received)
        crawler.signals.connect(spider.req_dropped, signal=signals.request_dropped)
        crawler.signals.connect(spider.spider_opened, signal=signals.spider_opened)
        crawler.signals.connect(spider.spider_closed, signal=signals.spider_closed)

        spider.heartbeat_interval_sec = float(
            crawler.settings.getfloat("OBSLOG_HEARTBEAT_SEC", 5.0)
        )
        spider.top_up_interval_sec = float(
            crawler.settings.getfloat("IPC_TOP_UP_INTERVAL_SEC", 5.0)
        )

        return spider

    def _set_inflight_stats(self):
        stats = getattr(self.crawler, "stats", None)
        if stats is None:
            return
        runtime = self._downloader_runtime()
        stats.set_value("inflight/current", runtime["slot_active"])
        stats.set_value("inflight/max", self._max_slot_active)
        stats.set_value("pending/current", self._pending_requests)
        stats.set_value("pending/max", self._max_pending_requests)
        stats.set_value("active_domains/current", len(self._domain_pending))
        stats.set_value("transferring/current", runtime["transferring"])
        stats.set_value("transferring/max", self._max_transferring)
        stats.set_value("slot_queue/current", runtime["slot_queue"])
        stats.set_value("slot_queue/max", self._max_slot_queue)

    def _downloader_runtime(self) -> dict[str, int]:
        downloader = getattr(getattr(self.crawler, "engine", None), "downloader", None)
        slots = getattr(downloader, "slots", {}) or {}

        transferring = 0
        slot_queue = 0
        slot_active = 0

        for slot in slots.values():
            transferring += len(getattr(slot, "transferring", ()) or ())
            slot_queue += len(getattr(slot, "queue", ()) or ())
            slot_active += len(getattr(slot, "active", ()) or ())

        self._max_transferring = max(self._max_transferring, transferring)
        self._max_slot_queue = max(self._max_slot_queue, slot_queue)
        self._max_slot_active = max(self._max_slot_active, slot_active)

        return {
            "transferring": transferring,
            "slot_queue": slot_queue,
            "slot_active": slot_active,
            "slots": len(slots),
        }
    
    def _count_domains_at_limit(self) -> int:
        downloader = getattr(getattr(self.crawler, "engine", None), "downloader", None)
        slots = getattr(downloader, "slots", {}) or {}

        at_limit = 0
        default_limit = self.crawler.settings.getint("CONCURRENT_REQUESTS_PER_DOMAIN", 16)
        for s in slots.values():
            count = len(getattr(s, "active", ()) or ())
            if count > 0:
                limit = int(getattr(s, "concurrency", default_limit) or default_limit)
                if count >= limit:
                    at_limit += 1

        return at_limit

    def _scraper_runtime(self) -> dict[str, int | float]:
        scraper = getattr(getattr(self.crawler, "engine", None), "scraper", None)
        slot = getattr(scraper, "slot", None)

        active_size = int(getattr(slot, "active_size", 0) or 0)
        max_active_size = int(
            getattr(
                slot,
                "max_active_size",
                self.crawler.settings.getint("SCRAPER_SLOT_MAX_ACTIVE_SIZE"),
            )
            or 0
        )
        active_size_ratio = (
            round(active_size / max_active_size, 4) if max_active_size > 0 else 0.0
        )

        return {
            "itemproc_size": int(getattr(slot, "itemproc_size", 0) or 0),
            "active_size_ratio": active_size_ratio,
        }

    def _scheduler_runtime(self) -> dict[str, int]:
        engine = getattr(self.crawler, "engine", None)
        slot = getattr(engine, "_slot", None) or getattr(engine, "slot", None)
        scheduler = getattr(slot, "scheduler", None)
        try:
            scheduler_size = len(scheduler or ())
        except TypeError:
            scheduler_size = 0

        return {
            "engine_slot_inprogress": len(getattr(slot, "inprogress", ()) or ()),
            "scheduler_size": scheduler_size,
        }

    def _log(self, message: str):
        runtime = self._downloader_runtime()
        logger.info(
            message,
            extra={
                "event": "spider.stats",
                "active_domains": len(self._domain_pending),
                "pending": self._pending_requests,
                "pending_max": self._max_pending_requests,
                "inflight": runtime["slot_active"],
                "inflight_max": self._max_slot_active,
                "transferring": runtime["transferring"],
                "transferring_max": self._max_transferring,
                "slot_queue": runtime["slot_queue"],
                "slot_queue_max": self._max_slot_queue,
                "slot_active": runtime["slot_active"],
                "slots": runtime["slots"],
            },
        )

    def _build_request(self, url: str, domain_id: int) -> scrapy.Request:
        self._domain_pending[domain_id] = self._domain_pending.get(domain_id, 0) + 1
        return scrapy.Request(
            url=url,
            callback=self.parse,
            errback=self.errback,
            meta={"source_url": url, "_track_domain_id": domain_id},
        )

    def _response_metadata(self, response) -> dict:
        def header_text(name: str) -> str | None:
            raw = response.headers.get(name)
            if raw is None:
                return None
            value = raw.decode("utf-8", errors="replace").strip()
            return value[:MAX_HEADER_VALUE_LEN] or None

        last_modified = None
        raw_last_modified = header_text("Last-Modified")
        if raw_last_modified:
            try:
                dt = parsedate_to_datetime(raw_last_modified)
                if dt.tzinfo is None:
                    last_modified = dt.replace(tzinfo=timezone.utc).isoformat()
                else:
                    last_modified = dt.astimezone(timezone.utc).isoformat()
            except (TypeError, ValueError, IndexError, OverflowError):
                last_modified = None

        redirect_hop_count = int(response.meta.get("redirect_times") or 0)
        return {
            "last_modified": last_modified,
            "etag": header_text("ETag"),
            "cache_control": header_text("Cache-Control"),
            "is_redirect": redirect_hop_count > 0,
            "redirect_hop_count": redirect_hop_count,
        }


    def _reserve_urls(self, reason: str, force: bool = False) -> list[tuple[int, str]]:
        if self._parser_failed or getattr(self, "_job_input", False):
            return []
        needs_domains = len(self._domain_pending) < self.domain_low_watermark
        if not force and not needs_domains:
            return []

        pending_before = self._pending_requests
        slots = self.domain_low_watermark - len(self._domain_pending)
        if slots <= 0:
            slots = 1 if force else 0
        if slots <= 0:
            return []

        batch = self.queue.pop_domain_batches(
            limit=slots,
            exclude_domain_ids=set(self._domain_pending.keys()),
        )

        reserved: list[tuple[int, str]] = []
        for domain_id, urls in batch.items():
            for url in urls:
                reserved.append((domain_id, url))
            self._pending_requests += len(urls)

        if reserved:
            self._max_pending_requests = max(self._max_pending_requests, self._pending_requests)
            self._set_inflight_stats()
            self._log(
                "Top-up loaded "
                f"{len(reserved)} requests in {len(batch)} domain files, reason={reason}, "
                f"pending_before={pending_before}, pending_after={self._pending_requests}, "
                f"new_domains={len(batch)}"
            )
        elif force or needs_domains:
            self._set_inflight_stats()
            self._log(
                f"Top-up found no batch, reason={reason}, "
                f"pending_before={pending_before}, pending_after={self._pending_requests}"
            )

        return reserved

    def _schedule_reserved_urls(self, entries: list[tuple[int, str]]) -> int:
        for domain_id, url in entries:
            self.crawler.engine.crawl(self._build_request(url, domain_id))
        return len(entries)

    def _maybe_top_up(self, reason: str, force: bool = False) -> int:
        entries = self._reserve_urls(reason=reason, force=force)
        return self._schedule_reserved_urls(entries)

    def _finish_owned_request(self, reason: str, domain_id: int = 0) -> None:
        self._pending_requests = max(0, self._pending_requests - 1)
        if domain_id and domain_id in self._domain_pending:
            self._domain_pending[domain_id] -= 1
            if self._domain_pending[domain_id] <= 0:
                del self._domain_pending[domain_id]
        self._set_inflight_stats()
        if len(self._domain_pending) < self.domain_low_watermark:
            self._maybe_top_up(reason=f"{reason}_low_watermark")

    def spider_opened(self, spider=None):
        settings = self.crawler.settings
        parser_processes = settings.getint("PARSER_PROCESSES", 4)
        self.manual_bulk_crawls.start()
        logger.info(
            "crawler.config",
            extra={
                "event": "crawler.config",
                "parser_processes": parser_processes,
                "throttle_mode": settings.get("CRAWLER_THROTTLE_MODE", "fixed"),
                "autothrottle_enabled": settings.getbool("AUTOTHROTTLE_ENABLED"),
                "concurrent_requests": settings.getint("CONCURRENT_REQUESTS"),
                "scraper_slot_max_active_size": settings.getint(
                    "SCRAPER_SLOT_MAX_ACTIVE_SIZE"
                ),
                "concurrent_requests_per_domain": settings.getint(
                    "CONCURRENT_REQUESTS_PER_DOMAIN"
                ),
                "download_delay": settings.getfloat("DOWNLOAD_DELAY"),
                "autothrottle_target_concurrency": settings.getfloat(
                    "AUTOTHROTTLE_TARGET_CONCURRENCY", 0.0
                ),
                "autothrottle_start_delay": settings.getfloat(
                    "AUTOTHROTTLE_START_DELAY", 0.0
                ),
                "autothrottle_max_delay": settings.getfloat(
                    "AUTOTHROTTLE_MAX_DELAY", 0.0
                ),
                "link_extractor": CanonicalLinkExtractor.__name__,
            },
        )
        self._set_inflight_stats()
        if self.heartbeat_interval_sec > 0 and self._heartbeat_task is None:
            self._heartbeat_task = twisted_task.LoopingCall(self._emit_heartbeat)
            self._heartbeat_task.start(self.heartbeat_interval_sec, now=False)
        if self.top_up_interval_sec > 0 and self._top_up_task is None:
            self._top_up_task = twisted_task.LoopingCall(self._periodic_top_up)
            self._top_up_task.start(self.top_up_interval_sec, now=False)

    def spider_closed(self, spider=None, reason: str | None = None):
        self.manual_bulk_crawls.close()
        if self._heartbeat_task is not None and self._heartbeat_task.running:
            self._heartbeat_task.stop()
        self._heartbeat_task = None
        if self._top_up_task is not None and self._top_up_task.running:
            self._top_up_task.stop()
        self._top_up_task = None
        return self.html_parser_pool.close()

    def _parser_pool_broken(self) -> None:
        self._worker_pool_broken("parser_pool_broken", "parser.pool_broken", "parser/pool_broken")

    def _writer_pool_broken(self) -> None:
        self._worker_pool_broken("json_writer_pool_broken", "json_writer.pool_broken",
                                 "json_writer/pool_broken")

    def _worker_pool_broken(self, reason, event, counter) -> None:
        if self._parser_failed:
            return
        self._parser_failed = True
        # Stop refilling manual work while its already active callbacks drain.
        # spider_closed still closes job files after those callbacks finish.
        self.manual_bulk_crawls.closed = True
        if self.manual_bulk_crawls.poller.running:
            self.manual_bulk_crawls.poller.stop()
        self.crawler.stats.inc_value(counter)
        logger.critical(
            event,
            extra={"event": event, "reason": reason},
        )
        # Do not await closure inside a response callback: Scrapy must wait for
        # that callback to finish before it can close the spider. Supervisor's
        # autorestart=true restarts the worker even after a clean exit.
        self.crawler.engine.close_spider(self, reason=reason).addErrback(
            lambda failure: logger.error("Worker failure shutdown failed: %s", failure),
        )

    def _emit_heartbeat(self):
        runtime = self._downloader_runtime()
        scraper_runtime = self._scraper_runtime()
        scheduler_runtime = self._scheduler_runtime()
        domains_at_limit = self._count_domains_at_limit()
        downloader = getattr(getattr(self.crawler, "engine", None), "downloader", None)
        manual_active = sum(
            is_api_request(r) for r in getattr(downloader, "active", ()) or ()
        )
        stats = self.crawler.stats
        consumer = self.manual_bulk_crawls
        items_written, items_ok = self.items_written, self.items_ok
        self.items_written = self.items_ok = 0

        logger.info(
            "spider.heartbeat",
            extra={
                "event": "spider.heartbeat",
                "parser_inflight": self.html_parser_pool.inflight,
                "parser_waiting": self.html_parser_pool.waiting,
                "json_writer_pending": stats.get_value("json_writer/pending", 0),
                "json_writer_errors": stats.get_value("json_writer/errors", 0),
                "json_writer_inflight_batches": stats.get_value("json_writer/inflight_batches", 0),
                "json_writer_buffered_bytes": stats.get_value("json_writer/buffered_bytes", 0),
                "json_writer_batches": stats.get_value("json_writer/batches", 0),
                "active_domains": len(self._domain_pending),
                "pending": self._pending_requests,
                "pending_max": self._max_pending_requests,
                "inflight": runtime["slot_active"],
                "inflight_max": self._max_slot_active,
                "transferring": runtime["transferring"],
                "transferring_max": self._max_transferring,
                "slot_queue": runtime["slot_queue"],
                "slot_queue_max": self._max_slot_queue,
                "slot_active": runtime["slot_active"],
                "slots": runtime["slots"],
                "scraper_active_size_ratio": scraper_runtime["active_size_ratio"],
                "scraper_itemproc_size": scraper_runtime["itemproc_size"],
                "engine_slot_inprogress": scheduler_runtime["engine_slot_inprogress"],
                "scheduler_size": scheduler_runtime["scheduler_size"],
                "domains_at_limit": domains_at_limit,
                # Per-source counters; dequeued and save totals are cumulative.
                "manual_active": manual_active,
                "normal_active": len(getattr(downloader, "active", ()) or ()) - manual_active,
                "manual_outstanding": len(consumer.inflight),
                "dequeued_normal": stats.get_value("scheduler/dequeued/normal", 0),
                "dequeued_manual": stats.get_value("scheduler/dequeued/manual", 0),
                "manual_saves": consumer.saves,
                "manual_save_ms": round(consumer.save_seconds * 1000),
                "items_written": items_written,
                "items_ok": items_ok,
            },
        )

    async def start(self):
        for domain_id, url in self._reserve_urls(reason="start", force=True):
            yield self._build_request(url, domain_id)

    def _periodic_top_up(self):
        if getattr(self, "_job_input", False):
            return
        if len(self._domain_pending) < self.domain_low_watermark:
            self._maybe_top_up(reason="periodic")

    def on_idle(self):
        self._maybe_top_up(reason="idle", force=True)
        raise DontCloseSpider

    async def parse(self, response):
        reason = "parse"
        try:
            fields = None
            ctype = response.headers.get("Content-Type", b"").decode("latin-1").lower()
            if not any(t in ctype for t in ACCEPTED_CONTENT_TYPES):
                reason = "non_html"
            else:
                fields = await self.html_parser_pool.parse(response)
            return list(self._parse_response(response, fields))
        except BrokenProcessPool:
            reason = "parser_pool_broken"
            self.crawler.stats.inc_value("parser/interrupted")
            logger.error(
                "parser.interrupted",
                extra={
                    "event": "parser.interrupted", "url": response.url,
                    "source_url": response.meta.get("source_url", response.url),
                    "domain_id": response.meta.get("_track_domain_id", 0),
                    "reason": reason,
                },
            )
            raise
        except Exception as exc:
            reason = "parse_error"
            return [self._parse_error_item(response, exc)]
        except BaseException:
            reason = "parse_error"
            raise
        finally:
            if "manual_bulk_crawl_job_id" not in response.meta:
                self._finish_owned_request(
                    reason=reason, domain_id=response.meta.get("_track_domain_id", 0),
                )

    def _parse_error_item(self, response, exc: Exception) -> PageItem:
        url = response.url
        domain = None
        try:
            url = canonicalize_url(url)
            domain = domain_of(url)
        except Exception:
            pass
        fail_reason = f"ParseError {type(exc).__name__}"
        logger.error(
            "parse.failed",
            exc_info=exc,
            extra={
                "event": "parse.failed",
                "url": url,
                "domain": host_of(url),
                "fail_reason": fail_reason,
            },
        )
        return PageItem(
            url=url,
            domain=domain,
            fail_reason=fail_reason,
            content=None,
            outlinks=[],
            title=None,
            hreflang_count=0,
            has_json_ld=False,
            last_modified=None,
            etag=None,
            cache_control=None,
            is_redirect=bool(response.meta.get("redirect_times")),
            redirect_hop_count=int(response.meta.get("redirect_times") or 0),
        )

    def _parse_response(self, response, fields=None):
        url = canonicalize_url(response.url)
        source_url = response.meta.get("source_url", response.url)
        fetched_url = canonicalize_url(response.url)
        domain = domain_of(fetched_url)

        # Header values are not UTF-8: servers put latin-1 or Shift-JIS file
        # names in Content-Type. latin-1 maps every byte, and the media type
        # we match is ASCII, so the check cannot fail on such bytes.
        ctype = response.headers.get("Content-Type", b"").decode("latin-1").lower()
        if not any(t in ctype for t in ACCEPTED_CONTENT_TYPES):
            yield PageItem(
                url=url,
                domain=domain,
                fail_reason="NonHTML content-type",
                content=None,
                outlinks=[],
                title=None,
                hreflang_count=0,
                has_json_ld=False,
                **self._response_metadata(response),
            )
            return

        yield PageItem(
            url=url,
            domain=domain,
            fail_reason=None,
            content=response.text,
            **fields,
            **self._response_metadata(response),
        )

    def errback(self, failure):
        url = canonicalize_url(failure.request.url)
        source_url = failure.request.meta.get("source_url", failure.request.url)
        track_domain_id = failure.request.meta.get("_track_domain_id", 0)
        fetched_url = canonicalize_url(failure.request.url)
        domain = domain_of(fetched_url)

        item = PageItem(
            url=url,
            domain=domain,
            fail_reason=failure.type.__name__,
            content=None,
            outlinks=[],
            title=None,
            hreflang_count=0,
            has_json_ld=False,
            last_modified=None,
            etag=None,
            cache_control=None,
            is_redirect=bool(failure.request.meta.get("redirect_times")),
            redirect_hop_count=int(failure.request.meta.get("redirect_times") or 0),
        )

        status = None
        if failure.check(HttpError):
            status = failure.value.response.status
            item["fail_reason"] = f"HttpError {status}"
        elif failure.check(IgnoreRequest):
            item["fail_reason"] = f"IgnoreRequest {failure.getErrorMessage()}"
            if "exceeded DOWNLOAD_MAXSIZE" in item["fail_reason"]:
                item["fail_reason"] = f"IgnoreRequest exceeded DOWNLOAD_MAXSIZE"

        logger.warning(
            "request.fail",
            extra={
                "event": "request.fail",
                "url": url,
                "domain": host_of(url),
                "fail_reason": item["fail_reason"],
                "status": status,
                "source": "normal",
            },
        )
        if "manual_bulk_crawl_job_id" not in failure.request.meta:
            self._finish_owned_request(reason="errback", domain_id=track_domain_id)
        yield item

    def req_scheduled(self, request):
        logger.info(
            "request.scheduled",
            extra={
                "event": "request.scheduled",
                "url": request.url,
                "domain": host_of(request.url),
            },
        )
    def req_dropped(self, request, spider=None):
        # The scheduler can drop an owned request (e.g. a redirect target the
        # dupefilter has seen); neither parse nor errback runs for it then.
        domain_id = request.meta.get("_track_domain_id")
        if domain_id:
            self._finish_owned_request(reason="dropped", domain_id=domain_id)

    def req_start(self, request):
        t = datetime.now()
        request.meta["t_down_start"] = t
        logger.info(
            "request.start",
            extra={
                "event": "request.start",
                "url": request.url,
                "domain": host_of(request.url),
                "source": _source(request),
            },
        )
    def req_end(self, response, request):
        t = datetime.now()
        started = request.meta.get("t_down_start", t)
        downloader_total_ms = int((t - started).total_seconds() * 1000)
        
        download_latency = response.meta.get("download_latency")
        download_latency_ms = (
            int(download_latency * 1000) if download_latency is not None else None
        )
        logger.info(
            "request.end",
            extra={
                "event": "request.end",
                "url": request.url,
                "domain": host_of(request.url),
                "source": _source(request),
                "status": response.status,
                "latency_ms": downloader_total_ms,
                "download_latency_ms": download_latency_ms,
                "pre_response_ms": (
                    downloader_total_ms - download_latency_ms
                    if download_latency_ms is not None else None
                ),
            },
        )
