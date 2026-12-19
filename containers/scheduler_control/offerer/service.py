from __future__ import annotations

import json
import logging
import math
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from libs.ipc.domain_ranking import read_ranking
from libs.ipc.jsonio import atomic_write_json
from libs.ipc.queue_scan import list_queued_domain_ids
from libs.ipc.manual_bulk_crawl import write_json
from libs.stats.delta_writer import StatsDeltaWriter, now_iso
from .job_client import CrawlJobClient
from .refill_control import allocate_urls, should_refill
from .selection.base import SelectionStrategy


logger = logging.getLogger("offerer")


@dataclass(frozen=True)
class OffererDerivation:
    """
    How to derive queue dir and shard range from offerer_id.
    """
    queue_dir_template: str
    total_shards: int
    shards_per_offerer: int

    def queue_dir(self, offerer_id: int) -> str:
        return self.queue_dir_template.format(id=offerer_id)

    def shard_range(self, offerer_id: int) -> tuple[int, int]:
        start = offerer_id * self.shards_per_offerer
        end = start + self.shards_per_offerer - 1
        if start < 0 or end >= self.total_shards:
            raise ValueError(f"Offerer {offerer_id} shard range out of bounds: {start}-{end}")
        return start, end


@dataclass(frozen=True)
class OffererConfig:
    offerer_id: int

    scan_interval_sec: int
    max_domain_files: int
    low_watermark_domains: int
    per_domain_url_cap: int

    stats_dir: str

    # Used only when the strategy supports peek_global_candidates.
    # peek_limit = min(slots_to_fill * peek_multiplier, peek_hard_cap).
    peek_multiplier: int = 3
    peek_hard_cap: int = 1000
    job_url_budget: int = 50000
    job_api_url: str = ""
    job_api_max_urls: int = 10000
    max_outstanding_job_urls: int = 100000
    job_probe_urls: int = 8
    job_target_qps: float = 50
    job_binary_ready_url_limit: int = 10000

    def __post_init__(self):
        if self.job_binary_ready_url_limit <= 0:
            raise ValueError("job_binary_ready_url_limit must be positive")
        if self.job_url_budget <= 0:
            raise ValueError("job_url_budget must be positive")
        if self.job_api_max_urls <= 0:
            raise ValueError("job_api_max_urls must be positive")
        if self.job_probe_urls <= 0 or self.scan_interval_sec <= 0:
            raise ValueError("job_probe_urls and scan_interval_sec must be positive")
        if not math.isfinite(self.job_target_qps) or self.job_target_qps < 0:
            raise ValueError("job_target_qps must be finite and nonnegative")
        if self.max_outstanding_job_urls <= 0:
            raise ValueError("max_outstanding_job_urls must be positive")


class OffererService:
    def __init__(
        self,
        cfg: OffererConfig,
        deriv: OffererDerivation,
        selector: SelectionStrategy,
    ):
        self.cfg = cfg
        self.deriv = deriv
        self.selector = selector
        self.stats = StatsDeltaWriter(stats_dir=cfg.stats_dir)
        self._next_shard_offset = 0
        self._job_inventory: tuple[float, dict[int, int]] | None = None
        self._offered_since_snapshot: dict[int, int] = {}
        self._publication_delay_sec = 0.0
        self._has_published = False
        self._observed_completion_qps: dict[int, float] = {}
        self.job_client = CrawlJobClient(cfg.job_api_url, cfg.offerer_id) if cfg.job_api_url else None

    def _rotated_shard_ids(self, offerer_id: int) -> tuple[list[int], int, int, int]:
        shard_start, shard_end = self.deriv.shard_range(offerer_id)
        shard_ids = list(range(shard_start, shard_end + 1))
        if not shard_ids:
            return [], shard_start, shard_end, 0

        offset = self._next_shard_offset % len(shard_ids)
        ordered = shard_ids[offset:] + shard_ids[:offset]
        self._next_shard_offset = (offset + 1) % len(shard_ids)
        return ordered, shard_start, shard_end, offset

    def _publish_domain(self, queue_dir: str, domain_id: int, urls: list[str]) -> str:
        """
        Publish selected URLs through HTTP jobs or the legacy domain-file feed.
        The HTTP outbox contains URLs and domain IDs, never business scores.
        """
        if self.job_client is not None:
            # Preserve committed claims across an API outage or lost HTTP reply.
            outbox = Path(queue_dir) / "dispatch_outbox" / f"{domain_id}.json"
            outbox.parent.mkdir(parents=True, exist_ok=True)
            message = {
                "domain_id": domain_id,
                "urls": urls,
                "reference": self.job_client.new_reference(domain_id),
                "chunk_size": self.cfg.job_api_max_urls,
            }
            write_json(outbox, message)
            return self._dispatch_outbox(outbox, message, reconcile=False)
        Path(queue_dir).mkdir(parents=True, exist_ok=True)
        name = f"domain_{domain_id:06d}.json"
        final_path = str(Path(queue_dir) / name)

        payload = {
            "generated_at": now_iso(),
            "domain_id": domain_id,
            "urls": urls,
        }
        atomic_write_json(final_path, payload)
        return final_path

    def _dispatch_outbox(self, path: Path, message: dict, *, reconcile: bool) -> str:
        domain_id = message["domain_id"]
        if "reference" not in message:
            message["reference"] = self.job_client.new_reference(domain_id)
            write_json(path, message)

        reference = message["reference"]
        urls = message["urls"]
        # Older outbox entries were already bounded to a single API request.
        chunk_size = message.get("chunk_size", len(urls))
        sent = message.get("sent", 0)
        if not 0 <= sent < len(urls):
            raise ValueError(f"Invalid dispatch outbox progress in {path}")
        options = {"reconcile": True} if reconcile else {}
        for offset in range(sent, len(urls), chunk_size):
            chunk_reference = f"{reference}/{offset}" if offset else reference
            end = min(offset + chunk_size, len(urls))
            job_id = self.job_client.submit(domain_id, urls[offset:end], reference=chunk_reference, **options)
            if end < len(urls):
                message["sent"] = end
                write_json(path, message)
        path.unlink()
        return job_id

    def _refill_once_if_needed(self) -> dict:
        if self.job_client is not None:
            outbox = Path(self.deriv.queue_dir(self.cfg.offerer_id)) / "dispatch_outbox"
            entries = sorted(outbox.glob("*.json"), key=lambda p: p.stat().st_mtime_ns)
            if entries:
                # A replayed outbox can span multiple snapshots or already-accepted chunks.
                self._job_inventory = None
                self._offered_since_snapshot.clear()
                self._observed_completion_qps.clear()
            for pending in entries:
                self._dispatch_outbox(pending, json.loads(pending.read_text()), reconcile=True)
            return self._refill_jobs()
        if hasattr(self.selector, "peek_global_candidates"):
            return self._refill_global()
        return self._refill_per_shard()

    def _observe_job_completions(self, pending: dict[int, int], now: float) -> None:
        previous = self._job_inventory
        rates = {}
        if previous is not None:
            started, previous_pending = previous
            elapsed = now - started
            if 1 <= elapsed <= 3 * self.cfg.scan_interval_sec:
                for domain_id, unfinished in pending.items():
                    before = previous_pending.get(domain_id, 0)
                    completed = before + self._offered_since_snapshot.get(domain_id, 0) - unfinished
                    if before > 0 and unfinished > 0 and completed >= 0:
                        current = completed / elapsed
                        rates[domain_id] = 0.5 * (current + self._observed_completion_qps.get(domain_id, current))
        self._job_inventory = now, pending.copy()
        self._offered_since_snapshot.clear()
        self._observed_completion_qps = rates

    def _domain_ranks(self):
        try:
            _, rows = read_ranking()
            return {row[3]: i for i, row in enumerate(rows, 1)}
        except (OSError, TypeError, KeyError, ValueError, IndexError):
            logger.warning("Cannot read domain ranking, sharing full refill budget", exc_info=True)
            return {}

    def _refill_jobs(self):
        refill_started = time.monotonic()
        performance, queue_feedback = self.job_client.performance()
        if (not queue_feedback and self._has_published) or not should_refill(
            performance, queue_feedback, self.cfg.job_binary_ready_url_limit,
            self.cfg.job_target_qps, time.time(),
        ):
            return {"action": "noop", "queue_dir": self.cfg.job_api_url}
        pending, outstanding = self.job_client.inventory_by_domain()
        inventory_ready = time.monotonic()
        self._observe_job_completions(pending, inventory_ready)
        budget = max(0, min(self.cfg.job_url_budget, self.cfg.max_outstanding_job_urls - outstanding))
        if not budget:
            return {"action":"noop","queue_dir":self.cfg.job_api_url,"current_domains":len(pending)}
        interval = self.cfg.scan_interval_sec
        count_limit = min(budget, math.ceil(self.cfg.job_target_qps * interval))
        start,end = self.deriv.shard_range(self.cfg.offerer_id)
        limit = min(self.cfg.peek_hard_cap, 200)
        ranks = self._domain_ranks()
        active = {domain for domain, count in pending.items() if count > 0}
        demand = getattr(self.selector, "demand_candidates", None)
        if demand and active and len(active) <= limit:
            # Preserve refill options for domains already using a slot.
            domain_limits = dict.fromkeys(sorted(active), count_limit)
            free_slots = self.cfg.max_domain_files - len(active)
            new_limit = min(limit - len(active), max(0, free_slots) * self.cfg.peek_multiplier)
            if new_limit:
                new_candidates = self.selector.peek_global_candidates(
                    limit=new_limit, exclude_domain_ids=active, shard_start=start, shard_end=end,
                )
                domain_limits.update(
                    (candidate.domain_id, count_limit)
                    for candidate in new_candidates if candidate.domain_score > 0
                )
            if free_slots > 0:
                domain_limits.update(dict.fromkeys(ranks, count_limit))
            candidates = demand(domain_limits, start, end)
        else:
            candidates = self.selector.peek_global_candidates(
                limit=limit, exclude_domain_ids=set(), shard_start=start, shard_end=end,
            )
            if demand and (candidates or ranks):
                limits = {c.domain_id: count_limit for c in candidates if c.domain_score > 0}
                limits.update(dict.fromkeys(ranks, count_limit))
                candidates = demand(limits, start, end)
        frontier_ready = time.monotonic()
        for domain_id, rate in self._observed_completion_qps.items():
            performance[domain_id] = {**performance.get(domain_id, {}), "observed_completion_qps": rate}
        planning_started = time.monotonic()
        horizon = self.cfg.job_binary_ready_url_limit / self.cfg.job_target_qps
        plan = allocate_urls(
            candidates, pending, performance, ranks, budget=count_limit,
            free_slots=max(0, self.cfg.max_domain_files - len(active)), interval=interval,
            publication_delay=self._publication_delay_sec, probe_urls=self.cfg.job_probe_urls,
            horizon_end=time.time() + self._publication_delay_sec + horizon,
        )
        logger.info("offer.job_plan", extra={
            "event": "offer.job_plan", "plan": plan, "pending": pending,
            "url_budget": count_limit, "allocated_urls": sum(plan.values()),
        })
        plan_ready = time.monotonic()
        claim_seconds = publish_seconds = 0.0
        picked=0
        for c in sorted(candidates,key=lambda c:(-c.domain_score,c.domain_id)):
            amount=plan.get(c.domain_id,0)
            if not amount:continue
            claim_started = time.monotonic()
            urls=self.selector.claim_domain_urls(shard_id=c.shard_id,domain_id=c.domain_id,per_domain_cap=amount)
            publish_started = time.monotonic()
            claim_seconds += publish_started - claim_started
            if urls:
                self._publish_domain(self.deriv.queue_dir(self.cfg.offerer_id),c.domain_id,urls)
                published = time.monotonic()
                publish_seconds += published - publish_started
                self._has_published = True
                self._offered_since_snapshot[c.domain_id] = len(urls)
                picked+=len(urls)
                self.stats.write(source="offerer",counters={"num_scheduled":len(urls)},domains={c.domain_id:{"num_scheduled":len(urls)}})
        if picked:
            publication_delay = time.monotonic() - planning_started
            self._publication_delay_sec = (
                (publication_delay + self._publication_delay_sec) / 2
                if self._publication_delay_sec else publication_delay
            )
        return {"action":"refill","queue_dir":self.cfg.job_api_url,"current_domains":len(pending),
                "new_domains":sum(key not in pending for key in plan),"picked_urls":picked,
                "stage_seconds": {
                    "inventory": round(inventory_ready - refill_started, 3),
                    "frontier": round(frontier_ready - inventory_ready, 3),
                    "feedback": round(planning_started - frontier_ready, 3),
                    "planning": round(plan_ready - planning_started, 3),
                    "claim": round(claim_seconds, 3),
                    "publish": round(publish_seconds, 3),
                }}

    def _refill_per_shard(self) -> dict:
        offerer_id = self.cfg.offerer_id
        queue_dir = self.deriv.queue_dir(offerer_id)

        existing_domain_ids = list_queued_domain_ids(queue_dir)
        cur_count = len(existing_domain_ids)

        if cur_count >= self.cfg.low_watermark_domains:
            return {
                "action": "noop",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
            }

        slots_to_fill = self.cfg.max_domain_files - cur_count
        if slots_to_fill <= 0:
            return {
                "action": "noop",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
            }
        slots_requested = slots_to_fill

        shard_ids, shard_start, shard_end, rotation_offset = self._rotated_shard_ids(offerer_id)

        exclude = set(existing_domain_ids)
        new_domains: dict[int, list[str]] = {}
        domain_counter: dict[int, int] = defaultdict(int)
        shard_domain_counter: dict[int, int] = defaultdict(int)
        shard_url_counter: dict[int, int] = defaultdict(int)
        visited_shards: list[int] = []
        total_picked = 0

        for sid in shard_ids:
            if slots_to_fill <= 0:
                break

            visited_shards.append(sid)
            try:
                per_shard = self.selector.select_by_domain(
                    shard_id=sid,
                    exclude_domain_ids=exclude,
                    per_domain_cap=self.cfg.per_domain_url_cap,
                    max_domains=slots_to_fill,
                )
            except Exception as e:
                logger.error(
                    "offer.shard_error",
                    extra={
                        "event": "offer.shard_error",
                        "shard_id": sid,
                        "error": str(e),
                    },
                )
                self.stats.write(
                    source="offerer",
                    counters={
                        "shard_error": 1,
                        "error_count": 1,
                    },
                )
                continue

            for domain_id, urls in per_shard.items():
                if not urls:
                    continue
                new_domains[domain_id] = urls
                exclude.add(domain_id)
                domain_counter[domain_id] += len(urls)
                shard_domain_counter[sid] += 1
                shard_url_counter[sid] += len(urls)
                total_picked += len(urls)
                slots_to_fill -= 1

        if total_picked == 0:
            self._log_shard_refill(
                visited_shards=visited_shards,
                shard_domain_counter=shard_domain_counter,
                shard_url_counter=shard_url_counter,
                rotation_offset=rotation_offset,
                slots_requested=slots_requested,
            )
            return {
                "action": "refill_empty",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
                "picked_urls": 0,
                "slots_requested": slots_requested,
                "shards": {"start": shard_start, "end": shard_end},
                "shard_rotation_offset": rotation_offset,
                "shards_visited": visited_shards,
                "shard_picked_urls": {},
            }

        self._log_shard_refill(
            visited_shards=visited_shards,
            shard_domain_counter=shard_domain_counter,
            shard_url_counter=shard_url_counter,
            rotation_offset=rotation_offset,
            slots_requested=slots_requested,
        )

        written = 0
        for domain_id, urls in new_domains.items():
            self._publish_domain(queue_dir, domain_id, urls)
            written += 1

        self.stats.write(
            source="offerer",
            counters={
                "num_scheduled": total_picked,
                "offer_refill_slots_requested": slots_requested,
                "offer_refill_slots_filled": written,
                "offer_refill_shards_visited": len(visited_shards),
            },
            domains={
                int(domain_id): {"num_scheduled": cnt}
                for domain_id, cnt in domain_counter.items()
            },
            shards={
                int(shard_id): {
                    "domains": shard_domain_counter[shard_id],
                    "num_scheduled": shard_url_counter[shard_id],
                }
                for shard_id in sorted(shard_url_counter)
            },
        )

        return {
            "action": "refill",
            "queue_dir": queue_dir,
            "current_domains": cur_count,
            "new_domains": written,
            "picked_urls": total_picked,
            "slots_requested": slots_requested,
            "shards": {"start": shard_start, "end": shard_end},
            "shard_rotation_offset": rotation_offset,
            "shards_visited": visited_shards,
            "shard_picked_urls": dict(shard_url_counter),
        }

    def _log_shard_refill(
        self,
        visited_shards: list[int],
        shard_domain_counter: dict[int, int],
        shard_url_counter: dict[int, int],
        rotation_offset: int,
        slots_requested: int,
    ) -> None:
        for shard_id in visited_shards:
            logger.info(
                "offer.refill_shard",
                extra={
                    "event": "offer.refill_shard",
                    "offerer_id": self.cfg.offerer_id,
                    "shard_id": shard_id,
                    "picked_domains": shard_domain_counter.get(shard_id, 0),
                    "picked_urls": shard_url_counter.get(shard_id, 0),
                    "shard_rotation_offset": rotation_offset,
                    "slots_requested": slots_requested,
                },
            )

    def _refill_global(self) -> dict:
        offerer_id = self.cfg.offerer_id
        queue_dir = self.deriv.queue_dir(offerer_id)

        existing_domain_ids = list_queued_domain_ids(queue_dir)
        cur_count = len(existing_domain_ids)

        if cur_count >= self.cfg.low_watermark_domains:
            return {
                "action": "noop",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
            }

        slots_to_fill = self.cfg.max_domain_files - cur_count
        if slots_to_fill <= 0:
            return {
                "action": "noop",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
            }
        slots_requested = slots_to_fill

        shard_start, shard_end = self.deriv.shard_range(offerer_id)
        peek_limit = min(
            slots_to_fill * self.cfg.peek_multiplier,
            self.cfg.peek_hard_cap,
        )
        peek_started = time.monotonic()
        try:
            candidates = self.selector.peek_global_candidates(
                limit=peek_limit,
                exclude_domain_ids=set(existing_domain_ids),
                shard_start=shard_start,
                shard_end=shard_end,
            )
        except Exception as e:
            logger.error(
                "offer.peek_error",
                extra={
                    "event": "offer.peek_error",
                    "error": str(e),
                    "peek_limit": peek_limit,
                    "shard_start": shard_start,
                    "shard_end": shard_end,
                },
            )
            self.stats.write(
                source="offerer",
                counters={"peek_error": 1, "error_count": 1},
            )
            return {
                "action": "refill_empty",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
                "picked_urls": 0,
                "slots_requested": slots_requested,
                "shards": {"start": shard_start, "end": shard_end},
                "shards_visited": [],
                "shard_picked_urls": {},
            }

        peek_elapsed_sec = time.monotonic() - peek_started
        claim_started = time.monotonic()
        new_domains: dict[int, list[str]] = {}
        domain_counter: dict[int, int] = defaultdict(int)
        shard_domain_counter: dict[int, int] = defaultdict(int)
        shard_url_counter: dict[int, int] = defaultdict(int)
        visited_shards: list[int] = []
        skipped_empty = 0
        total_picked = 0

        for cand in candidates:
            if len(new_domains) >= slots_to_fill:
                break
            if cand.domain_id in new_domains:
                continue
            try:
                urls = self.selector.claim_domain_urls(
                    shard_id=cand.shard_id,
                    domain_id=cand.domain_id,
                    per_domain_cap=self.cfg.per_domain_url_cap,
                )
            except Exception as e:
                logger.error(
                    "offer.claim_error",
                    extra={
                        "event": "offer.claim_error",
                        "shard_id": cand.shard_id,
                        "domain_id": cand.domain_id,
                        "error": str(e),
                    },
                )
                self.stats.write(
                    source="offerer",
                    counters={"claim_error": 1, "error_count": 1},
                )
                continue
            if not urls:
                skipped_empty += 1
                continue
            new_domains[cand.domain_id] = urls
            # Each claim is committed by the selector. Publish it immediately
            # so the crawler can consume it while later domains are claimed.
            self._publish_domain(queue_dir, cand.domain_id, urls)
            if cand.shard_id not in shard_url_counter:
                visited_shards.append(cand.shard_id)
            domain_counter[cand.domain_id] += len(urls)
            shard_domain_counter[cand.shard_id] += 1
            shard_url_counter[cand.shard_id] += len(urls)
            total_picked += len(urls)

        logger.info(
            "offer.peek",
            extra={
                "event": "offer.peek",
                "offerer_id": offerer_id,
                "peek_limit": peek_limit,
                "candidates_returned": len(candidates),
                "skipped_empty": skipped_empty,
                "slots_requested": slots_requested,
                "slots_filled": len(new_domains),
                "peek_elapsed_sec": round(peek_elapsed_sec, 3),
                "claim_publish_elapsed_sec": round(time.monotonic() - claim_started, 3),
            },
        )

        if total_picked == 0:
            self._log_shard_refill(
                visited_shards=visited_shards,
                shard_domain_counter=shard_domain_counter,
                shard_url_counter=shard_url_counter,
                rotation_offset=0,
                slots_requested=slots_requested,
            )
            return {
                "action": "refill_empty",
                "queue_dir": queue_dir,
                "current_domains": cur_count,
                "picked_urls": 0,
                "slots_requested": slots_requested,
                "shards": {"start": shard_start, "end": shard_end},
                "shards_visited": visited_shards,
                "shard_picked_urls": {},
            }

        self._log_shard_refill(
            visited_shards=visited_shards,
            shard_domain_counter=shard_domain_counter,
            shard_url_counter=shard_url_counter,
            rotation_offset=0,
            slots_requested=slots_requested,
        )

        written = len(new_domains)
        self.stats.write(
            source="offerer",
            counters={
                "num_scheduled": total_picked,
                "offer_refill_slots_requested": slots_requested,
                "offer_refill_slots_filled": written,
                "offer_refill_shards_visited": len(visited_shards),
                "offer_peek_candidates_returned": len(candidates),
                "offer_claim_empty_skipped": skipped_empty,
            },
            domains={
                int(domain_id): {"num_scheduled": cnt}
                for domain_id, cnt in domain_counter.items()
            },
            shards={
                int(shard_id): {
                    "domains": shard_domain_counter[shard_id],
                    "num_scheduled": shard_url_counter[shard_id],
                }
                for shard_id in sorted(shard_url_counter)
            },
        )

        return {
            "action": "refill",
            "queue_dir": queue_dir,
            "current_domains": cur_count,
            "new_domains": written,
            "picked_urls": total_picked,
            "slots_requested": slots_requested,
            "shards": {"start": shard_start, "end": shard_end},
            "shards_visited": visited_shards,
            "shard_picked_urls": dict(shard_url_counter),
        }

    def run_forever(self) -> None:
        while True:
            started = time.monotonic()
            try:
                res = self._refill_once_if_needed()
                logger.info(
                    "offer.refill",
                    extra={
                        "event": "offer.refill",
                        "elapsed_sec": round(time.monotonic() - started, 3),
                        "action": res.get("action"),
                        "queue_dir": res.get("queue_dir"),
                        "current_domains": res.get("current_domains"),
                        "new_domains": res.get("new_domains", 0),
                        "picked_urls": res.get("picked_urls", 0),
                        "slots_requested": res.get("slots_requested", 0),
                        "shards": res.get("shards"),
                        "shard_rotation_offset": res.get("shard_rotation_offset"),
                        **({"stage_seconds": res["stage_seconds"]} if "stage_seconds" in res else {}),
                        "shards_visited": res.get("shards_visited"),
                        "shard_picked_urls": res.get("shard_picked_urls"),
                    },
                )
            except Exception as e:
                logger.error(
                    "offer.error",
                    extra={"event": "offer.error", "error": str(e)},
                )
                self.stats.write(
                    source="offerer",
                    counters={
                        "offer_error": 1,
                        "error_count": 1,
                    },
                )
            time.sleep(5 if self.job_client else self.cfg.scan_interval_sec)
