from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dt_time, timezone

from sqlalchemy import text
from sqlalchemy.orm import sessionmaker


logger = logging.getLogger("gc")

# yb_hash_code(url) is a 16-bit hash; the frozen eviction walks it in slices of
# this width (1024 slices per shard, ~10^4-10^5 rows each in prod).
YB_HASH_SPACE = 65536
FROZEN_EVICT_HASH_WIDTH = 64


@dataclass(frozen=True)
class FrontierGCConfig:
    total_shards: int

    # Freeze a domain once it holds > frontier_cap pending URLs AND its fetch
    # yield is < yield_floor. sample_percent finds candidates before exact
    # verification. See docs/06 for the tuning rationale.
    frontier_cap: int
    yield_floor: float
    sample_percent: float

    # Evict never-scheduled frontier rows older than these many days
    # (frozen domains drain faster), in trickle batches.
    stale_pending_days: int
    frozen_pending_days: int
    batch_size: int

    # Daily UTC schedule, mirroring the accounting roll-off.
    run_hour_utc: int
    run_minute_utc: int
    check_interval_sec: int
    catch_up_on_start: bool
    # Frozen-domain eviction. True: walk the shard's primary key in
    # yb_hash_code(url) slices (YugabyteDB) and delete frozen-domain rows slice
    # by slice, with no ORDER BY. Every statement is a bounded primary-key range
    # read, and rows deleted in earlier slices are never read again. False: the
    # previous single query over all frozen domains ordered by first_seen, which
    # sorts every eligible row of the shard and fails with temp_file_limit once
    # a frozen domain holds several million rows (kill switch).
    frozen_evict_hash_sliced: bool = True
    # Stop frozen-domain eviction in a shard after this many rows per daily
    # pass (whole batches, so up to batch_size - 1 more); later passes evict
    # the rest. Bounds the delete/tombstone load. 0 = no limit.
    frozen_evict_max_rows_per_shard: int = 0
    # Freeze rule. True: freeze on the recent fetch success rate,
    # ok / (ok + fail) from domain_stats_daily over the last
    # freeze_window_days days (today included). pending > frontier_cap is what
    # makes an unfrozen domain eligible for freezing; a small frontier is not a
    # reason to unfreeze, because a frozen domain's frontier shrinks by design
    # (no new links, frozen eviction):
    #   not frozen and pending <= frontier_cap     -> keep     (pending_under_cap)
    #   ok + fail < freeze_min_attempts            -> unfreeze (low_activity) if frozen,
    #                                                 else keep (insufficient_attempts)
    #   success < freeze_success_floor             -> freeze   (low_success)
    #   success >= unfreeze_success_floor          -> unfreeze (healthy)
    #   otherwise                                  -> keep     (hysteresis)
    # False: the previous rule (kill switch), pending > frontier_cap and
    # rows-with-last_fetch_ok / all-rows < yield_floor. That ratio is the share
    # of the domain's known URLs ever fetched, not a success rate, so a domain
    # whose fetches all succeed is frozen once its frontier is large enough.
    freeze_by_success_rate: bool = True
    freeze_window_days: int = 7
    freeze_success_floor: float = 0.5
    unfreeze_success_floor: float = 0.75
    freeze_min_attempts: int = 200
    # Log the freeze/unfreeze decisions without writing domain_state.
    freeze_dry_run: bool = False
    # Kill switch for the cap part of the rule above: True restores the
    # previous behaviour, where any frozen domain with pending <= frontier_cap
    # is unfrozen (pending_under_cap) whatever its success rate. With frozen
    # eviction that unfreezes failing domains as soon as eviction brings them
    # under the cap.
    unfreeze_under_cap: bool = False


class FrontierGCService:
    """Bounds the crawl frontier so no single eTLD+1 accumulates an unbounded
    backlog of never-fetched URLs. Each daily pass, per shard: refresh
    `domain_state.discovery_frozen` from current pending/yield, then evict
    stale never-scheduled rows in trickle batches. Does not touch
    `url_state_history`.
    """

    def __init__(self, cfg: FrontierGCConfig, Session: sessionmaker):
        if not (0.0 <= cfg.freeze_success_floor <= cfg.unfreeze_success_floor <= 1.0):
            raise ValueError("need 0 <= freeze_success_floor <= unfreeze_success_floor <= 1")
        if cfg.freeze_window_days < 1 or cfg.freeze_min_attempts < 0:
            raise ValueError("freeze_window_days must be >= 1 and freeze_min_attempts >= 0")
        self.cfg = cfg
        self.Session = Session
        self._last_run_for_day: date | None = None

    @staticmethod
    def _tcur(shard_id: int) -> str:
        return f"url_state_current_{shard_id:03d}"

    # --- freeze refresh -------------------------------------------------

    def _candidate_domains(self, shard_id: int) -> tuple[set[int], set[int]]:
        """Domains worth an exact re-check: those that look oversized in a cheap
        sample (estimated pending over half the cap, leaving noise headroom),
        plus every currently frozen domain so it can be re-judged.
        Returns (candidates, currently frozen)."""
        tcur = self._tcur(shard_id)
        # YSQL does not support TABLESAMPLE, so this is an exact count instead
        # of a sample-based estimate (sample_percent is unused here as a
        # result; it still applies to scripts/oneoff_drop_trap_frontier.py).
        sql = text(f"""
            SELECT domain_id, count(*) AS c
            FROM {tcur}
            WHERE should_crawl = TRUE
            GROUP BY domain_id
            HAVING count(*) > (:cap / 2.0)
        """)
        with self.Session() as sess:
            sampled = {
                r[0]
                for r in sess.execute(sql, {"cap": self.cfg.frontier_cap}).fetchall()
            }
            frozen = {
                r[0]
                for r in sess.execute(
                    text(
                        "SELECT domain_id FROM domain_state "
                        "WHERE shard_id = :s AND discovery_frozen = TRUE"
                    ),
                    {"s": shard_id},
                ).fetchall()
            }
        return sampled | frozen, frozen

    def _recent_fetch_stats(self, domain_ids: list[int]) -> dict[int, tuple[int, int]]:
        """(ok, fail) per domain over the last freeze_window_days days, today included.
        One read of the domain_stats_daily primary key (domain_id, event_date)."""
        if not domain_ids:
            return {}
        with self.Session() as sess:
            rows = sess.execute(
                text(
                    "SELECT domain_id, COALESCE(sum(num_fetch_ok), 0), COALESCE(sum(num_fetch_fail), 0) "
                    "FROM domain_stats_daily "
                    "WHERE domain_id = ANY(:ids) AND event_date > current_date - :days "
                    "GROUP BY domain_id"
                ),
                {"ids": list(domain_ids), "days": self.cfg.freeze_window_days},
            ).fetchall()
        return {int(r[0]): (int(r[1]), int(r[2])) for r in rows}

    def freeze_decision(self, pending: int, ok: int, fail: int, frozen: bool) -> tuple[bool, str]:
        """Target discovery_frozen and the reason, for the success-rate rule."""
        if pending <= self.cfg.frontier_cap and (not frozen or self.cfg.unfreeze_under_cap):
            return False, "pending_under_cap"
        attempts = ok + fail
        if attempts < self.cfg.freeze_min_attempts or attempts == 0:
            # Too few fetches to judge. A frozen domain this quiet costs the
            # system next to nothing, so let it collect links again; if it grows
            # past the cap and fails, it is frozen again on evidence.
            if frozen:
                return False, "low_activity"
            return False, "insufficient_attempts"
        success = ok / attempts
        if success < self.cfg.freeze_success_floor:
            return True, "low_success"
        if success >= self.cfg.unfreeze_success_floor:
            return False, "healthy"
        return frozen, "hysteresis"

    def _refresh_freeze(self, shard_id: int) -> dict[str, int]:
        if self.cfg.freeze_by_success_rate:
            return self._refresh_freeze_success_rate(shard_id)
        return self._refresh_freeze_yield(shard_id)

    def _refresh_freeze_success_rate(self, shard_id: int) -> dict[str, int]:
        tcur = self._tcur(shard_id)
        froze = unfroze = 0
        candidates, frozen_now = self._candidate_domains(shard_id)
        stats = self._recent_fetch_stats(sorted(candidates))
        for domain_id in sorted(candidates):
            with self.Session() as sess:
                pending = int(sess.execute(
                    text(f"SELECT count(*) FROM {tcur} WHERE domain_id = :d AND should_crawl = TRUE"),
                    {"d": domain_id},
                ).scalar() or 0)
                ok, fail = stats.get(domain_id, (0, 0))
                was_frozen = domain_id in frozen_now
                target, reason = self.freeze_decision(pending, ok, fail, was_frozen)
                changed = 0
                if target != was_frozen and not self.cfg.freeze_dry_run:
                    changed = sess.execute(
                        text(
                            "UPDATE domain_state SET discovery_frozen = :f "
                            "WHERE domain_id = :d AND discovery_frozen IS DISTINCT FROM :f"
                        ),
                        {"f": target, "d": domain_id},
                    ).rowcount
                    sess.commit()
            if target == was_frozen:
                continue
            attempts = ok + fail
            event = "gc.freeze" if target else "gc.unfreeze"
            logger.info(
                event,
                extra={"event": event, "shard_id": shard_id, "domain_id": domain_id,
                       "pending": pending, "fetch_ok": ok, "fetch_fail": fail,
                       "success": round(ok / attempts, 5) if attempts else None,
                       "window_days": self.cfg.freeze_window_days, "reason": reason,
                       "dry_run": self.cfg.freeze_dry_run, "applied": bool(changed)},
            )
            if changed:
                if target:
                    froze += 1
                else:
                    unfroze += 1
        return {"froze": froze, "unfroze": unfroze}

    def _refresh_freeze_yield(self, shard_id: int) -> dict[str, int]:
        """Previous rule, kept behind freeze_by_success_rate=False."""
        tcur = self._tcur(shard_id)
        froze = unfroze = 0
        candidates, _ = self._candidate_domains(shard_id)
        for domain_id in candidates:
            with self.Session() as sess:
                # Single index scan on (domain_id) returns all three counts.
                row = sess.execute(
                    text(f"""
                        SELECT
                            count(*) AS total,
                            count(*) FILTER (WHERE should_crawl) AS pending,
                            count(*) FILTER (WHERE last_fetch_ok IS NOT NULL) AS ok
                        FROM {tcur} WHERE domain_id = :d
                    """),
                    {"d": domain_id},
                ).first()
                total, pending, ok = int(row.total), int(row.pending), int(row.ok)
                yield_rate = ok / total if total else 0.0
                should_freeze = (
                    pending > self.cfg.frontier_cap and yield_rate < self.cfg.yield_floor
                )
                changed = sess.execute(
                    text(
                        "UPDATE domain_state SET discovery_frozen = :f "
                        "WHERE domain_id = :d AND discovery_frozen IS DISTINCT FROM :f"
                    ),
                    {"f": should_freeze, "d": domain_id},
                ).rowcount
                sess.commit()
            if changed:
                if should_freeze:
                    froze += 1
                    logger.info(
                        "gc.freeze",
                        extra={"event": "gc.freeze", "shard_id": shard_id,
                               "domain_id": domain_id, "pending": pending,
                               "yield": round(yield_rate, 5)},
                    )
                else:
                    unfroze += 1
        return {"froze": froze, "unfroze": unfroze}

    # --- eviction -------------------------------------------------------

    def _evict(self, shard_id: int, where: str, params: dict) -> int:
        """Delete one trickle batch matching `where`, return rows removed."""
        tcur = self._tcur(shard_id)
        # url is the real PK of this table; ctid is not available on all
        # PG-wire-compatible targets (e.g. YSQL), so the batch is identified
        # by url instead of the system column.
        sql = text(f"""
            WITH picked AS (
                SELECT url FROM {tcur}
                WHERE {where}
                ORDER BY first_seen
                LIMIT :batch
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM {tcur} WHERE url IN (SELECT url FROM picked)
        """)
        params = {**params, "batch": self.cfg.batch_size}
        with self.Session() as sess:
            n = sess.execute(sql, params).rowcount
            sess.commit()
        return n

    def _frozen_cap_reached(self, evicted: int) -> bool:
        cap = self.cfg.frozen_evict_max_rows_per_shard
        return cap > 0 and evicted >= cap

    def _evict_frozen_hash_sliced(self, shard_id: int) -> int:
        """Delete frozen-domain rows older than frozen_pending_days, one
        yb_hash_code(url) slice of the primary key at a time.

        Every eligible row of a frozen domain is evicted, so the order does not
        matter. Without ORDER BY there is no sort (the old query sorted every
        eligible row and hit temp_file_limit), and the slice bound keeps each
        statement a short primary-key range read: deletes leave tombstones
        (no compaction), and a scan that restarted from the beginning of the
        domain or table would reread all of them on every batch.
        """
        with self.Session() as sess:
            domains = [
                r[0]
                for r in sess.execute(
                    text(
                        "SELECT domain_id FROM domain_state "
                        "WHERE shard_id = :s AND discovery_frozen = TRUE "
                        "ORDER BY domain_id"
                    ),
                    {"s": shard_id},
                ).fetchall()
            ]
        if not domains:
            return 0
        tcur = self._tcur(shard_id)
        sql = text(f"""
            WITH picked AS (
                SELECT url FROM {tcur}
                WHERE yb_hash_code(url) >= :lo AND yb_hash_code(url) < :hi
                  AND domain_id = ANY(:ids)
                  AND should_crawl = TRUE
                  AND first_seen < now() - make_interval(days => :days)
                LIMIT :batch
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM {tcur} WHERE url IN (SELECT url FROM picked)
        """)
        params = {"ids": domains, "days": self.cfg.frozen_pending_days,
                  "batch": self.cfg.batch_size}
        started = time.monotonic()
        evicted = 0
        capped = False
        width = FROZEN_EVICT_HASH_WIDTH
        for lo in range(0, YB_HASH_SPACE, width):
            while True:
                if self._frozen_cap_reached(evicted):
                    capped = True
                    break
                with self.Session() as sess:
                    n = sess.execute(sql, {**params, "lo": lo, "hi": lo + width}).rowcount
                    sess.commit()
                evicted += n
                # A short batch means this slice has nothing left (or only rows
                # another session holds, which a later pass picks up).
                if n < self.cfg.batch_size:
                    break
            if capped:
                break
        logger.info(
            "gc.frozen_shard_evicted",
            extra={"event": "gc.frozen_shard_evicted", "shard_id": shard_id,
                   "domains": len(domains), "rows": evicted, "capped": capped,
                   "duration_s": round(time.monotonic() - started, 1)},
        )
        return evicted

    def _evict_frozen_ordered(self, shard_id: int) -> int:
        """Previous frozen eviction, kept behind frozen_evict_hash_sliced=False:
        one query over all frozen domains of the shard, ordered by first_seen."""
        frozen_where = (
            "domain_id IN (SELECT domain_id FROM domain_state "
            "WHERE shard_id = :s AND discovery_frozen = TRUE) "
            "AND should_crawl = TRUE "
            "AND first_seen < now() - make_interval(days => :days)"
        )
        evicted = 0
        while not self._frozen_cap_reached(evicted):
            n = self._evict(shard_id, frozen_where,
                            {"s": shard_id, "days": self.cfg.frozen_pending_days})
            evicted += n
            if n == 0:
                break
        return evicted

    def _evict_shard(self, shard_id: int) -> dict[str, int]:
        out = {"frozen_evicted": 0, "stale_evicted": 0}

        # Frozen-domain frontier: drain aggressively.
        if self.cfg.frozen_evict_hash_sliced:
            out["frozen_evicted"] = self._evict_frozen_hash_sliced(shard_id)
        else:
            out["frozen_evicted"] = self._evict_frozen_ordered(shard_id)

        # General stale frontier the ranker never scored. Uses the partial
        # index idx_..._golden_discovery_v1_unscored(first_seen).
        stale_where = (
            "should_crawl = TRUE AND url_score_updated_at IS NULL "
            "AND first_seen < now() - make_interval(days => :days)"
        )
        while True:
            n = self._evict(shard_id, stale_where, {"days": self.cfg.stale_pending_days})
            out["stale_evicted"] += n
            if n == 0:
                break
        return out

    # --- run loop -------------------------------------------------------

    def run_once(self) -> None:
        totals = {"froze": 0, "unfroze": 0, "frozen_evicted": 0, "stale_evicted": 0}
        for shard_id in range(self.cfg.total_shards):
            # Isolate per shard: a single failing shard must not abort the
            # whole daily pass and leave every other shard unprocessed.
            try:
                f = self._refresh_freeze(shard_id)
                e = self._evict_shard(shard_id)
            except Exception as ex:
                logger.error(
                    "gc.shard_error",
                    extra={"event": "gc.shard_error", "shard_id": shard_id, "error": str(ex)},
                )
                continue
            for k, v in {**f, **e}.items():
                totals[k] += v
        logger.info("gc.run_once", extra={"event": "gc.run_once", **totals})

    def _scheduled_today_utc(self, now_utc: datetime) -> datetime:
        run_t = dt_time(hour=self.cfg.run_hour_utc, minute=self.cfg.run_minute_utc)
        return datetime.combine(now_utc.date(), run_t, tzinfo=timezone.utc)

    def run_forever(self) -> None:
        while True:
            now_utc = datetime.now(timezone.utc)
            scheduled_today = self._scheduled_today_utc(now_utc)
            should_run = False
            if self.cfg.catch_up_on_start and self._last_run_for_day is None:
                if now_utc >= scheduled_today:
                    should_run = True
            elif now_utc >= scheduled_today and self._last_run_for_day != now_utc.date():
                should_run = True

            if should_run:
                try:
                    self.run_once()
                    self._last_run_for_day = now_utc.date()
                except Exception as e:
                    logger.error("gc.run_error",
                                 extra={"event": "gc.run_error", "error": str(e)})
            time.sleep(self.cfg.check_interval_sec)
