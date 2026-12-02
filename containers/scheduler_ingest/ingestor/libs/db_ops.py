from __future__ import annotations

import logging
import re
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from sqlalchemy.dialects.postgresql.psycopg2 import PGDialect_psycopg2
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker
from tenacity import before_sleep_log, retry, retry_if_exception, stop_after_attempt, wait_exponential, wait_random_exponential

from libs.db.sharding.history_partition import ensure_partitions, missing_partition_target
from libs.ipc.new_link_record import SOURCE_NATURAL, SOURCE_YOUTUBE_CHANNEL
from libs.scoring.golden_discovery_runtime import GoldenDiscoveryRuntimeScorer
from libs.scoring.score_update import should_write

from .. import write_time_rescore as wtr

LOGGER = logging.getLogger("ingestor")
_DIALECT = PGDialect_psycopg2(dbapi=psycopg2)
EXISTING_URL_LOOKUP_BATCH_SIZE = 50000

# discovery_frozen is flipped by the GC service on a slow cadence, so a short
# per-process cache saves one domain_state round trip per shard per batch.
FROZEN_DOMAIN_CACHE_TTL_SEC = 300.0
FROZEN_DOMAIN_CACHE_MAX = 200_000


@dataclass
class IngestResult:
    new_link: bool = False
    domain_id: int | None = None
    is_ok: bool = False
    is_upd: bool = False
    fail_reason: str | None = None


BATCH_SIZE = 2000

# Catches already-queued oversized urls that bypassed the spider-side filter.
MAX_URL_LEN = 2500


def _connection_error(exc: Exception, raw_connection=None) -> bool:
    """YugabyteDB-only retry predicate for this ingestor's YSQL/psycopg2 connection."""
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    sqlstate = getattr(original, "pgcode", None)
    if sqlstate:
        if sqlstate == "08007":  # Transaction resolution unknown: do not replay.
            return False
        return sqlstate.startswith("08") or sqlstate in {"57P01", "57P02", "57P03"}
    if isinstance(exc, DBAPIError) and exc.connection_invalidated:
        return True
    if raw_connection is None and isinstance(original, psycopg2.OperationalError):
        return True  # Connection acquisition failed; no transaction exists yet.
    return _DIALECT.is_disconnect(original, raw_connection, None)


def _transaction_aborted(exc: Exception) -> bool:
    """Only explicit server aborts are safe to replay, including at COMMIT.

    Do not infer an abort from timeout messages or lost commit acknowledgments:
    replaying an uncertain commit can double additive inlink/fetch counters.
    """
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    return getattr(original, "pgcode", None) in {"40001", "40P01"}


def _duplicate_write_rpc(exc: Exception) -> bool:
    """Recognize Yugabyte's specific retryable-RPC replay error, not XX000 generally.

    This is safe to replay only before COMMIT, after rolling back the whole
    explicit transaction. A replicated RPC is not proof of a committed SQL
    transaction, nor is it proof that a COMMIT did not take effect.
    """
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    if getattr(original, "pgcode", None) != "XX000":
        return False
    message = getattr(getattr(original, "diag", None), "message_primary", None) or str(original)
    return re.fullmatch(
        r"Duplicate request \d+ from client "
        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12} "
        r"\(min running \d+\)", message.strip(),
    ) is not None


def _retryable_execution_error(exc: Exception) -> bool:
    return _connection_error(exc) or _duplicate_write_rpc(exc)

ROBOTS_UNKNOWN = 0
ROBOTS_ALLOWED = 1
ROBOTS_DISALLOWED = 2
ROBOTS_FAIL_PREFIX = "IgnoreRequest Forbidden by robots.txt"


# Fail reasons that are highly concentrated on specific domains: once a
# domain is failing for one of these, nearly all its URLs will too. Pause
# the whole domain instead of wasting fetches one URL at a time.
DOMAIN_PAUSE_BASE = {
    "IgnoreRequest Forbidden by robots.txt": "1 day",
    "ConnectionRefusedError":                "12 hours",
    "HttpError 410":                         "1 day",
    "NonHTML content-type":                  "6 hours",
    "HttpError 403":                         "6 hours",
    "HttpError 400":                         "6 hours",
    "HttpError 429":                         "1 hour",
    "HttpError 420":                         "1 hour",
    "TimeoutError":                          "1 hour",
    "DownloadTimeoutError":                  "1 hour",
    "ResponseNeverReceived":                 "1 hour",
}


def _domain_pause_base(reason: str | None) -> str | None:
    if reason in DOMAIN_PAUSE_BASE:
        return DOMAIN_PAUSE_BASE[reason]
    if reason and reason.startswith("HttpError 5"):
        return "30 minutes"
    return None


_CUR_INSERT_COLS = (
    "url",
    "domain_id",
    "last_fetch_ok",
    "last_content_update",
    "last_modified",
    "num_fetch_ok_90d",
    "num_fetch_fail_90d",
    "num_content_update_90d",
    "num_consecutive_fail",
    "last_fail_reason",
    "content_hash",
    "should_crawl",
    "title",
    "hreflang_count",
    "has_json_ld",
    "etag",
    "cache_control",
    "is_redirect",
    "redirect_hop_count",
    "robots_bits",
    "domain_score",
    "url_score",
    "source",
)

# snapshot_id / snapshot_at have DB defaults so they're omitted here.
_HIST_COLS = (
    "url",
    "domain_id",
    "first_seen",
    "last_scheduled",
    "last_fetch_ok",
    "last_content_update",
    "last_modified",
    "num_scheduled_90d",
    "num_fetch_ok_90d",
    "num_fetch_fail_90d",
    "num_content_update_90d",
    "num_consecutive_fail",
    "last_fail_reason",
    "content_hash",
    "should_crawl",
    "url_score",
    "url_score_updated_at",
    "domain_score",
    "source",
    "discovered_from",
    "title",
    "hreflang_count",
    "has_json_ld",
    "etag",
    "cache_control",
    "is_redirect",
    "redirect_hop_count",
    "discovery_source_type",
    "parent_page_score",
    "inlink_count_approx",
    "inlink_count_external",
    "anchor_text",
    "robots_bits",
)


def _prefer_higher_parent(dst: dict, src: dict) -> None:
    """Adopt src's parent provenance into dst when src's parent_page_score is
    higher. A NULL (missing) score ranks lowest, so a real-scored parent always
    beats an unknown one; ties keep dst (first wins). discovered_from,
    parent_page_score and discovery_source_type describe one parent, so they
    move together. anchor_text is handled separately (first non-null wins).
    """
    new_s = src.get("parent_page_score")
    cur_s = dst.get("parent_page_score")
    if new_s is not None and (cur_s is None or new_s > cur_s):
        dst["discovered_from"] = src.get("discovered_from")
        dst["parent_page_score"] = new_s
        dst["discovery_source_type"] = src.get("discovery_source_type")


def _prefer_higher_priority(dst: dict, src: dict) -> None:
    """Keep the highest crawler-assigned url_priority (and its source) seen
    for a url; records without one never clear it."""
    new_p = src.get("url_priority")
    cur_p = dst.get("url_priority")
    if new_p is not None and (cur_p is None or new_p > cur_p):
        dst["url_priority"] = new_p
        dst["source"] = src.get("source", SOURCE_NATURAL)


class _TimedCursor:
    """Record statement wall time without logging SQL or URL values."""
    def __init__(self, cursor, observer):
        self.cursor, self.observer = cursor, observer

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    def execute(self, query, *args, **kwargs):
        prefix = query[:1024].decode(errors="replace") if isinstance(query, bytes) else str(query)[:1024]
        prefix = prefix.lstrip().lower()
        if prefix.startswith("select url, content_hash from"):
            stage = "result_hash_lookup"
        elif prefix.startswith("select url from"):
            stage = "discovery_lookup"
        elif prefix.startswith("insert into url_state_current_"):
            stage = "discovery_upsert" if "(url, domain_id, domain_score" in prefix else "content_upsert"
        elif prefix.startswith("insert into url_state_history_"):
            stage = "history_insert"
        elif prefix.startswith("insert into url_event_counter_"):
            stage = "event_counter"
        else:
            stage = "other_sql"
        started = time.monotonic()
        try:
            return self.cursor.execute(query, *args, **kwargs)
        finally:
            self.observer(stage, time.monotonic()-started)


class IngestDB:
    def __init__(
        self,
        Session: sessionmaker,
        inline_ranker: GoldenDiscoveryRuntimeScorer | None = None,
        inline_score_timeout_sec: float = 10.0,
        inline_score_batch_size: int = 5000,
        mgl_v2_ranker=None,
        rescore_existing: bool = False,
        score_change_min_dlogit: float = 0.1,
        rescore_stats_interval_sec: float = 60.0,
    ):
        self.Session = Session
        self.timing_observer = None
        self.inline_ranker = inline_ranker
        # MGL P_self v2 (row-based): when set it scores new natural links from
        # their full discovery record instead of the URL-only v1 inline ranker,
        # and with rescore_existing it rescores existing frontier rows at write
        # time (see write_time_rescore). None = today's behaviour.
        self.mgl_v2_ranker = mgl_v2_ranker
        self.rescore_existing = bool(rescore_existing and mgl_v2_ranker is not None)
        self.score_change_min_dlogit = float(score_change_min_dlogit)
        self.rescore_stats_interval_sec = rescore_stats_interval_sec
        self._rescore_stats: Counter = Counter()
        self._rescore_stats_at = time.monotonic()
        self.inline_score_timeout_sec = inline_score_timeout_sec
        self.inline_score_batch_size = max(1, inline_score_batch_size)
        # domain_id -> (is_frozen, monotonic time it was read)
        self._frozen_cache: dict[int, tuple[bool, float]] = {}

    def _tcur(self, shard_id: int) -> str:
        return f"url_state_current_{shard_id:03d}"

    def _this(self, shard_id: int) -> str:
        return f"url_state_history_{shard_id:03d}"

    def _tevt(self, shard_id: int) -> str:
        return f"url_event_counter_{shard_id:03d}"

    @staticmethod
    def _chunks(items: list[str], size: int):
        for offset in range(0, len(items), size):
            yield items[offset:offset + size]

    def _existing_urls(self, cur, table: str, urls: list[str]) -> set[str]:
        if not urls:
            return set()

        existing: set[str] = set()
        for chunk in self._chunks(urls, EXISTING_URL_LOOKUP_BATCH_SIZE):
            cur.execute(f"SELECT url FROM {table} WHERE url = ANY(%s)", (chunk,))
            existing.update(row[0] for row in cur.fetchall())
        return existing

    def _existing_rows(self, cur, table: str, urls: list[str]) -> dict[str, "wtr.ExistingRow"]:
        """Stored model inputs of every url already in `table` (keys = existence set)."""
        if not urls:
            return {}
        cols = ", ".join(wtr.EXISTING_COLUMNS)
        found: dict[str, wtr.ExistingRow] = {}
        for chunk in self._chunks(urls, EXISTING_URL_LOOKUP_BATCH_SIZE):
            cur.execute(f"SELECT {cols} FROM {table} WHERE url = ANY(%s)", (chunk,))
            found.update(wtr.ExistingRow.from_db(row) for row in cur.fetchall())
        return found

    def _score_rows_until(self, recs: list[dict], deadline: float) -> dict[str, float]:
        """MGL v2 scores for `recs` in inline_score_batch_size chunks until `deadline`."""
        out: dict[str, float] = {}
        for offset in range(0, len(recs), self.inline_score_batch_size):
            if time.monotonic() >= deadline:
                break
            chunk = recs[offset:offset + self.inline_score_batch_size]
            scores = self.mgl_v2_ranker.score_many_rows(chunk)
            if len(scores) != len(chunk):
                raise RuntimeError(f"mgl v2 ranker returned {len(scores)} scores for {len(chunk)} rows")
            out.update((r["url"], float(s)) for r, s in zip(chunk, scores))
        return out

    def _mgl_v2_scores(
        self, shard_id: int, unique_items: list[tuple[int, dict]], existing: dict[str, "wtr.ExistingRow"],
    ) -> tuple[dict[str, float], dict[str, float], datetime | None]:
        """(scores for new urls, scores to write for existing urls, scored_at).

        Inference failures never fail the ingest batch: if the model raises or returns the wrong
        number of scores, the URLs and link metadata are still written, new URLs stay unscored
        (url_score_updated_at NULL, picked up by the background ranker) and existing rows keep their
        score. One ingest_mgl_v2_error line per failure records the shard and how many new URLs were
        left unscored and how many triggered rescores were skipped.
        """
        if self.inline_score_timeout_sec <= 0:
            return {}, {}, None
        deadline = time.monotonic() + self.inline_score_timeout_sec
        scored_at = datetime.now(timezone.utc)
        recs = [rec for _, rec in unique_items if rec.get("url_priority") is None]
        new_recs = [rec for rec in recs if rec["url"] not in existing]
        planned = (wtr.plan(existing, [rec for rec in recs if rec["url"] in existing])
                   if self.rescore_existing else [])
        st = self._rescore_stats
        st["new_links"] += len(new_recs)
        try:
            new_scores = self._score_rows_until(new_recs, deadline)
        except Exception as e:
            self._log_mgl_v2_error(shard_id, "new_links", e, new_unscored=len(new_recs),
                                   rescore_skipped=len(planned))
            if self.rescore_existing:
                st["existing_links"] += sum(1 for rec in recs if rec["url"] in existing)
                st["rescore_triggered"] += len(planned)
                st["rescore_skipped_error"] += len(planned)
            self._flush_rescore_stats()
            return {}, {}, None
        st["new_scored"] += len(new_scores)
        rescore: dict[str, float] = {}
        if self.rescore_existing:
            st["existing_links"] += sum(1 for rec in recs if rec["url"] in existing)
            st["rescore_triggered"] += len(planned)
            try:
                got = self._score_rows_until(planned, deadline)
            except Exception as e:
                self._log_mgl_v2_error(shard_id, "rescore_existing", e, new_unscored=0,
                                       rescore_skipped=len(planned))
                st["rescore_skipped_error"] += len(planned)
                got = {}
            for url, score in got.items():
                old = existing[url]
                if should_write(old.url_score, old.scored, score, self.score_change_min_dlogit):
                    rescore[url] = score
            st["rescore_scored"] += len(got)
            st["rescore_written"] += len(rescore)
            st["rescore_unchanged"] += len(got) - len(rescore)
        if len(new_scores) < len(new_recs):
            st["timeout_batches"] += 1
        self._flush_rescore_stats()
        return new_scores, rescore, (scored_at if (new_scores or rescore) else None)

    def _log_mgl_v2_error(self, shard_id: int, stage: str, error: Exception, *, new_unscored: int,
                          rescore_skipped: int) -> None:
        self._rescore_stats["inference_errors"] += 1
        LOGGER.error(
            "golden_discovery_ranker_v1.ingest_mgl_v2_error",
            extra={"event": "golden_discovery_ranker_v1.ingest_mgl_v2_error", "shard_id": shard_id,
                   "stage": stage, "error": f"{type(error).__name__}: {error}",
                   "new_unscored": new_unscored, "rescore_skipped": rescore_skipped},
        )

    def _flush_rescore_stats(self, force: bool = False) -> None:
        now = time.monotonic()
        if not self._rescore_stats or (not force and now - self._rescore_stats_at < self.rescore_stats_interval_sec):
            return
        LOGGER.info(
            "golden_discovery_ranker_v1.ingest_mgl_v2_stats",
            extra={"event": "golden_discovery_ranker_v1.ingest_mgl_v2_stats",
                   "interval_s": round(now - self._rescore_stats_at, 1), **dict(self._rescore_stats)},
        )
        self._rescore_stats = Counter()
        self._rescore_stats_at = now

    def _url_hashes(self, cur, table: str, urls: list[str]) -> dict[str, str | None]:
        """content_hash of every url already in `table` (None-valued when the
        row exists without a hash). Keys double as the existence set."""
        if not urls:
            return {}

        found: dict[str, str | None] = {}
        for chunk in self._chunks(urls, EXISTING_URL_LOOKUP_BATCH_SIZE):
            cur.execute(f"SELECT url, content_hash FROM {table} WHERE url = ANY(%s)", (chunk,))
            found.update(cur.fetchall())
        return found

    def _frozen_domains(self, cur, domain_ids: set[int]) -> set[int]:
        """Domains whose frontier the GC service has frozen: stop inserting
        their newly discovered links so the backlog cannot keep growing.
        Answers are cached for FROZEN_DOMAIN_CACHE_TTL_SEC."""
        if not domain_ids:
            return set()
        now = time.monotonic()
        cache = self._frozen_cache
        # Expired entries are replacements, not additional cache keys.
        # Invalidate before selecting stale ids so every requested id is refilled.
        if len(cache) + sum(did not in cache for did in domain_ids) > FROZEN_DOMAIN_CACHE_MAX:
            cache.clear()
        stale = [
            did for did in domain_ids
            if did not in cache or now - cache[did][1] >= FROZEN_DOMAIN_CACHE_TTL_SEC
        ]
        if stale:
            cur.execute(
                "SELECT domain_id FROM domain_state "
                "WHERE domain_id = ANY(%s) AND discovery_frozen = TRUE",
                (stale,),
            )
            frozen_now = {row[0] for row in cur.fetchall()}
            for did in stale:
                cache[did] = (did in frozen_now, now)
        return {did for did in domain_ids if cache[did][0]}

    def _score_new_links(self, urls: list[str]) -> tuple[dict[str, float], datetime | None]:
        if not urls:
            return {}, None
        if self.inline_ranker is None:
            return {}, None
        if self.inline_score_timeout_sec <= 0:
            LOGGER.warning(
                "golden_discovery_ranker_v1.ingest_inline_timeout",
                extra={
                    "event": "golden_discovery_ranker_v1.ingest_inline_timeout",
                    "pending_urls": len(urls),
                    "scored_urls": 0,
                    "timeout_sec": self.inline_score_timeout_sec,
                },
            )
            return {}, None

        deadline = time.monotonic() + self.inline_score_timeout_sec
        score_by_url: dict[str, float] = {}
        scored_at = datetime.now(timezone.utc)
        for chunk in self._chunks(urls, self.inline_score_batch_size):
            if time.monotonic() >= deadline:
                break

            scores = [float(score) for score in self.inline_ranker.score_many(chunk)]
            if len(scores) != len(chunk):
                raise RuntimeError(
                    f"inline ranker returned {len(scores)} scores for {len(chunk)} URLs"
                )
            score_by_url.update(zip(chunk, scores))

        if len(score_by_url) < len(urls):
            LOGGER.warning(
                "golden_discovery_ranker_v1.ingest_inline_timeout",
                extra={
                    "event": "golden_discovery_ranker_v1.ingest_inline_timeout",
                    "pending_urls": len(urls) - len(score_by_url),
                    "scored_urls": len(score_by_url),
                    "timeout_sec": self.inline_score_timeout_sec,
                },
            )

        return score_by_url, scored_at if score_by_url else None

    @staticmethod
    def _parse_optional_datetime(value: str | None) -> datetime | None:
        if not value:
            return None
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return None

    @staticmethod
    def _robots_bits(is_ok: bool, fail_reason: str | None) -> int:
        if fail_reason and fail_reason.startswith(ROBOTS_FAIL_PREFIX):
            return ROBOTS_DISALLOWED
        if is_ok or fail_reason == "NonHTML content-type" or (fail_reason or "").startswith("HttpError "):
            return ROBOTS_ALLOWED
        return ROBOTS_UNKNOWN

    @staticmethod
    def _split_unique_urls(items: list[tuple[int, dict]]) -> list[list[tuple[int, dict]]]:
        """Split into sub-batches with unique URLs; ON CONFLICT DO UPDATE
        refuses to touch the same row twice in one statement."""
        seen: set[str] = set()
        for _, rec in items:
            url = rec["url"]
            if url in seen:
                break
            seen.add(url)
        else:
            return [items]

        sub_batches: list[list[tuple[int, dict]]] = []
        current: list[tuple[int, dict]] = []
        seen = set()
        for idx, rec in items:
            url = rec["url"]
            if url in seen:
                sub_batches.append(current)
                current = [(idx, rec)]
                seen = {url}
            else:
                current.append((idx, rec))
                seen.add(url)
        if current:
            sub_batches.append(current)
        return sub_batches

    def _bulk_results_unique(
        self, cur, shard_id: int, items: list[tuple[int, dict]],
    ) -> list[tuple[int, IngestResult]]:
        """Process one sub-batch of crawl results (unique URLs) for a shard."""
        if not items:
            return []

        tcur = self._tcur(shard_id)
        this = self._this(shard_id)
        tevt = self._tevt(shard_id)

        # Decode records and collect URLs needing an old-hash lookup in one pass.
        decoded = []
        check_urls = []
        for idx, rec in items:
            is_ok = rec["status"] == "ok"
            content_hash = rec.get("content_hash")
            inc_ok = int(is_ok)
            inc_fail = 1 - inc_ok
            url = rec["url"]
            decoded.append({
                "idx": idx,
                "url": url,
                "domain_id": int(rec["domain_id"]),
                "domain_score": float(rec.get("domain_score") or 0.0),
                "fetched_at": (
                    datetime.fromisoformat(rec["fetched_at"])
                    if rec.get("fetched_at")
                    else datetime.now(timezone.utc)
                ),
                "last_modified": self._parse_optional_datetime(rec.get("last_modified")),
                "fail_reason": rec.get("fail_reason"),
                "content_hash": content_hash,
                "is_ok": is_ok,
                "is_upd": False,
                "inc_ok": inc_ok,
                "inc_fail": inc_fail,
                "inc_upd": 0,
                "title": rec.get("title") if is_ok else None,
                "hreflang_count": rec.get("hreflang_count") if is_ok else None,
                "has_json_ld": rec.get("has_json_ld") if is_ok else None,
                "etag": rec.get("etag"),
                "cache_control": rec.get("cache_control"),
                "is_redirect": rec.get("is_redirect"),
                "redirect_hop_count": rec.get("redirect_hop_count"),
                "robots_bits": self._robots_bits(is_ok, rec.get("fail_reason")),
            })
            if is_ok and content_hash is not None:
                check_urls.append(url)

        # One lookup serves both the content-hash comparison and the
        # "newly inserted vs. pre-existing" check (xmax is not available on
        # all PG-wire-compatible targets, e.g. YSQL).
        old_hashes = self._url_hashes(cur, tcur, [d["url"] for d in decoded])
        existing_before = old_hashes.keys()
        if check_urls:
            for d in decoded:
                if d["is_ok"] and d["content_hash"] is not None:
                    if old_hashes.get(d["url"]) != d["content_hash"]:
                        d["is_upd"] = True
                        d["inc_upd"] = 1

        # ON CONFLICT branch reads ok/upd from EXCLUDED.num_fetch_ok_90d /
        # num_content_update_90d so we avoid per-row CASE params in VALUES.
        upsert_rows = [
            (
                d["url"],
                d["domain_id"],
                d["fetched_at"] if d["is_ok"] else None,
                d["fetched_at"] if d["is_upd"] else None,
                d["last_modified"],
                d["inc_ok"],
                d["inc_fail"],
                d["inc_upd"],
                d["inc_fail"],  # num_consecutive_fail seed: 0 if ok else 1
                None if d["is_ok"] else d["fail_reason"],
                d["content_hash"],
                False,
                d["title"],
                d["hreflang_count"],
                d["has_json_ld"],
                d["etag"],
                d["cache_control"],
                d["is_redirect"],
                d["redirect_hop_count"],
                d["robots_bits"],
                # Content may now arrive before discovery. Seed a usable
                # natural frontier row; the conflict branch preserves existing
                # scores and source ownership.
                d["domain_score"],
                0.0,
                SOURCE_NATURAL,
            )
            for d in decoded
        ]
        upsert_sql = f"""
        INSERT INTO {tcur} ({", ".join(_CUR_INSERT_COLS)})
        VALUES %s
        ON CONFLICT (url) DO UPDATE SET
          last_fetch_ok = COALESCE(EXCLUDED.last_fetch_ok, {tcur}.last_fetch_ok),
          last_content_update = COALESCE(EXCLUDED.last_content_update, {tcur}.last_content_update),
          num_fetch_ok_90d = {tcur}.num_fetch_ok_90d + EXCLUDED.num_fetch_ok_90d,
          num_fetch_fail_90d = {tcur}.num_fetch_fail_90d + EXCLUDED.num_fetch_fail_90d,
          num_content_update_90d = {tcur}.num_content_update_90d + EXCLUDED.num_content_update_90d,
          num_consecutive_fail = CASE
            WHEN EXCLUDED.num_fetch_ok_90d = 1 THEN 0
            ELSE {tcur}.num_consecutive_fail + 1
          END,
          last_fail_reason = EXCLUDED.last_fail_reason,
          content_hash = CASE
            WHEN EXCLUDED.num_content_update_90d = 1 THEN EXCLUDED.content_hash
            ELSE {tcur}.content_hash
          END,
          should_crawl = FALSE,
          title = COALESCE(EXCLUDED.title, {tcur}.title),
          hreflang_count = COALESCE(EXCLUDED.hreflang_count, {tcur}.hreflang_count),
          has_json_ld = COALESCE(EXCLUDED.has_json_ld, {tcur}.has_json_ld),
          last_modified = COALESCE(EXCLUDED.last_modified, {tcur}.last_modified),
          etag = COALESCE(EXCLUDED.etag, {tcur}.etag),
          cache_control = COALESCE(EXCLUDED.cache_control, {tcur}.cache_control),
          is_redirect = COALESCE(EXCLUDED.is_redirect, {tcur}.is_redirect),
          redirect_hop_count = COALESCE(EXCLUDED.redirect_hop_count, {tcur}.redirect_hop_count),
          robots_bits = CASE
            WHEN EXCLUDED.robots_bits = {ROBOTS_UNKNOWN} THEN {tcur}.robots_bits
            ELSE EXCLUDED.robots_bits
          END
        RETURNING {", ".join(_HIST_COLS)}
        """
        returned = execute_values(
            cur, upsert_sql, upsert_rows, page_size=len(upsert_rows), fetch=True,
        )

        if returned:
            history_rows = [row for row in returned]
            execute_values(
                cur,
                f"INSERT INTO {this} ({', '.join(_HIST_COLS)}) VALUES %s",
                history_rows,
                page_size=len(history_rows),
            )

        counter_rows = [
            (d["url"], d["inc_ok"], d["inc_fail"], d["inc_upd"]) for d in decoded
        ]
        execute_values(
            cur,
            f"""
            INSERT INTO {tevt}
              (url, event_date, num_fetch_ok, num_fetch_fail, num_content_update, accounted)
            VALUES %s
            ON CONFLICT (url, event_date) DO UPDATE SET
              num_fetch_ok = {tevt}.num_fetch_ok + EXCLUDED.num_fetch_ok,
              num_fetch_fail = {tevt}.num_fetch_fail + EXCLUDED.num_fetch_fail,
              num_content_update = {tevt}.num_content_update + EXCLUDED.num_content_update
            """,
            counter_rows,
            template="(%s, CURRENT_DATE, %s, %s, %s, TRUE)",
            page_size=len(counter_rows),
        )

        # Bump domain pause for fail records on concentrated reasons, reset
        # only when ok outweighs fail in this chunk. `crawl_paused_until <
        # NOW()` guard on bump prevents repeated fails from pushing the
        # deadline indefinitely forward. The ok-majority requirement on
        # reset prevents a single stale in-flight ok from wiping out a
        # pause set by dozens of fails in the same chunk.
        pause_by_interval: dict[str, set[int]] = defaultdict(set)
        ok_counts: Counter[int] = Counter()
        fail_counts: Counter[int] = Counter()
        for d in decoded:
            if d["is_ok"]:
                ok_counts[d["domain_id"]] += 1
                continue
            fail_counts[d["domain_id"]] += 1
            base = _domain_pause_base(d["fail_reason"])
            if base:
                pause_by_interval[base].add(d["domain_id"])
        ok_domain_ids = {
            did for did, n in ok_counts.items() if n > fail_counts.get(did, 0)
        }
        for interval, dids in pause_by_interval.items():
            cur.execute(
                f"""
                UPDATE domain_state
                SET domain_fail_count = domain_fail_count + 1,
                    crawl_paused_until = NOW() + (INTERVAL '{interval}' * POWER(2, LEAST(domain_fail_count, 6)))
                WHERE domain_id = ANY(%s)
                  AND (crawl_paused_until IS NULL OR crawl_paused_until < NOW())
                """,
                (list(dids),),
            )
        if ok_domain_ids:
            cur.execute(
                """
                UPDATE domain_state
                SET domain_fail_count = 0, crawl_paused_until = NULL
                WHERE domain_id = ANY(%s) AND domain_fail_count > 0
                """,
                (list(ok_domain_ids),),
            )

        inserted_flags = {d["url"]: d["url"] not in existing_before for d in decoded}
        return [
            (d["idx"], IngestResult(
                new_link=bool(inserted_flags.get(d["url"], False)),
                domain_id=d["domain_id"],
                is_ok=d["is_ok"],
                is_upd=d["is_upd"],
                fail_reason=d["fail_reason"],
            ))
            for d in decoded
        ]

    def _bulk_results(
        self, cur, shard_id: int, items: list[tuple[int, dict]],
    ) -> list[tuple[int, IngestResult]]:
        results: list[tuple[int, IngestResult]] = []
        for sub in self._split_unique_urls(items):
            results.extend(self._bulk_results_unique(cur, shard_id, sub))
        return results

    def _bulk_links(
        self, cur, shard_id: int, items: list[tuple[int, dict]],
    ) -> list[tuple[int, bool]]:
        if not items:
            return []

        tcur = self._tcur(shard_id)
        this = self._this(shard_id)

        by_url: dict[str, dict] = {}
        first_idx_by_url: dict[str, int] = {}
        dup_results: list[tuple[int, bool]] = []
        for idx, rec in items:
            url = rec["url"]
            inc_approx = int(rec.get("inlink_count_approx", 1))
            inc_external = int(rec.get("inlink_count_external", 0))
            if url in by_url:
                by_url[url]["inlink_count_approx"] += inc_approx
                by_url[url]["inlink_count_external"] += inc_external
                _prefer_higher_parent(by_url[url], rec)
                _prefer_higher_priority(by_url[url], rec)
                dup_results.append((idx, False))
            else:
                first_idx_by_url[url] = idx
                by_url[url] = {
                    **rec,
                    "inlink_count_approx": inc_approx,
                    "inlink_count_external": inc_external,
                }

        unique_items = [(first_idx_by_url[url], rec) for url, rec in by_url.items()]

        # Frontier budget: drop links for domains the GC service has frozen
        # (oversized, near-zero fetch yield). Reported as not-inserted.
        frozen = self._frozen_domains(
            cur, {int(rec["domain_id"]) for _, rec in unique_items}
        )
        frozen_results: list[tuple[int, bool]] = []
        if frozen:
            kept = []
            for idx, rec in unique_items:
                if int(rec["domain_id"]) in frozen:
                    frozen_results.append((idx, False))
                else:
                    kept.append((idx, rec))
            unique_items = kept
        if not unique_items:
            return dup_results + frozen_results

        # xmax is not available on all PG-wire-compatible targets (e.g. YSQL),
        # so "newly inserted vs. pre-existing" is determined from a pre-upsert
        # existence check rather than RETURNING ... (xmax = 0). The same
        # lookup also tells the inline ranker which urls are new.
        unique_urls_all = [rec["url"] for _, rec in unique_items]
        if self.rescore_existing:
            existing = self._existing_rows(cur, tcur, unique_urls_all)
        else:
            existing = dict.fromkeys(self._existing_urls(cur, tcur, unique_urls_all))
        existing_before = set(existing)

        score_by_url: dict[str, float] = {}
        score_updated_at = None
        if self.mgl_v2_ranker is not None:
            # New urls: scored from the full record. Existing urls (rescore_existing):
            # only those whose score should be rewritten end up in the dict.
            new_scores, rescore_by_url, score_updated_at = self._mgl_v2_scores(shard_id, unique_items, existing)
            score_by_url = {**new_scores, **rescore_by_url}
        elif self.inline_ranker is not None:
            # Crawler-assigned priorities bypass the model.
            unique_urls = [
                rec["url"] for _, rec in unique_items if rec.get("url_priority") is None
            ]
            if self.inline_score_timeout_sec > 0:
                score_urls = [url for url in unique_urls if url not in existing_before]
            else:
                score_urls = unique_urls
            scoring_started = time.monotonic()
            try:
                score_by_url, score_updated_at = self._score_new_links(score_urls)
            finally:
                if self.timing_observer is not None:
                    self.timing_observer("inline_scoring", time.monotonic()-scoring_started)

        priority_at = datetime.now(timezone.utc)
        link_rows = []
        for _, rec in unique_items:
            url = rec["url"]
            priority = rec.get("url_priority")
            if priority is not None:
                url_score, url_score_at = float(priority), priority_at
                source = int(rec.get("source", SOURCE_YOUTUBE_CHANNEL))
            else:
                scored = url in score_by_url
                url_score = float(score_by_url.get(url, 0.0))
                url_score_at = score_updated_at if scored else None
                source = SOURCE_NATURAL
            link_rows.append(
                (
                    url,
                    int(rec["domain_id"]),
                    float(rec.get("domain_score", 0.0)),
                    url_score,
                    url_score_at,
                    rec.get("discovered_from"),
                    int(rec.get("discovery_source_type", 0)),
                    rec.get("parent_page_score"),
                    int(rec.get("inlink_count_approx", 0)),
                    int(rec.get("inlink_count_external", 0)),
                    (rec.get("anchor_text") or None),
                    source,
                )
            )
        # New parent wins only when it has a strictly higher score; a NULL
        # (unknown) score ranks below any real score.
        pref = (
            f"EXCLUDED.parent_page_score IS NOT NULL AND "
            f"({tcur}.parent_page_score IS NULL OR "
            f"EXCLUDED.parent_page_score > {tcur}.parent_page_score)"
        )
        # A crawler-assigned priority may raise an existing natural or YouTube
        # channel row (e.g. once the channel's subscriber count is known) but
        # never touches inject-managed rows (golden / pageview / patrol) and
        # never lowers a score. Natural records carry source 0, so they never
        # match and leave url_score to the ranker as before.
        prio = (
            f"EXCLUDED.source = {SOURCE_YOUTUBE_CHANNEL} AND "
            f"{tcur}.source IN ({SOURCE_NATURAL}, {SOURCE_YOUTUBE_CHANNEL}) AND "
            f"EXCLUDED.url_score > COALESCE({tcur}.url_score, 0)"
        )
        # Write-time rescore (MGL v2): an existing natural frontier row takes the
        # new score only when the ingestor decided to write it, which it signals
        # by a non-NULL EXCLUDED.url_score_updated_at on a natural record. Off =
        # the clause is absent and natural records never touch url_score.
        if self.rescore_existing:
            resc = (
                f"EXCLUDED.source = {SOURCE_NATURAL} AND EXCLUDED.url_score_updated_at IS NOT NULL AND "
                f"{tcur}.source = {SOURCE_NATURAL} AND COALESCE({tcur}.url_score, 0) <= 1.0 AND "
                f"{tcur}.should_crawl IS NOT FALSE"
            )
            score_case = (f"WHEN {prio}\n                THEN EXCLUDED.url_score"
                          f"\n                WHEN {resc}\n                THEN EXCLUDED.url_score")
            at_case = (f"WHEN {prio}\n                THEN EXCLUDED.url_score_updated_at"
                       f"\n                WHEN {resc}\n                THEN EXCLUDED.url_score_updated_at")
        else:
            # byte-identical to the pre-v2 statement
            score_case = f"WHEN {prio}\n                THEN EXCLUDED.url_score"
            at_case = f"WHEN {prio}\n                THEN EXCLUDED.url_score_updated_at"
        inserted_rows = execute_values(
            cur,
            f"""
            INSERT INTO {tcur}
              (url, domain_id, domain_score, url_score, url_score_updated_at, discovered_from,
               discovery_source_type, parent_page_score,
               inlink_count_approx, inlink_count_external, anchor_text, source)
            VALUES %s
            ON CONFLICT (url) DO UPDATE SET
              inlink_count_approx = {tcur}.inlink_count_approx + EXCLUDED.inlink_count_approx,
              inlink_count_external = {tcur}.inlink_count_external + EXCLUDED.inlink_count_external,
              anchor_text = COALESCE({tcur}.anchor_text, EXCLUDED.anchor_text),
              -- Keep the parent with the higher score (NULL ranks lowest, ties
              -- keep the existing parent). The three provenance columns describe
              -- one parent, so they switch together.
              discovered_from = CASE WHEN {pref}
                THEN EXCLUDED.discovered_from ELSE {tcur}.discovered_from END,
              discovery_source_type = CASE WHEN {pref}
                THEN EXCLUDED.discovery_source_type ELSE {tcur}.discovery_source_type END,
              parent_page_score = CASE WHEN {pref}
                THEN EXCLUDED.parent_page_score ELSE {tcur}.parent_page_score END,
              url_score = CASE {score_case} ELSE {tcur}.url_score END,
              url_score_updated_at = CASE {at_case} ELSE {tcur}.url_score_updated_at END,
              source = CASE WHEN {prio}
                THEN EXCLUDED.source ELSE {tcur}.source END
            RETURNING url
            """,
            link_rows,
            page_size=len(link_rows),
            fetch=True,
        )
        inserted_set = {row[0] for row in inserted_rows} - existing_before

        history_rows = [r for r in link_rows if r[0] in inserted_set]
        if history_rows:
            execute_values(
                cur,
                f"""
                INSERT INTO {this}
                  (url, domain_id, domain_score, url_score, url_score_updated_at, discovered_from,
                   discovery_source_type, parent_page_score,
                   inlink_count_approx, inlink_count_external, anchor_text, source)
                VALUES %s
                """,
                history_rows,
                page_size=len(history_rows),
            )

        results = [(idx, rec["url"] in inserted_set) for idx, rec in unique_items]
        results.extend(dup_results)
        results.extend(frozen_results)
        return results

    @staticmethod
    def aggregate_links(recs: list[dict]) -> list[dict]:
        """Collapse discovery records by url: sum inlink counters, keep first
        non-null anchor, keep the highest-scoring parent. _bulk_links only
        dedups within one BATCH_SIZE chunk; folder-level dedup is what actually
        cuts the ~12x hot-url contention.
        """
        by_url: dict[str, dict] = {}
        for rec in recs:
            url = rec.get("url")
            if not url:
                continue
            inc_a = int(rec.get("inlink_count_approx", 1))
            inc_e = int(rec.get("inlink_count_external", 0))
            existing = by_url.get(url)
            if existing is None:
                by_url[url] = {**rec, "inlink_count_approx": inc_a, "inlink_count_external": inc_e}
            else:
                existing["inlink_count_approx"] += inc_a
                existing["inlink_count_external"] += inc_e
                if not existing.get("anchor_text") and rec.get("anchor_text"):
                    existing["anchor_text"] = rec["anchor_text"]
                _prefer_higher_parent(existing, rec)
                _prefer_higher_priority(existing, rec)
        return list(by_url.values())

    def process_batch(self, recs: list[dict]) -> list[IngestResult | bool | None]:
        """Ingest one batch; if it fails only because a ``*_history`` month
        partition is missing, create that month's partition for every shard in
        the batch and retry once, so ingestion does not wait on the accounting
        pass to provision it."""
        try:
            return self._process_batch_once(recs)
        except Exception as e:
            target = missing_partition_target(str(e))
            if target is None:
                raise
        parent, month = target
        table = parent[: -len("_000")]
        shard_ids = {int(rec["shard_id"]) for rec in recs} | {int(parent[-3:])}
        try:
            created = ensure_partitions(
                self.Session, [f"{table}_{sid:03d}" for sid in shard_ids], [month]
            )
            LOGGER.warning(
                "ingest.history_partition_provisioned",
                extra={
                    "event": "ingest.history_partition_provisioned",
                    "table": table,
                    "month": f"{month:%Y-%m}",
                    "created": len(created),
                },
            )
        except Exception as e:
            # Most likely another ingestor created the same partition first;
            # the retry below tells whether the partition is there now.
            LOGGER.warning(
                "ingest.history_partition_provision_error",
                extra={"event": "ingest.history_partition_provision_error", "error": str(e)},
            )
        return self._process_batch_once(recs)

    @retry(
        retry=retry_if_exception(_transaction_aborted),
        stop=stop_after_attempt(3),
        wait=wait_random_exponential(multiplier=0.2, max=2),
        before_sleep=before_sleep_log(LOGGER, logging.WARNING),
        reraise=True,
    )
    def _process_batch_once(self, recs: list[dict]) -> list[IngestResult | bool | None]:
        """Retry confirmed aborts in a fresh transaction, with bounded jitter.

        Connection failures and exact duplicate-write-RPC errors are retried
        only during execution by _execute_batch; an uncertain COMMIT still
        escapes without replay.
        """
        sess, results = self._execute_batch(recs)
        try:
            # Keep COMMIT outside the connection retry: a lost acknowledgment
            # may mean the additive counters were already committed. Only an
            # explicit serialization/deadlock abort is eligible for replay.
            started = time.monotonic()
            sess.commit()
            if self.timing_observer is not None:
                self.timing_observer("commit", time.monotonic()-started)
            return results
        finally:
            sess.close()

    @retry(
        retry=retry_if_exception(_retryable_execution_error),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.2),
        before_sleep=before_sleep_log(LOGGER, logging.WARNING),
        reraise=True,
    )
    def _execute_batch(self, recs: list[dict]):
        """Group records by (kind, shard_id) and dispatch to bulk paths.

        Each attempt owns a fresh session. On success, return the open session
        and input-ordered results to _process_batch_once(), which commits and closes.
        """
        results_by_shard: dict[int, list[tuple[int, dict]]] = defaultdict(list)
        links_by_shard: dict[int, list[tuple[int, dict]]] = defaultdict(list)
        for i, rec in enumerate(recs):
            if len(rec.get("url", "")) > MAX_URL_LEN:
                continue
            sid = int(rec["shard_id"])
            if rec.get("status") == "new":
                links_by_shard[sid].append((i, rec))
            else:
                results_by_shard[sid].append((i, rec))

        results: list[IngestResult | bool | None] = [None] * len(recs)
        raw_connection = None
        sess = self.Session()
        try:
            sess.begin()
            connection = sess.connection().connection
            raw_connection = connection.driver_connection
            with connection.cursor() as raw_cur:
                cur = _TimedCursor(raw_cur, self.timing_observer) if self.timing_observer is not None else raw_cur
                # Links first so discovery metadata is set before a matching
                # crawl result updates the same URL.
                for sid, items in links_by_shard.items():
                    for idx, ok in self._bulk_links(cur, sid, items):
                        results[idx] = ok
                for sid, items in results_by_shard.items():
                    for idx, ir in self._bulk_results(cur, sid, items):
                        results[idx] = ir
            return sess, results
        except Exception as exc:
            if _connection_error(exc, raw_connection):
                # Raw cursor calls bypass SQLAlchemy's disconnect handling.
                sess.invalidate()
            else:
                sess.close()  # Roll back non-connection failures normally.
            raise
