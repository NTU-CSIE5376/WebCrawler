"""Discovery writes and inline scoring for newly discovered URLs."""
from __future__ import annotations

from collections import Counter
import logging
import time
from datetime import datetime, timezone
from threading import Lock

from psycopg2.extras import execute_values

from libs.ipc.new_link_record import SOURCE_NATURAL, SOURCE_YOUTUBE_CHANNEL
from libs.scoring.golden_discovery_runtime import GoldenDiscoveryRuntimeScorer

from libs.scoring.score_update import should_write

from .. import write_time_rescore as wtr
from ..libs.database import EXISTING_URL_LOOKUP_BATCH_SIZE, IngestionDatabase

LOGGER = logging.getLogger("ingestor")

# discovery_frozen is flipped by the GC service on a slow cadence, so a short
# per-process cache saves one domain_state round trip per shard per batch.
FROZEN_DOMAIN_CACHE_TTL_SEC = 300.0
FROZEN_DOMAIN_CACHE_MAX = 200_000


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


class DiscoveryDatabase(IngestionDatabase[bool]):
    def __init__(
        self,
        Session=None,
        inline_ranker: GoldenDiscoveryRuntimeScorer | None = None,
        inline_score_timeout_sec: float = 10.0,
        inline_score_batch_size: int = 5000,
        *,
        dsn: str | None = None,
        yb_bnl_batch_size: int | None = None,
        pool_size: int = 1,
        mgl_v2_ranker=None,
        rescore_existing: bool = False,
        score_change_min_dlogit: float = 0.1,
    ):
        if yb_bnl_batch_size is not None and (
            type(yb_bnl_batch_size) is not int or not 1 <= yb_bnl_batch_size <= 2**31 - 1
        ):
            raise ValueError("yb_bnl_batch_size must be a positive 32-bit integer or null")
        super().__init__(Session, dsn=dsn, pool_size=pool_size)
        self.inline_ranker = inline_ranker
        self.mgl_v2_ranker = mgl_v2_ranker
        self.rescore_existing = bool(rescore_existing and mgl_v2_ranker is not None)
        self.score_change_min_dlogit = score_change_min_dlogit
        self.rescore_stats_interval_sec = 60.0
        self._rescore_stats = Counter()
        self._rescore_stats_at = time.monotonic()
        self._mgl_lock = Lock()
        self.inline_score_timeout_sec = inline_score_timeout_sec
        self.inline_score_batch_size = max(1, inline_score_batch_size)
        self.yb_bnl_batch_size = yb_bnl_batch_size
        self._frozen_cache: dict[int, tuple[bool, float]] = {}
        self._frozen_cache_lock = Lock()

    def statement_stage(self, prefix: str) -> str:
        if prefix.startswith(("select url from", "select url, inlink_count_approx")):
            return "discovery_lookup"
        if prefix.startswith("insert into url_state_current_"):
            return "discovery_insert"
        if prefix.startswith("update url_state_current_"):
            return "discovery_update"
        return "other_sql"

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

    def _frozen_domains(self, cur, domain_ids: set[int]) -> set[int]:
        """Domains whose frontier the GC service has frozen: stop inserting
        their newly discovered links so the backlog cannot keep growing.
        Answers are cached for FROZEN_DOMAIN_CACHE_TTL_SEC."""
        if not domain_ids:
            return set()
        with self._frozen_cache_lock:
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

    def write_shard(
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

        # Use one lookup to route writes and to select URLs for inline scoring.
        # The write statements handle rows that change after this lookup.
        urls = [rec["url"] for _, rec in unique_items]
        if self.rescore_existing:
            existing = self._existing_rows(cur, tcur, urls)
        else:
            existing = dict.fromkeys(self._existing_urls(cur, tcur, urls))
        existing_before = existing

        score_by_url: dict[str, float] = {}
        score_updated_at = None
        rescore_by_url: dict[str, float] = {}
        if self.mgl_v2_ranker is not None:
            scoring_started = time.monotonic()
            try:
                with self._mgl_lock:
                    score_by_url, rescore_by_url, score_updated_at = self._mgl_v2_scores(
                        shard_id, unique_items, existing,
                    )
            finally:
                if self.timing_observer is not None:
                    self.timing_observer("inline_scoring", time.monotonic() - scoring_started)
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
        insert_rows = []
        update_rows = []
        priority_rows = []
        rescore_rows = []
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
            metadata = (
                rec.get("discovered_from"),
                int(rec.get("discovery_source_type", 0)),
                rec.get("parent_page_score"),
                int(rec.get("inlink_count_approx", 0)),
                int(rec.get("inlink_count_external", 0)),
                rec.get("anchor_text") or None,
            )
            if url in existing_before:
                if source == SOURCE_YOUTUBE_CHANNEL:
                    priority_rows.append((url, *metadata, url_score, url_score_at, source))
                elif url in rescore_by_url:
                    rescore_rows.append((url, *metadata, rescore_by_url[url], score_updated_at))
                else:
                    update_rows.append((url, *metadata))
            else:
                insert_rows.append((
                    url,
                    int(rec["domain_id"]),
                    float(rec.get("domain_score", 0.0)),
                    url_score,
                    url_score_at,
                    *metadata,
                    source,
                ))

        inserted_set = set()
        if insert_rows:
            returned = execute_values(
                cur,
                f"""
                INSERT INTO {tcur}
                  (url, domain_id, domain_score, url_score, url_score_updated_at, discovered_from,
                   discovery_source_type, parent_page_score,
                   inlink_count_approx, inlink_count_external, anchor_text, source)
                VALUES %s
                ON CONFLICT (url) DO NOTHING
                RETURNING url
                """,
                insert_rows,
                page_size=len(insert_rows),
                fetch=True,
            )
            inserted_set = {row[0] for row in returned}

        missing_updates = 0
        if update_rows or priority_rows or rescore_rows:
            if self.yb_bnl_batch_size is not None:
                cur.execute("SET LOCAL yb_bnl_batch_size = %s", (self.yb_bnl_batch_size,))
            if update_rows:
                missing_updates += len(update_rows) - self._update_discoveries(cur, tcur, update_rows)
            if priority_rows:
                missing_updates += len(priority_rows) - self._update_discoveries(
                    cur, tcur, priority_rows, update_priority=True,
                )

            if rescore_rows:
                missing_updates += len(rescore_rows) - self._update_discoveries(
                    cur, tcur, rescore_rows, update_rescore=True,
                )

        history_rows = [r for r in insert_rows if r[0] in inserted_set]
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

        insert_conflicts = len(insert_rows) - len(inserted_set)
        if insert_conflicts or missing_updates:
            LOGGER.warning(
                "ingest.discovery_write_skipped",
                extra={
                    "event": "ingest.discovery_write_skipped",
                    "shard_id": shard_id,
                    "insert_conflicts": insert_conflicts,
                    "missing_updates": missing_updates,
                },
            )

        results = [(idx, rec["url"] in inserted_set) for idx, rec in unique_items]
        results.extend(dup_results)
        results.extend(frozen_results)
        return results

    @staticmethod
    def _update_discoveries(
        cur, table: str, rows: list[tuple], *, update_priority: bool = False, update_rescore: bool = False,
    ) -> int:
        # New parent wins only when it has a strictly higher score; a NULL
        # (unknown) score ranks below any real score.
        pref = (
            "incoming.parent_page_score IS NOT NULL AND "
            "(current_url.parent_page_score IS NULL OR "
            "incoming.parent_page_score > current_url.parent_page_score)"
        )
        columns = ("url, discovered_from, discovery_source_type, parent_page_score, "
                   "inlink_count_approx, inlink_count_external, anchor_text")
        # An all-NULL VALUES column otherwise defaults to text.
        values = "%s, %s, %s, %s::double precision, %s, %s, %s"
        score_assignments = ""
        if update_priority:
            # Channel discoveries can raise a natural or channel score. Scores
            # set by injectors and higher existing scores are preserved.
            prio = (
                f"current_url.source IN ({SOURCE_NATURAL}, {SOURCE_YOUTUBE_CHANNEL}) AND "
                "incoming.url_score > COALESCE(current_url.url_score, 0)"
            )
            score_assignments = f""",
                url_score = CASE WHEN {prio}
                  THEN incoming.url_score ELSE current_url.url_score END,
                url_score_updated_at = CASE WHEN {prio}
                  THEN incoming.url_score_updated_at ELSE current_url.url_score_updated_at END,
                source = CASE WHEN {prio}
                  THEN incoming.source ELSE current_url.source END"""
            columns += ", url_score, url_score_updated_at, source"
            values += ", %s::double precision, %s::timestamptz, %s"
        elif update_rescore:
            valid = (
                f"current_url.source = {SOURCE_NATURAL} AND "
                "COALESCE(current_url.url_score, 0) <= 1.0 AND current_url.should_crawl IS NOT FALSE"
            )
            score_assignments = f""",
                url_score = CASE WHEN {valid}
                  THEN incoming.url_score ELSE current_url.url_score END,
                url_score_updated_at = CASE WHEN {valid}
                  THEN incoming.url_score_updated_at ELSE current_url.url_score_updated_at END"""
            columns += ", url_score, url_score_updated_at"
            values += ", %s::double precision, %s::timestamptz"
        execute_values(
            cur,
            f"""
            UPDATE {table} AS current_url
            SET inlink_count_approx = current_url.inlink_count_approx + incoming.inlink_count_approx,
                inlink_count_external = current_url.inlink_count_external + incoming.inlink_count_external,
                anchor_text = COALESCE(current_url.anchor_text, incoming.anchor_text),
                discovered_from = CASE WHEN {pref}
                  THEN incoming.discovered_from ELSE current_url.discovered_from END,
                discovery_source_type = CASE WHEN {pref}
                  THEN incoming.discovery_source_type ELSE current_url.discovery_source_type END,
                parent_page_score = CASE WHEN {pref}
                  THEN incoming.parent_page_score ELSE current_url.parent_page_score END{score_assignments}
            FROM (VALUES %s) AS incoming ({columns})
            WHERE current_url.url = incoming.url
            """,
            rows,
            template=f"({values})",
            page_size=len(rows),
        )
        return cur.rowcount

    @staticmethod
    def aggregate_links(recs: list[dict]) -> list[dict]:
        """Collapse discovery records by url: sum inlink counters, keep first
        non-null anchor, and keep the highest-scoring parent.
        This is the row-based reference for the columnar aggregation.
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
