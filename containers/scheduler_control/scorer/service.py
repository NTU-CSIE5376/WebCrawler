from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Optional

import numpy as np

from psycopg2.errors import QueryCanceled
from psycopg2.extras import execute_values
from sqlalchemy.orm import sessionmaker

from libs.scoring.golden_discovery_runtime import GoldenDiscoveryRuntimeScorer
from libs.scoring.score_update import should_write


logger = logging.getLogger("golden_discovery_ranker_v1")


class MglScoringUnavailable(Exception):
    """MGL live and MGL scoring failed: the batch's transaction is rolled back, so url_score and
    url_score_updated_at stay unchanged and the rows remain eligible for a later batch."""

# Ranker scores are clipped to [0, 1]; url_score > 1 is a manually assigned
# priority (golden_inject = 3.0, wiki_pageview_inject = 1 + views/max) that the
# ranker must not overwrite. Both inject scripts stamp url_score_updated_at, so
# without this the steering TTL refresh would rescore them after a few days.
MANUAL_PRIORITY_EXCLUDED = "(url_score IS NULL OR url_score <= 1.0)"
UNSCORED_QUERIES = ("lateral", "hint", "single_scan", "first_seen")
UNSCORED_FALLBACK_QUERIES = ("single_scan", "first_seen")


@dataclass(frozen=True)
class GoldenDiscoveryRankerConfig:
    total_shards: int
    num_workers: int
    worker_id: int
    batch_size: int
    scan_interval_sec: int
    max_batches_per_shard: int
    # Domain-priority steering: when enabled, each batch only picks URLs from
    # domains with `domain_state.domain_score > 0` (i.e. domains that have
    # appeared in a golden batch). Ordered by domain_score DESC so higher-tier
    # golden domains are scored first. When disabled, the scorer keeps the
    # legacy first_seen-ASC behavior.
    domain_priority_steering_enabled: bool = False
    # v2 continuous re-scoring (steering path only). The v2 ranker's features
    # (inlink_count_*, anchor_text) change over time, so url_score is no longer
    # a write-once value — it must be refreshed.
    #   rescore_ttl_days: re-pick a URL once its score is older than this many
    #     days (in addition to never-scored rows). Sized so one full pass over
    #     the steering-eligible pool finishes well inside the TTL; see deploy
    #     notes. 0 disables TTL refresh (write-once, never re-score).
    #   min_age_days: do NOT score a URL until it has been in the DB this long,
    #     letting inlinks/anchors accumulate first. Younger rows keep their v1
    #     inline score until they age in. 0 disables the gate.
    rescore_ttl_days: int = 5
    min_age_days: int = 3
    #   rescore_before: one-shot backfill cutoff (ISO timestamp, e.g. the MGL v2
    #     switch time). When set it replaces the TTL clause: re-pick never-scored
    #     rows or rows scored before this instant, so each row is rescored once
    #     and then drops out. None = use rescore_ttl_days.
    rescore_before: Optional[str] = None
    #   score_change_min_dlogit: keep the stored url_score when the new score is
    #     within this many log-odds of it (only url_score_updated_at advances, so
    #     the offerer's url_score index entry is not rewritten). 0 = always write.
    score_change_min_dlogit: float = 0.0
    #   unscored_query: candidate search in unscored_only mode (no rescore_before,
    #     rescore_ttl_days=0). With stale stats (the unscored partial index reads as
    #     ~0 rows) the planner runs every per-domain LATERAL loop on the
    #     first_seen-keyed unscored partial index, re-reading all unscored rows of
    #     the shard per domain (118 domains x ~50k rows = 117 s on shard 217, 12/03).
    #       "lateral"     the original query, unchanged (default).
    #       "hint"        the same LATERAL query with a pg_hint_plan IndexScan on the
    #                     per-domain rescore index it was designed for.
    #       "single_scan" read the shard's unscored rows once, joined with domain_state.
    #                     Its cost grows with the shard's unscored backlog (it sorts all
    #                     of it): ~42 s on shard 62 with 545k NULL rows (12/15).
    #       "first_seen"  oldest never-scored rows of the shard, any domain: one ordered
    #                     read of the first_seen-keyed unscored partial index that stops
    #                     after batch_size rows, so its cost does not grow with the
    #                     backlog. Ignores domain tiers and the domain_score > 0 scope
    #                     (every never-scored row is eligible, as with
    #                     unscored_all_domains), so unscored_all_domains has no effect.
    #     Other modes always use the LATERAL query.
    unscored_query: str = "lateral"
    #   unscored_fallback_minutes: with unscored_query="hint", a statement timeout on a
    #     shard switches that shard to unscored_fallback_query for this many minutes
    #     (per worker), then hint is tried again. 0 = no fallback.
    unscored_fallback_minutes: int = 60
    #   unscored_fallback_query: "single_scan" (default, the original fallback) or
    #     "first_seen". On 12/15 one domain added 545k NULL rows to shard 62: the hinted
    #     per-domain search slowed from 4 s to over 30 s as that domain was scored, and
    #     single_scan took ~42 s, so the shard timed out on every visit and stopped
    #     draining. "first_seen" keeps draining it.
    unscored_fallback_query: str = "single_scan"
    #   unscored_all_domains: in unscored_only mode, when the domain_score > 0 search
    #     finds no candidates, also score never-scored rows of domain_score = 0 or
    #     unregistered domains (oldest first_seen first). Rows stay NULL when inline
    #     scoring at ingest did not score them (inline timeouts, or an ingestor without
    #     inline scoring); without this they are never scored, sit last in the offerer's
    #     url_score order, and keep the unscored partial index large.
    #     False = domain_score > 0 only (the original scope).
    unscored_all_domains: bool = False
    # Per SQL statement, local to the scoring transaction.
    statement_timeout_sec: int = 30


def _ranks(x: np.ndarray) -> np.ndarray:
    order = np.argsort(x, kind="stable")
    r = np.empty(len(x), dtype=np.float64)
    r[order] = np.arange(len(x))
    return r


def shadow_stats(current: np.ndarray, shadow: np.ndarray) -> dict[str, float]:
    """Agreement between the live score and the MGL shadow on one batch.

    expected_golden is the sum of calibrated P_self, i.e. how many next-batch
    golden URLs the shadow expects in this batch.
    """
    n = len(shadow)
    if n == 0:
        return {"n": 0}
    k = max(1, n // 10)
    top_cur = set(np.argsort(-current, kind="stable")[:k].tolist())
    top_sh = set(np.argsort(-shadow, kind="stable")[:k].tolist())
    if n > 1 and np.ptp(current) > 0 and np.ptp(shadow) > 0:
        spearman = float(np.corrcoef(_ranks(current), _ranks(shadow))[0, 1])
    else:
        spearman = 0.0
    return {
        "n": n,
        "spearman": round(spearman, 4),
        "top10_overlap": round(len(top_cur & top_sh) / k, 4),
        "expected_golden": round(float(shadow.sum()), 6),
        "shadow_p50": float(np.percentile(shadow, 50)),
        "shadow_p90": float(np.percentile(shadow, 90)),
        "shadow_max": float(shadow.max()),
    }


class GoldenDiscoveryRankerService:
    def __init__(
        self,
        cfg: GoldenDiscoveryRankerConfig,
        Session: sessionmaker,
        scorer: Optional[GoldenDiscoveryRuntimeScorer],
        shadow_scorer: Optional[Any] = None,
        mgl_live: bool = False,
    ):
        if cfg.statement_timeout_sec <= 0:
            raise ValueError("statement_timeout_sec must be positive")
        if cfg.unscored_query not in UNSCORED_QUERIES:
            raise ValueError(f"unscored_query must be one of {UNSCORED_QUERIES}, got {cfg.unscored_query!r}")
        if cfg.unscored_fallback_query not in UNSCORED_FALLBACK_QUERIES:
            raise ValueError(f"unscored_fallback_query must be one of {UNSCORED_FALLBACK_QUERIES}, "
                             f"got {cfg.unscored_fallback_query!r}")
        self.cfg = cfg
        self.Session = Session
        self.scorer = scorer
        # MGL P_self shadow (fable-crawl-selection DESIGN.md, step R1): scores the
        # same batch with the candidate model and logs how it would re-rank it.
        # Never written to the DB; None = off.
        self.shadow_scorer = shadow_scorer
        # Step R2: write the MGL score to url_score instead of the legacy score.
        # Needs shadow_scorer. With MGL live every written score comes from MGL: a batch whose MGL
        # scoring fails is rolled back and retried later, never written with the legacy score (with
        # TTL 0 a legacy-scored row would never be revisited). The legacy scorer stays loaded only
        # for an explicit rollback (mgl_live off); scorer=None is MGL-only mode (main.load_scorers).
        self.mgl_live = mgl_live and shadow_scorer is not None
        self._last_variant: dict[int, str] = {}
        self._fallback_until: dict[int, float] = {}

    @staticmethod
    def _table(shard_id: int) -> str:
        return f"url_state_current_{shard_id:03d}"

    def _shard_ids(self) -> list[int]:
        """Order in which this worker visits shards on each run_once.

        Every worker visits every shard. Workers stagger their starting
        offset by `total_shards // num_workers` so the four (or N) of
        them don't all queue up on shard 0 first — but the static
        partition is gone, so a worker that finishes its starting
        section keeps walking and picks up shards that another worker
        would previously have owned. URL-level FOR UPDATE SKIP LOCKED
        inside `_score_batch` handles the resulting concurrent claims
        on the same shard.

        Replaces the prior static partition (worker N saw shards
        [N, N + num_workers, ...]) which could not reassign work when
        one worker drew a disproportionate share of the very large
        (256M-row) shards while other workers sat idle after draining
        their own assignment.
        """
        if self.cfg.num_workers <= 0:
            return list(range(self.cfg.total_shards))
        step = max(1, self.cfg.total_shards // self.cfg.num_workers)
        offset = (self.cfg.worker_id * step) % self.cfg.total_shards
        return [
            (offset + i) % self.cfg.total_shards
            for i in range(self.cfg.total_shards)
        ]

    def _claim_steering_batch(self, cur, shard_id: int) -> list:
        """Find candidates without locks, then claim only this batch's rows.

        Keep the indexed per-domain candidate search. Its global Sort may read
        many candidates, so FOR UPDATE must run in a separate, bounded query.
        Claim once and score even a partial batch: never run another candidate
        search while retaining row locks. Scoring and the update remain in the
        claiming transaction.
        """
        table = self._table(shard_id)
        gates = f"""
            u.should_crawl = TRUE
            AND u.first_seen < NOW() - make_interval(days => %s)
            AND {MANUAL_PRIORITY_EXCLUDED}
        """
        gate_params = [self.cfg.min_age_days]
        if self.cfg.rescore_before:
            gates += """ AND (u.url_score_updated_at IS NULL
                OR u.url_score_updated_at < %s::timestamptz)"""
            gate_params.append(self.cfg.rescore_before)
        elif self.cfg.rescore_ttl_days > 0:
            gates += """ AND (u.url_score_updated_at IS NULL
                OR u.url_score_updated_at < NOW() - make_interval(days => %s))"""
            gate_params.append(self.cfg.rescore_ttl_days)
        else:
            gates += " AND u.url_score_updated_at IS NULL"

        variant = self._unscored_variant(shard_id)
        self._last_variant[shard_id] = variant
        if variant == "first_seen":
            # Already spans every domain: no zero-tier second stage.
            return self._claim_unscored_first_seen(cur, table, gates, gate_params)
        if variant == "hint":
            self._discover_lateral_hinted(cur, table, gates, gate_params, shard_id)
        elif variant == "single_scan":
            # Same order as the LATERAL query: its per-domain LIMIT equals the outer LIMIT, so
            # dropping it changes nothing; the shard's unscored rows are read once.
            cur.execute(
                f"""
                SELECT u.url
                FROM {table} u
                JOIN domain_state d ON d.domain_id = u.domain_id
                WHERE {gates}
                  AND d.shard_id = %s AND d.domain_score > 0
                ORDER BY d.domain_score DESC,
                         u.url_score_updated_at ASC NULLS FIRST
                LIMIT %s
                """,
                tuple(gate_params + [shard_id, self.cfg.batch_size]),
            )
        else:
            self._discover_lateral(cur, table, gates, gate_params, shard_id)
        candidates = [row[0] for row in cur.fetchall()]
        if not candidates:
            if self.unscored_only and self.cfg.unscored_all_domains:
                return self._claim_zero_tier(cur, table, gates, gate_params, shard_id)
            return []
        return self._claim(cur, table, gates, gate_params, shard_id, candidates)

    def _claim_unscored_first_seen(self, cur, table: str, gates: str, gate_params: list) -> list:
        """unscored_query="first_seen": the shard's oldest never-scored rows, any domain.

        The unscored_only gates (should_crawl, url_score_updated_at IS NULL) match the
        first_seen-keyed unscored partial index, so the search is one ordered index read
        that stops after batch_size rows: no domain_state join, no per-domain loop, no
        sort of the whole backlog. As in the other claims, the search takes no locks
        and a second, bounded statement rechecks the gates and locks the batch.
        """
        cur.execute(
            f"""
            SELECT u.url
            FROM {table} u
            WHERE {gates}
            ORDER BY u.first_seen ASC
            LIMIT %s
            """,
            tuple(gate_params + [self.cfg.batch_size]),
        )
        candidates = [row[0] for row in cur.fetchall()]
        if not candidates:
            return []
        cur.execute(
            f"""
            SELECT u.url, u.inlink_count_approx, u.inlink_count_external, u.anchor_text,
                   u.discovery_source_type, u.discovered_from,
                   u.url_score, u.url_score_updated_at IS NOT NULL
            FROM {table} u
            WHERE {gates}
              AND u.url = ANY(%s::text[])
            ORDER BY u.first_seen ASC
            LIMIT %s
            FOR UPDATE OF u SKIP LOCKED
            """,
            tuple(gate_params + [candidates, self.cfg.batch_size]),
        )
        return cur.fetchall()

    def _claim_zero_tier(self, cur, table: str, gates: str, gate_params: list, shard_id: int) -> list:
        """Second stage of unscored_only (unscored_all_domains): never-scored rows of domains
        with domain_score = 0 or no domain_state row, oldest first_seen first.

        Runs only after the domain_score > 0 search found nothing, so higher tiers keep
        priority. The gates (unscored_only: url_score_updated_at IS NULL) match the
        first_seen-keyed unscored partial index: one ordered pass over the shard's unscored
        rows with a primary-key lookup in domain_state, no per-domain loop. It skips only
        domain_score > 0 rows the first stage did not return (too young, or locked).
        """
        self._last_variant[shard_id] = "zero_tier"
        zero = "COALESCE(d.domain_score, 0) <= 0"
        cur.execute(
            f"""
            SELECT u.url
            FROM {table} u
            LEFT JOIN domain_state d ON d.domain_id = u.domain_id
            WHERE {gates}
              AND {zero}
            ORDER BY u.first_seen ASC
            LIMIT %s
            """,
            tuple(gate_params + [self.cfg.batch_size]),
        )
        candidates = [row[0] for row in cur.fetchall()]
        if not candidates:
            return []
        cur.execute(
            f"""
            SELECT u.url, u.inlink_count_approx, u.inlink_count_external, u.anchor_text,
                   u.discovery_source_type, u.discovered_from,
                   u.url_score, u.url_score_updated_at IS NOT NULL
            FROM {table} u
            LEFT JOIN domain_state d ON d.domain_id = u.domain_id
            WHERE {gates}
              AND u.url = ANY(%s::text[])
              AND {zero}
            ORDER BY u.first_seen ASC
            LIMIT %s
            FOR UPDATE OF u SKIP LOCKED
            """,
            tuple(gate_params + [candidates, self.cfg.batch_size]),
        )
        return cur.fetchall()

    @property
    def unscored_only(self) -> bool:
        return not self.cfg.rescore_before and self.cfg.rescore_ttl_days <= 0

    def _unscored_variant(self, shard_id: int) -> str:
        if not self.unscored_only:
            return "lateral"
        if (self.cfg.unscored_query == "hint"
                and self._fallback_until.get(shard_id, 0.0) > time.monotonic()):
            return self.cfg.unscored_fallback_query
        return self.cfg.unscored_query

    def _note_timeout(self, shard_id: int) -> None:
        """A statement timeout on a hinted shard switches it to unscored_fallback_query for a while."""
        if self._unscored_variant(shard_id) != "hint" or self.cfg.unscored_fallback_minutes <= 0:
            return
        if self._last_variant.get(shard_id) == "zero_tier":
            # The hinted domain_score > 0 search finished; only the second stage timed out.
            return
        self._fallback_until[shard_id] = time.monotonic() + self.cfg.unscored_fallback_minutes * 60
        logger.warning(
            "golden_discovery_ranker_v1.unscored_fallback",
            extra={"event": "golden_discovery_ranker_v1.unscored_fallback", "worker_id": self.cfg.worker_id,
                   "shard_id": shard_id, "from_query": "hint", "to_query": self.cfg.unscored_fallback_query,
                   "minutes": self.cfg.unscored_fallback_minutes, "reason": "statement_timeout"},
        )

    def _discover_lateral_hinted(self, cur, table: str, gates: str, gate_params: list,
                                 shard_id: int) -> None:
        # Distinct aliases (uc inside, x outside): pg_hint_plan ignores a hint whose alias is ambiguous.
        inner = gates.replace("u.", "uc.")
        cur.execute(
            f"""/*+ IndexScan(uc idx_{table}_golden_discovery_v2_rescore) */
            SELECT x.url
            FROM domain_state d
            CROSS JOIN LATERAL (
                SELECT uc.url, uc.url_score_updated_at
                FROM {table} uc
                WHERE uc.domain_id = d.domain_id AND {inner}
                ORDER BY uc.url_score_updated_at ASC NULLS FIRST
                LIMIT %s
            ) x
            WHERE d.shard_id = %s AND d.domain_score > 0
            ORDER BY d.domain_score DESC,
                     x.url_score_updated_at ASC NULLS FIRST
            LIMIT %s
            """,
            tuple(gate_params + [self.cfg.batch_size, shard_id, self.cfg.batch_size]),
        )

    def _discover_lateral(self, cur, table: str, gates: str, gate_params: list, shard_id: int) -> None:
        cur.execute(
            f"""
            SELECT u.url
            FROM domain_state d
            CROSS JOIN LATERAL (
                SELECT u.url, u.url_score_updated_at
                FROM {table} u
                WHERE u.domain_id = d.domain_id AND {gates}
                ORDER BY u.url_score_updated_at ASC NULLS FIRST
                LIMIT %s
            ) u
            WHERE d.shard_id = %s AND d.domain_score > 0
            ORDER BY d.domain_score DESC,
                     u.url_score_updated_at ASC NULLS FIRST
            LIMIT %s
            """,
            tuple(gate_params + [self.cfg.batch_size, shard_id, self.cfg.batch_size]),
        )

    def _claim(self, cur, table: str, gates: str, gate_params: list, shard_id: int,
               candidates: list[str]) -> list:
        # Recheck all gates on the live base rows, and return their current
        # feature values. Concurrent workers skip each other's claims;
        # rows changed between discovery and locking are not blindly scored.
        cur.execute(
            f"""
            SELECT u.url, u.inlink_count_approx, u.inlink_count_external, u.anchor_text,
                   u.discovery_source_type, u.discovered_from,
                   u.url_score, u.url_score_updated_at IS NOT NULL
            FROM {table} u
            JOIN domain_state d ON d.domain_id = u.domain_id
            WHERE {gates}
              AND u.url = ANY(%s::text[])
              AND d.shard_id = %s AND d.domain_score > 0
            ORDER BY d.domain_score DESC,
                     u.url_score_updated_at ASC NULLS FIRST
            LIMIT %s
            FOR UPDATE OF u SKIP LOCKED
            """,
            tuple(gate_params + [candidates, shard_id, self.cfg.batch_size]),
        )
        return cur.fetchall()

    def _score_batch(self, shard_id: int) -> int:
        started = time.monotonic()
        table = self._table(shard_id)

        with self.Session.begin() as sess:
            with sess.connection().connection.cursor() as cur:
                cur.execute(
                    "SELECT set_config('statement_timeout', %s, true)",
                    (f"{self.cfg.statement_timeout_sec}s",),
                )
                if self.cfg.domain_priority_steering_enabled:
                    fetched = self._claim_steering_batch(cur, shard_id)
                else:
                    cur.execute(
                        f"""
                        SELECT url, inlink_count_approx, inlink_count_external, anchor_text,
                               discovery_source_type, discovered_from,
                               url_score, url_score_updated_at IS NOT NULL
                        FROM {table}
                        WHERE should_crawl = TRUE
                          AND url_score_updated_at IS NULL
                          AND {MANUAL_PRIORITY_EXCLUDED}
                        ORDER BY first_seen ASC NULLS LAST
                        FOR UPDATE SKIP LOCKED
                        LIMIT %s
                        """,
                        (self.cfg.batch_size,),
                    )
                    fetched = cur.fetchall()
                if not fetched:
                    return 0
                urls = [row[0] for row in fetched]

                if self.mgl_live:
                    scores = self._mgl_live_scores(shard_id, fetched)
                    if scores is None:
                        # Raising inside Session.begin() rolls back the claim: no row is touched.
                        raise MglScoringUnavailable(f"shard {shard_id}: MGL scoring failed, batch rolled back")
                    model = "mgl"
                else:
                    scores = self._legacy_scores(fetched, urls)
                    model = "legacy"
                    if self.shadow_scorer is not None:
                        self._log_shadow(shard_id, fetched, scores)
                rows, touch = [], []
                for row, score in zip(fetched, scores):
                    old = row[6] if len(row) > 6 else None
                    old_scored = bool(row[7]) if len(row) > 7 else False
                    if should_write(old, old_scored, score, self.cfg.score_change_min_dlogit):
                        rows.append((row[0], score))
                    else:
                        touch.append((row[0],))

                # Keep score history compact: the ranker refreshes
                # current.url_score in place and uses url_score_updated_at as
                # the only completion bit.
                if rows:
                    execute_values(
                        cur,
                        f"""
                        UPDATE {table} AS u
                        SET
                            url_score = v.score::double precision,
                            url_score_updated_at = CURRENT_TIMESTAMP
                        FROM (VALUES %s) AS v(url, score)
                        WHERE u.url = v.url
                        """,
                        rows,
                        page_size=len(rows),
                    )
                # Score barely moved: advance only the completion bit, leave
                # url_score (and its offerer index entry) untouched.
                if touch:
                    execute_values(
                        cur,
                        f"""
                        UPDATE {table} AS u
                        SET url_score_updated_at = CURRENT_TIMESTAMP
                        FROM (VALUES %s) AS v(url)
                        WHERE u.url = v.url
                        """,
                        touch,
                        page_size=len(touch),
                    )
                scored = len(rows) + len(touch)

        logger.info(
            "golden_discovery_ranker_v1.score_batch",
            extra={
                "event": "golden_discovery_ranker_v1.score_batch",
                "worker_id": self.cfg.worker_id,
                "shard_id": shard_id,
                "scored_urls": scored,
                "score_writes": len(rows),
                "score_unchanged": len(touch),
                "duration_s": round(time.monotonic() - started, 3),
                "query_variant": {"hint": "unscored_hint_v1", "single_scan": "unscored_single_scan_v1",
                                  "zero_tier": "unscored_zero_tier_v1",
                                  "first_seen": "unscored_first_seen_v1"}.get(
                    self._last_variant.get(shard_id, "lateral"), "bounded_claim_once_v2"),
                "model": model,
            },
        )
        return scored

    def _legacy_scores(self, fetched: list, urls: list[str]) -> list[float]:
        # v2 ranker consumes prefetch features (inlink/anchor) via
        # score_many_rows; v1 only needs the URL string. Detect by
        # capability so this path stays drop-in for both.
        if hasattr(self.scorer, "score_many_rows"):
            recs = [
                {
                    "url": row[0],
                    "inlink_count_approx": row[1],
                    "inlink_count_external": row[2],
                    "anchor_text": row[3],
                }
                for row in fetched
            ]
            return self.scorer.score_many_rows(recs)
        return self.scorer.score_many(urls)

    @staticmethod
    def _mgl_recs(fetched: list) -> list[dict]:
        return [
            {
                "url": row[0],
                "inlink_count_approx": row[1],
                "inlink_count_external": row[2],
                "anchor_text": row[3],
                "discovery_source_type": row[4],
                "discovered_from": row[5],
            }
            for row in fetched
        ]

    def _mgl_live_scores(self, shard_id: int, fetched: list) -> Optional[list[float]]:
        """MGL scores to write, or None when MGL scoring failed (the caller rolls the batch back)."""
        try:
            scores = self.shadow_scorer.score_many_rows(self._mgl_recs(fetched))
            if len(scores) != len(fetched):
                raise RuntimeError(f"MGL scorer returned {len(scores)} scores for {len(fetched)} rows")
            return scores
        except Exception as e:
            logger.error(
                "golden_discovery_ranker_v1.mgl_live_error",
                extra={
                    "event": "golden_discovery_ranker_v1.mgl_live_error",
                    "worker_id": self.cfg.worker_id,
                    "shard_id": shard_id,
                    "error": str(e),
                    "action": "rollback",
                    "rows": len(fetched),
                },
            )
            return None

    def _log_shadow(self, shard_id: int, fetched: list, scores: list[float]) -> None:
        """Log how the MGL P_self model would rank this batch. Failures are logged, never raised."""
        try:
            recs = self._mgl_recs(fetched)
            shadow = np.asarray(self.shadow_scorer.score_many_rows(recs), dtype=np.float64)
            stats = shadow_stats(np.asarray(scores, dtype=np.float64), shadow)
        except Exception as e:
            logger.error(
                "golden_discovery_ranker_v1.mgl_shadow_error",
                extra={
                    "event": "golden_discovery_ranker_v1.mgl_shadow_error",
                    "worker_id": self.cfg.worker_id,
                    "shard_id": shard_id,
                    "error": str(e),
                },
            )
            return
        logger.info(
            "golden_discovery_ranker_v1.mgl_shadow",
            extra={
                "event": "golden_discovery_ranker_v1.mgl_shadow",
                "worker_id": self.cfg.worker_id,
                "shard_id": shard_id,
                **stats,
            },
        )

    def run_once(self) -> dict[str, int]:
        totals = {"scored_urls": 0, "scored_batches": 0}

        for shard_id in self._shard_ids():
            batches = 0
            while batches < self.cfg.max_batches_per_shard:
                try:
                    count = self._score_batch(shard_id)
                except QueryCanceled:
                    # _score_batch has rolled back before visiting another shard.
                    self._note_timeout(shard_id)
                    logger.warning(
                        "golden_discovery_ranker_v1.statement_timeout",
                        extra={"event": "golden_discovery_ranker_v1.statement_timeout",
                               "worker_id": self.cfg.worker_id, "shard_id": shard_id,
                               "statement_timeout_sec": self.cfg.statement_timeout_sec},
                    )
                    break
                except MglScoringUnavailable:
                    # Already logged as mgl_live_error (action=rollback). Move on to the next shard
                    # instead of retrying the same rows in a tight loop.
                    break
                if count == 0:
                    break
                batches += 1
                totals["scored_batches"] += 1
                totals["scored_urls"] += count

        logger.info(
            "golden_discovery_ranker_v1.run_once",
            extra={
                "event": "golden_discovery_ranker_v1.run_once",
                "worker_id": self.cfg.worker_id,
                **totals,
            },
        )
        return totals

    def run_forever(self) -> None:
        while True:
            try:
                self.run_once()
            except Exception as e:
                logger.error(
                    "golden_discovery_ranker_v1.error",
                    extra={
                        "event": "golden_discovery_ranker_v1.error",
                        "worker_id": self.cfg.worker_id,
                        "error": str(e),
                    },
                )
            time.sleep(self.cfg.scan_interval_sec)
