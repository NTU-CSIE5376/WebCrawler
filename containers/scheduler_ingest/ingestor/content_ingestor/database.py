"""Content fetch results, history snapshots, and crawl event counters."""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone

from psycopg2.extras import execute_values

from libs.ipc.new_link_record import SOURCE_NATURAL

from ..libs.database import EXISTING_URL_LOOKUP_BATCH_SIZE, IngestionDatabase

BATCH_SIZE = 2000


@dataclass
class IngestResult:
    new_link: bool = False
    domain_id: int | None = None
    is_ok: bool = False
    is_upd: bool = False
    fail_reason: str | None = None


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


class ContentDatabase(IngestionDatabase[IngestResult]):
    def statement_stage(self, prefix: str) -> str:
        if prefix.startswith("select url, content_hash from"):
            return "result_hash_lookup"
        if prefix.startswith("insert into url_state_current_"):
            return "content_upsert"
        if prefix.startswith("insert into url_event_counter_"):
            return "event_counter"
        return "other_sql"

    def _tevt(self, shard_id: int) -> str:
        return f"url_event_counter_{shard_id:03d}"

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

    def write_shard(
        self, cur, shard_id: int, items: list[tuple[int, dict]],
    ) -> list[tuple[int, IngestResult]]:
        results: list[tuple[int, IngestResult]] = []
        for sub in self._split_unique_urls(items):
            results.extend(self._bulk_results_unique(cur, shard_id, sub))
        return results
