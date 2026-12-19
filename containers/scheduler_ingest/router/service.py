from __future__ import annotations

import hashlib
import logging
import os
import time
from collections import defaultdict
from pathlib import Path
from dataclasses import dataclass
from typing import Any, Dict, Set


logger = logging.getLogger("router")

import psycopg2
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError, InterfaceError

from libs.config.loader import load_yaml, require
from libs.db.sharding.key import load_sharding_config
from libs.db.sharding.router import ShardRouter, host_of
from libs.ipc.jsonio import read_json, read_jsonl_with_size
from libs.ipc.parquet import ParquetBatchWriter
from libs.ipc.routed_schema import CONTENT_SCHEMA, DISCOVERY_SCHEMA
from libs.ipc.new_link_record import (
    DISCOVERY_SOURCE_PAGE_OUTLINK,
    SOURCE_YOUTUBE_CHANNEL,
    SOURCE_NATURAL,
)
from libs.stats.delta_writer import StatsDeltaWriter
from libs.ipc.folder_reader import current_interval

from .domain_resolver import DomainResolver

# Crawler-assigned priorities (only YouTube channel links today) live on the
# manual tier: strictly above the ranker's [0, 1] range, below golden's 3.0.
MANUAL_PRIORITY_MIN = 1.0
MANUAL_PRIORITY_MAX = 2.0


class RouterOutputError(RuntimeError):
    """Output failed: the source folder must not be checkpointed."""

# domain_id never changes for a domain and domain_score moves slowly, so the
# domain cache outlives a folder. It is dropped every DOMAIN_CACHE_TTL_SEC (to
# pick up new domain scores) or when it grows past DOMAIN_CACHE_MAX entries.
# Memory: ~200-250 B per entry, so 200k entries is ~40-50 MB per router and
# ~0.8 GB worst case across 16 routers (the container has no memory limit and
# shares the host with a YB tserver). Raise it if the hit rate is too low.
DOMAIN_CACHE_TTL_SEC = 3600.0
DOMAIN_CACHE_MAX = 200_000

# Same-domain outlink cap. 0 = off (default). Env overrides YAML so the cap can
# be switched on or off without a rebuild; the routers env limits it to a
# canary subset (comma-separated router ids, empty = every router).
ENV_MAX_SAME_DOMAIN_OUTLINKS = "ROUTER_MAX_SAME_DOMAIN_OUTLINKS"
ENV_SAME_DOMAIN_CAP_ROUTERS = "ROUTER_SAME_DOMAIN_CAP_ROUTERS"


def _priority_fields(link: Dict[str, Any]) -> Dict[str, Any]:
    """url_priority / source for a crawler outlink that carries a priority;
    {} (natural discovery) for everything else or an out-of-range value."""
    priority = link.get("priority")
    if not isinstance(priority, (int, float)) or isinstance(priority, bool):
        return {}
    if not MANUAL_PRIORITY_MIN < priority <= MANUAL_PRIORITY_MAX:
        return {}
    return {"url_priority": float(priority), "source": SOURCE_YOUTUBE_CHANNEL}


_PAGE_FIELDS = [name for name in CONTENT_SCHEMA.names if name not in {
    "url", "outlinks", "shard_id", "domain_id", "domain_score", "content_hash",
}]


def _link_columns(records):
    """Flatten JSON outlinks once. Offsets preserve empty pages and link order."""
    offsets = [0]
    links = []
    for rec in records:
        links.extend(link for link in rec.get("outlinks", []) if link.get("url"))
        offsets.append(len(links))
    return np.asarray(offsets, dtype=np.int32), pa.record_batch({
        "url": pa.array([link["url"] for link in links], type=pa.string()),
        "anchor": pa.array([link.get("anchor") for link in links], type=pa.string()),
        "priority": pa.array([
            _priority_fields(link).get("url_priority") if "priority" in link else None
            for link in links
        ], type=pa.float64()),
    })


def _hostnames(urls):
    # Restrict the fast path to simple ASCII authorities. Delegate credentials,
    # IPv6, Unicode, malformed and relative inputs to the existing URL parser.
    matches = pc.extract_regex(
        urls, r"^[Hh][Tt][Tt][Pp][Ss]?://(?P<host>[A-Za-z0-9._-]+)(?::[0-9]+)?(?:[/?#]|$)",
    )
    hosts = pc.ascii_lower(pc.struct_field(matches, "host"))
    if hosts.null_count:
        missing = pc.is_null(hosts)
        parsed = [host_of(url) for url in urls.filter(missing).to_pylist()]
        hosts = pc.replace_with_mask(hosts, missing, pa.array(parsed, type=pa.string()))
    return hosts


def _routing_columns(routes, resolved):
    return pa.record_batch({
        "shard_id": pa.array([sid for _, sid, _ in routes], type=pa.int64()),
        "domain_id": pa.array([resolved[d][0] for d, _, _ in routes], type=pa.int64()),
        "domain_score": pa.array([resolved[d][1] for d, _, _ in routes], type=pa.float64()),
    })


def _discovery_mask(external, parent, offsets, cap):
    """Count only same-domain links, resetting the cumulative count at each page."""
    if not cap:
        return pa.repeat(True, len(external)), np.zeros(len(offsets) - 1, dtype=np.int64)
    same = pc.invert(external).to_numpy(zero_copy_only=False)
    prefix = np.empty(len(same) + 1, dtype=np.int64)
    prefix[0] = 0
    np.cumsum(same, out=prefix[1:])
    starts = prefix[offsets]
    position = prefix[1:] - starts[parent.to_numpy()]
    return pa.array(~same | (position <= cap)), np.maximum(np.diff(starts) - cap, 0)


def sha1_hex(s: str) -> str:
    return hashlib.sha1(s.encode("utf-8", errors="replace")).hexdigest()

@dataclass(frozen=True)
class RouterConfig:
    router_id: int

    crawler_dir_template: str
    ingestor_dir_template: str
    progress_template: str
    stats_dir: str

    interval_minutes: int
    scan_sleep_minutes: int

    num_shards: int
    shards_per_ingestor: int

    domain_overrides: Dict[str, int]
    split_subdomains: Set[str]

    postgres_dsn: str
    folder_close_grace_minutes: int | None = None
    output_batch_records: int = 16384
    output_max_buffer_mib: int = 64
    output_flush_seconds: float = 1.0

    # Max same-domain outlinks per page that become discovery records; links
    # past it stay in the page's outlinks but are not routed. 0 = off.
    max_same_domain_outlinks: int = 0
    batch_outlinks: int = 32_768

    def __post_init__(self):
        if type(self.batch_outlinks) is not int or self.batch_outlinks < 1:
            raise ValueError("router.batch_outlinks must be a positive integer")


@dataclass
class _FolderCounts:
    files: int = 0
    records: int = 0
    links: int = 0
    errors: int = 0
    capped_pages: int = 0
    capped_links: int = 0


class RouterService:
    def __init__(self, cfg: RouterConfig):
        self.cfg = cfg
        self.parquet_writer = ParquetBatchWriter(cfg.router_id,
            batch_records=cfg.output_batch_records,
            max_buffer_bytes=cfg.output_max_buffer_mib*1024**2,
            flush_seconds=cfg.output_flush_seconds)
        self.sharder = ShardRouter(
            num_shards=self.cfg.num_shards,
            shards_per_ingestor=self.cfg.shards_per_ingestor,
            domain_overrides=self.cfg.domain_overrides,
            split_subdomains=self.cfg.split_subdomains,
        )
        self.engine = create_engine(
            self.cfg.postgres_dsn,
            pool_pre_ping=True,
            pool_recycle=1800,
            pool_size=2,
            max_overflow=1,
            pool_timeout=30,
            future=True,
            connect_args={
                "keepalives": 1,
                "keepalives_idle": 30,
                "keepalives_interval": 5,
                "keepalives_count": 5
            },
        )
        self.Session = sessionmaker(bind=self.engine, autoflush=False, autocommit=False, future=True)
        self.stats = StatsDeltaWriter(self.cfg.stats_dir)
        self._domain_cache: Dict[str, tuple[int, float]] = {}
        self._domain_cache_born = time.monotonic()
        cap = self.cfg.max_same_domain_outlinks
        logger.info(
            "route.outlink_cap_config",
            extra={"event": "route.outlink_cap_config",
                   "same_domain_cap_enabled": cap > 0,
                   "max_same_domain_outlinks": cap},
        )

    def _out_dir(self, ingestor_id: int) -> Path:
        base = Path(self.cfg.ingestor_dir_template.format(id=ingestor_id))
        date, time = current_interval(self.cfg.interval_minutes)
        return base / date / time

    def _flush(self, pending) -> None:
        """Partition after resolving the batch, keeping each destination in input order."""
        try:
            for kind, batch in pending.items():
                owners = batch["shard_id"].to_numpy() // self.sharder.shards_per_ingestor
                for owner in np.unique(owners):
                    part = batch.filter(pa.array(owners == owner))
                    self.parquet_writer.append_batch(self._out_dir(int(owner)), kind, part)
        except Exception as exc:
            raise RouterOutputError("could not publish router output") from exc

    def _domain_cache_for_folder(self) -> Dict[str, tuple[int, float]]:
        if (
            time.monotonic() - self._domain_cache_born >= DOMAIN_CACHE_TTL_SEC
            or len(self._domain_cache) > DOMAIN_CACHE_MAX
        ):
            self._domain_cache = {}
            self._domain_cache_born = time.monotonic()
        return self._domain_cache

    def _batches(self, records):
        """Keep pages whole, including a single page larger than either budget."""
        pages = []
        parents = set()
        units = size = 0
        byte_limit = self.cfg.output_max_buffer_mib * 1024**2
        for rec, raw_size in records:
            links = rec.get("outlinks", [])
            cost = max(1, len(links))
            parent = rec.get("url") if links else None
            # A repeated parent must see a fresh score, even within one folder.
            if pages and (units + cost > self.cfg.batch_outlinks
                          or size + raw_size > byte_limit or parent in parents):
                yield pages
                pages, parents = [], set()
                units = size = 0
            pages.append(rec)
            if parent:
                parents.add(parent)
            units += cost
            size += raw_size
        if pages:
            yield pages

    @staticmethod
    def _parent_scores(sess, parents):
        scores = {}
        for shard, urls in parents.items():
            query = text(
                f"SELECT url, url_score FROM url_state_current_{shard:03d} WHERE url IN :urls"
            ).bindparams(bindparam("urls", expanding=True))
            # Bound SQL parameters independently of the number of outlinks.
            for start in range(0, len(urls), 1000):
                for url, score in sess.execute(query, {"urls": urls[start:start + 1000]}):
                    if score is not None:
                        scores[url] = float(score)
        return scores

    def _prepare_batch(self, records, cache):
        offsets, links = _link_columns(records)
        parent = pc.list_parent_indices(pa.ListArray.from_arrays(offsets, links["url"]))
        hosts = _hostnames(links["url"]).dictionary_encode()
        # Only distinct hosts cross back into Python for public suffix and shard rules.
        destinations = [self.sharder.route(host) for host in hosts.dictionary.to_pylist()]
        sources = [self.sharder.route(host_of(rec.get("url"))) for rec in records]
        domains = {domain: shard for domain, shard, _ in sources + destinations}
        parents = defaultdict(list)
        for i, (rec, (_, shard, _)) in enumerate(zip(records, sources)):
            if offsets[i] != offsets[i + 1] and rec.get("url"):
                parents[shard].append(rec["url"])

        # Isolate new IDs until commit. Do not hold a transaction during Arrow work.
        cached = {d: cache[d] for d in domains if d in cache}
        with self.Session() as sess, sess.begin():
            resolved = DomainResolver(sess, cached).batch_ensure_and_get(domains)
            scores = self._parent_scores(sess, parents)
        cache.update(resolved)

        source = _routing_columns(sources, resolved)
        dest = _routing_columns(destinations, resolved).take(hosts.indices)
        page_urls = pa.array([row.get("url") for row in records], type=pa.string())
        page_scores = pa.array([scores.get(row.get("url")) for row in records], type=pa.float64())
        external = pc.not_equal(dest["domain_id"], source["domain_id"].take(parent))
        priority = links["priority"]
        discoveries = pa.RecordBatch.from_pydict({
            "url": links["url"],
            "status": pa.repeat("new", len(links)),
            "shard_id": dest["shard_id"],
            "domain_id": dest["domain_id"],
            "domain_score": dest["domain_score"],
            "discovered_from": page_urls.take(parent),
            "discovery_source_type": pa.repeat(DISCOVERY_SOURCE_PAGE_OUTLINK, len(links)),
            "parent_page_score": page_scores.take(parent),
            "inlink_count_approx": pa.repeat(1, len(links)),
            "inlink_count_external": external.cast(pa.int64()),
            "anchor_text": links["anchor"],
            "url_priority": priority,
            "source": pc.if_else(pc.is_valid(priority), SOURCE_YOUTUBE_CHANNEL, SOURCE_NATURAL),
        }, schema=DISCOVERY_SCHEMA)

        # The cap affects discovery only. Keep the complete, ordered content list.
        outlinks = pa.ListArray.from_arrays(offsets, pa.StructArray.from_arrays(
            [links["url"], dest["domain_id"], links["anchor"]], names=["url", "domain_id", "anchor"],
        ))
        content = pa.RecordBatch.from_pydict({
            **{name: [row.get(name) for row in records] for name in _PAGE_FIELDS},
            "url": page_urls, "outlinks": outlinks, "shard_id": source["shard_id"],
            "domain_id": source["domain_id"], "domain_score": source["domain_score"],
            "content_hash": [
                sha1_hex(row["content"]) if row.get("status") == "ok"
                and isinstance(row.get("content"), str) else None for row in records
            ],
        }, schema=CONTENT_SCHEMA)

        caps = []
        cap = self.cfg.max_same_domain_outlinks
        if cap and np.diff(offsets).max() > cap:
            keep, excess = _discovery_mask(external, parent, offsets, cap)
            discoveries = discoveries.filter(keep)
            for i in np.flatnonzero(excess):
                caps.append((sources[i][0], records[i].get("url"),
                             int(offsets[i + 1] - offsets[i]), int(excess[i])))
        return {"discovery": discoveries, "content": content}, caps

    def _process_batch(self, records, cache, counts):
        for attempt in range(3):
            try:
                pending, caps = self._prepare_batch(records, cache)
                break
            except pa.ArrowException as exc:
                # Conversion moved ahead of publication. Keep the same checkpoint
                # barrier as a failed Parquet write rather than skipping the page.
                raise RouterOutputError("could not build router columns") from exc
            except (OperationalError, InterfaceError) as exc:
                if attempt < 2:
                    self.engine.dispose()
                    time.sleep(0.2 * (2 ** attempt))
                    continue
                # A persistent connection failure must not skip a whole batch.
                if len(records) > 1:
                    raise
                logger.error("route.db_error", extra={"event": "route.db_error", "error": str(exc)})
                counts.errors += 1
                return
            except Exception as exc:
                if len(records) == 1:
                    logger.error("route.domain_error", extra={"event": "route.domain_error", "error": str(exc)})
                    counts.errors += 1
                    return
                # Isolate a bad page before any output from this batch is published.
                mid = len(records) // 2
                self._process_batch(records[:mid], cache, counts)
                self._process_batch(records[mid:], cache, counts)
                return

        # Do not retry a partially published batch.
        self._flush(pending)
        counts.records += len(records)
        counts.links += len(pending["discovery"])
        for domain, url, total, capped in caps:
            counts.capped_links += capped
            counts.capped_pages += 1
            logger.info("route.outlinks_capped", extra={
                "event": "route.outlinks_capped", "url": url, "domain": domain,
                "outlinks": total, "capped": capped, "cap": self.cfg.max_same_domain_outlinks,
            })

    def process_folder(self, folder: Path) -> None:
        logger.info("route.folder_start", extra={"event": "route.folder_start", "folder": str(folder)})
        started = time.monotonic()
        counts = _FolderCounts()
        cache = self._domain_cache_for_folder()

        def records():
            for f in folder.iterdir():
                if not f.is_file() or f.suffix not in (".json", ".jsonl"):
                    continue
                counts.files += 1
                if f.suffix == ".json":
                    yield read_json(f), f.stat().st_size
                else:
                    yield from read_jsonl_with_size(f)

        for pages in self._batches(records()):
            self._process_batch(pages, cache, counts)
        self.parquet_writer.flush()
        if counts.errors:
            self.stats.write(source="router", counters={
                "error_count": counts.errors, "route_error": counts.errors,
            })
        duration = time.monotonic() - started
        logger.info("route.folder_done", extra={
            "event": "route.folder_done", "folder": str(folder), "file_cnt": counts.files,
            "record_cnt": counts.records + counts.errors, "duration_sec": duration,
            "errors": counts.errors, "records": counts.records, "links": counts.links,
            "same_domain_capped_links": counts.capped_links,
            "same_domain_capped_pages": counts.capped_pages, "duration_s": duration,
        })

def load_router_config(path: str, router_id: int) -> RouterConfig:
    raw = load_yaml(path)
    r = require(raw, "router")
    pg = require(raw, "postgres")
    interval_minutes = int(r.get("interval_minutes", 30))
    scan_sleep_minutes = int(r.get("scan_sleep_minutes", interval_minutes))
    if scan_sleep_minutes <= 0:
        raise ValueError("router.scan_sleep_minutes must be positive")

    dsn = str(require(pg, "dsn"))
    with psycopg2.connect(dsn.replace("postgresql+psycopg2://", "postgresql://", 1)) as conn:
        overrides, split_subdomains = load_sharding_config(path, conn)

    return RouterConfig(
        router_id=router_id,
        crawler_dir_template=str(require(r, "crawler_dir_template")),
        ingestor_dir_template=str(require(r, "ingestor_dir_template")),
        progress_template=str(require(r, "progress_template")),
        stats_dir=str(require(r, "stats_dir")),
        interval_minutes=interval_minutes,
        folder_close_grace_minutes=r.get("folder_close_grace_minutes"),
        scan_sleep_minutes=scan_sleep_minutes,
        num_shards=int(require(r, "num_shards")),
        shards_per_ingestor=int(require(r, "shards_per_ingestor")),
        domain_overrides=overrides,
        split_subdomains=split_subdomains,
        postgres_dsn=dsn,
        max_same_domain_outlinks=resolve_same_domain_cap(r, router_id),
        batch_outlinks=r.get("batch_outlinks", RouterConfig.batch_outlinks),
        output_batch_records=int(r.get('output_batch_records', 16384)),
        output_max_buffer_mib=int(r.get('output_max_buffer_mib', 64)),
        output_flush_seconds=float(r.get('output_flush_seconds', 1.0)),
    )


def resolve_same_domain_cap(router_raw: Dict[str, Any], router_id: int, env=None) -> int:
    """Effective same-domain outlink cap for this router (0 = off).

    ROUTER_MAX_SAME_DOMAIN_OUTLINKS overrides router.max_same_domain_outlinks;
    ROUTER_SAME_DOMAIN_CAP_ROUTERS overrides router.same_domain_cap_routers
    (comma-separated ids / YAML list; empty list = all routers). Unset or empty
    env values fall back to YAML, since compose passes unset vars through as
    "". A router outside the list gets 0. Negative or non-integer values raise
    at startup."""
    env = os.environ if env is None else env
    raw_cap = env.get(ENV_MAX_SAME_DOMAIN_OUTLINKS)
    cap = int(raw_cap) if raw_cap not in (None, "") else int(router_raw.get("max_same_domain_outlinks", 0) or 0)
    if cap < 0:
        raise ValueError(f"max_same_domain_outlinks must be >= 0, got {cap}")
    raw_routers = env.get(ENV_SAME_DOMAIN_CAP_ROUTERS)
    if raw_routers not in (None, ""):
        routers = [int(x) for x in raw_routers.split(",") if x.strip()]
    else:
        routers = [int(x) for x in (router_raw.get("same_domain_cap_routers") or [])]
    if routers and router_id not in routers:
        return 0
    return cap
