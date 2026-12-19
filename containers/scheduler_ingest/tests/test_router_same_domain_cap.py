"""Router same-domain outlink cap: past N same-domain links per page, outlinks
stay in the page's own outlinks list but are not routed as discovery records.
Links to other domains are never capped; cap 0 (default) changes nothing."""
from __future__ import annotations

import json
import tempfile
import unittest

import numpy as np
import pyarrow as pa
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from libs.ipc.parquet import ParquetBatchWriter, read_routed_records
from containers.scheduler_ingest.router import service as router_service
from containers.scheduler_ingest.router.service import (
    RouterConfig,
    RouterService,
    resolve_same_domain_cap,
    _discovery_mask,
)
from libs.db.sharding.router import ShardRouter


def same_domain_over_cap(domains, source, cap):
    keep, counts = _discovery_mask(
        pa.array([domain != source for domain in domains]), pa.repeat(0, len(domains)),
        np.array([0, len(domains)]), cap,
    )
    result = [not flag for flag in keep.to_pylist()]
    assert counts.tolist() == [sum(result)]
    return result


class SameDomainOverCapTest(unittest.TestCase):
    def test_zero_cap_is_off(self):
        self.assertEqual(same_domain_over_cap(["a.com"] * 5, "a.com", 0), [False] * 5)

    def test_exactly_cap_keeps_all(self):
        self.assertEqual(same_domain_over_cap(["a.com"] * 3, "a.com", 3), [False] * 3)

    def test_cap_plus_one_drops_last(self):
        self.assertEqual(same_domain_over_cap(["a.com"] * 4, "a.com", 3), [False] * 3 + [True])

    def test_external_never_capped_and_not_counted(self):
        doms = ["a.com", "b.com", "a.com", "c.org", "a.com", "b.com", "a.com"]
        self.assertEqual(
            same_domain_over_cap(doms, "a.com", 2),
            [False, False, False, False, True, False, True],
        )


class ResolveCapTest(unittest.TestCase):
    def test_default_off(self):
        self.assertEqual(resolve_same_domain_cap({}, 4, env={}), 0)

    def test_yaml_value(self):
        self.assertEqual(resolve_same_domain_cap({"max_same_domain_outlinks": 2000}, 4, env={}), 2000)

    def test_env_overrides_yaml_including_kill_switch(self):
        raw = {"max_same_domain_outlinks": 2000}
        self.assertEqual(resolve_same_domain_cap(raw, 4, env={"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "0"}), 0)
        self.assertEqual(resolve_same_domain_cap({}, 4, env={"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "2000"}), 2000)

    def test_uses_process_environment_when_no_override_is_supplied(self):
        with patch.dict("os.environ", {"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "20",
                                       "ROUTER_SAME_DOMAIN_CAP_ROUTERS": ""}):
            self.assertEqual(resolve_same_domain_cap({}, 4), 20)

    def test_canary_router_list(self):
        env = {"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "2000", "ROUTER_SAME_DOMAIN_CAP_ROUTERS": "4,7"}
        self.assertEqual(resolve_same_domain_cap({}, 4, env=env), 2000)
        self.assertEqual(resolve_same_domain_cap({}, 5, env=env), 0)
        yaml_raw = {"max_same_domain_outlinks": 2000, "same_domain_cap_routers": [7]}
        self.assertEqual(resolve_same_domain_cap(yaml_raw, 7, env={}), 2000)
        self.assertEqual(resolve_same_domain_cap(yaml_raw, 4, env={}), 0)

    def test_empty_env_falls_back_to_yaml(self):
        # docker compose passes an unset ${VAR:-} through as "".
        raw = {"max_same_domain_outlinks": 2000, "same_domain_cap_routers": [7]}
        env = {"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "", "ROUTER_SAME_DOMAIN_CAP_ROUTERS": ""}
        self.assertEqual(resolve_same_domain_cap(raw, 7, env=env), 2000)
        self.assertEqual(resolve_same_domain_cap(raw, 4, env=env), 0)

    def test_empty_yaml_router_list_means_all_routers(self):
        raw = {"max_same_domain_outlinks": 2000, "same_domain_cap_routers": []}
        self.assertEqual(resolve_same_domain_cap(raw, 4, env={}), 2000)

    def test_invalid_values_fail_at_startup(self):
        with self.assertRaises(ValueError):
            resolve_same_domain_cap({}, 4, env={"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "-1"})
        with self.assertRaises(ValueError):
            resolve_same_domain_cap({}, 4, env={"ROUTER_MAX_SAME_DOMAIN_OUTLINKS": "abc"})


# --- process_folder end to end, with the DB replaced by fakes ----------------

class _FakeResolver:
    """DomainResolver stand-in: stable fake ids, no SQL."""
    ids: dict = {}

    def __init__(self, session, cache=None):
        pass

    def ensure_and_get(self, domain, shard_id):
        return self.ids.setdefault(domain, len(self.ids) + 1), 0.5

    def batch_ensure_and_get(self, domains, **kw):
        return {d: self.ensure_and_get(d, s) for d, s in domains.items()}


class _FakeSession:
    @contextmanager
    def begin(self):
        yield

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _NullStats:
    def write(self, **kw):
        pass


def _make_service(tmp: Path, cap: int, split_subdomains=frozenset()) -> RouterService:
    cfg = RouterConfig(
        router_id=4,
        crawler_dir_template=str(tmp / "crawler_{id:02d}"),
        ingestor_dir_template=str(tmp / "ingestor_{id:02d}"),
        progress_template=str(tmp / "progress_{id:02d}.json"),
        stats_dir=str(tmp / "stats"),
        interval_minutes=10,
        scan_sleep_minutes=5,
        num_shards=256,
        shards_per_ingestor=16,
        domain_overrides={},
        split_subdomains=set(split_subdomains),
        postgres_dsn="postgresql://unused",
        max_same_domain_outlinks=cap,
    )
    svc = RouterService.__new__(RouterService)
    svc.cfg = cfg
    svc.sharder = ShardRouter(num_shards=256, shards_per_ingestor=16,
                              domain_overrides={}, split_subdomains=set(split_subdomains))
    svc.Session = _FakeSession
    svc.stats = _NullStats()
    svc._domain_cache = {}
    svc._domain_cache_born = 0.0
    svc.parquet_writer = ParquetBatchWriter(cfg.router_id)
    svc._parent_scores = lambda sess, parents: {url: 0.25 for urls in parents.values() for url in urls}
    svc._domain_cache_for_folder = lambda: {}
    return svc


def _route(svc: RouterService, tmp: Path, page: dict):
    """Run process_folder on one crawl record. Returns (content_record, discovery_records)."""
    folder = tmp / "in" / "20261214" / "0100"
    folder.mkdir(parents=True)
    (folder / "0100.jsonl").write_text(json.dumps(page) + "\n")
    with patch.object(router_service, "DomainResolver", _FakeResolver):
        svc.process_folder(folder)
    content, discovery = [], []
    for bucket in sorted(tmp.glob("ingestor_*/*/*")):
        content.extend(read_routed_records(bucket, "content"))
        discovery.extend(read_routed_records(bucket, "discovery"))
    return content, discovery


def _page(url, outlinks):
    return {"url": url, "status": "ok", "fetched_at": "2026-12-14T01:00:00+00:00",
            "content": "<html></html>", "outlinks": [{"url": u, "anchor": "a"} for u in outlinks]}


class ProcessFolderCapTest(unittest.TestCase):
    MIXED = [
        "http://h3x.xsrv.jp/bbs/board.cgi?page=1",
        "https://example.org/a",                     # external
        "http://h3x.xsrv.jp/bbs/board.cgi?page=2",
        "http://other.xsrv.jp/x",                    # same registered domain, other host
        "http://h3x.xsrv.jp/bbs/board.cgi?page=3",
        "https://www.youtube.com/watch?v=abc",       # external
        "http://h3x.xsrv.jp/bbs/board.cgi?page=4",
    ]

    def _run(self, cap, outlinks=None, split=frozenset(), url="http://h3x.xsrv.jp/bbs/board.cgi?page=9"):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            return _route(_make_service(tmp, cap, split), tmp, _page(url, outlinks or self.MIXED))

    def test_cap_off_routes_every_link(self):
        content, disc = self._run(0)
        self.assertEqual(len(disc), len(self.MIXED))
        self.assertEqual(len(content[0]["outlinks"]), len(self.MIXED))

    def test_cap_keeps_first_n_same_domain_and_all_external(self):
        content, disc = self._run(2)
        urls = {r["url"] for r in disc}
        # same registered domain (xsrv.jp): page=1, page=2 kept; other.xsrv.jp is
        # the 3rd same-domain link -> capped; page=3, page=4 capped.
        self.assertEqual(urls, {
            "http://h3x.xsrv.jp/bbs/board.cgi?page=1",
            "http://h3x.xsrv.jp/bbs/board.cgi?page=2",
            "https://example.org/a",
            "https://www.youtube.com/watch?v=abc",
        })
        # The page's own outlinks list is unchanged (feature num_links).
        self.assertEqual([o["url"] for o in content[0]["outlinks"]], self.MIXED)
        self.assertTrue(all(o.get("domain_id") for o in content[0]["outlinks"]))

    def test_split_subdomain_is_its_own_domain(self):
        # h3x.xsrv.jp whitelisted as split: other.xsrv.jp is then external.
        content, disc = self._run(2, split={"h3x.xsrv.jp"})
        urls = {r["url"] for r in disc}
        self.assertIn("http://other.xsrv.jp/x", urls)
        self.assertNotIn("http://h3x.xsrv.jp/bbs/board.cgi?page=3", urls)

    def test_h3x_shaped_page(self):
        """Shape of the 12/13-14 h3x.xsrv.jp page that drove ingestor 4 lag:
        ~46.9k page=N links plus a few nav links, all same-domain."""
        base = "http://h3x.xsrv.jp/naoni/bbs/board.cgi"
        nav = [base, base + "?mode=howto", base + "?mode=search", "http://h3x.xsrv.jp/naoni/index.html"]
        pages = [f"{base}?mode=edit&page={i}" for i in range(46_895)]
        ext = ["https://example.com/ref"]
        outlinks = nav + pages + ext
        content, disc = self._run(2000, outlinks, url=f"{base}?mode=edit&page=5221")
        same = [r for r in disc if "xsrv.jp" in r["url"]]
        self.assertEqual(len(same), 2000)
        self.assertEqual([r["url"] for r in same], outlinks[:2000])  # page order kept
        self.assertIn("https://example.com/ref", {r["url"] for r in disc})
        self.assertEqual(len(content[0]["outlinks"]), len(outlinks))
        self.assertEqual(Counter(r["discovered_from"] for r in disc),
                         Counter({f"{base}?mode=edit&page=5221": 2001}))


if __name__ == "__main__":
    unittest.main()


class StartupLogTest(unittest.TestCase):
    def test_init_logs_cap_state(self):
        for cap, enabled in ((0, False), (2000, True)):
            with tempfile.TemporaryDirectory() as d, self.assertLogs("router", "INFO") as logs:
                svc_cfg = _make_service(Path(d), cap).cfg
                RouterService(svc_cfg).engine.dispose()
            recs = [r for r in logs.records if getattr(r, "event", None) == "route.outlink_cap_config"]
            self.assertEqual(len(recs), 1)
            self.assertEqual(recs[0].same_domain_cap_enabled, enabled)
            self.assertEqual(recs[0].max_same_domain_outlinks, cap)
