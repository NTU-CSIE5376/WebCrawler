from __future__ import annotations

import json
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path

import pyarrow as pa
import pytest
import yaml
from sqlalchemy import create_engine, event, text

from containers.scheduler_ingest.router import service as router_service
from containers.scheduler_ingest.router.service import RouterConfig, RouterService
from libs.ipc.parquet import read_routed_records

NUM_SHARDS = 4


class _Stats:
    def write(self, **kwargs):
        self.last = kwargs


@pytest.fixture
def router(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'crawler.db'}")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE domain_state (
                domain_id INTEGER PRIMARY KEY,
                domain TEXT UNIQUE NOT NULL,
                shard_id INTEGER NOT NULL,
                domain_score FLOAT DEFAULT 0
            )
        """))
        for shard in range(NUM_SHARDS):
            conn.execute(text(
                f"CREATE TABLE url_state_current_{shard:03d} (url TEXT PRIMARY KEY, url_score FLOAT)"
            ))
        conn.execute(text("INSERT INTO domain_state VALUES (1, 'known.example', 0, 0.7)"))
    statements = []

    @event.listens_for(engine, "before_cursor_execute")
    def record_sql(conn, cursor, statement, parameters, context, executemany):
        statements.append(" ".join(statement.split()))

    cfg = RouterConfig(
        router_id=3,
        crawler_dir_template=str(tmp_path / "crawler_{id:02d}"),
        ingestor_dir_template=str(tmp_path / "ingestor_{id:02d}"),
        progress_template=str(tmp_path / "progress_{id:02d}.json"),
        stats_dir=str(tmp_path / "stats"),
        interval_minutes=10,
        scan_sleep_minutes=5,
        num_shards=NUM_SHARDS,
        shards_per_ingestor=2,
        domain_overrides={},
        split_subdomains=set(),
        postgres_dsn="unused",
    )
    monkeypatch.setattr(router_service, "create_engine", lambda *args, **kwargs: engine)
    svc = RouterService(cfg)
    svc.stats = _Stats()
    yield svc, statements, tmp_path
    engine.dispose()


def _crawl_folder(tmp_path, name, records):
    folder = tmp_path / "in" / name
    folder.mkdir(parents=True)
    (folder / "part.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records))
    return folder


def _record(url, links):
    return {
        "url": url, "status": "ok", "fetched_at": "2026-11-05T00:00:00+00:00",
        "content": "<html></html>",
        "outlinks": [{"url": u, "anchor": "a"} for u in links],
    }


def _output_lines(tmp_path):
    lines = []
    for folder in sorted(tmp_path.glob('ingestor_*/*/*')):
        for kind in ('discovery','content'):
            lines.extend(read_routed_records(folder, kind))
    return lines


def _domain_sql(statements):
    return [s for s in statements if "domain_state" in s]


def test_outlinks_resolve_domains_in_one_batch_and_publish_batched_files(router, monkeypatch):
    svc, statements, tmp_path = router
    links = [
        "https://known.example/a", "https://new-one.example/b",
        "https://new-two.example/c", "https://new-one.example/d",
    ]
    folder = _crawl_folder(tmp_path, "f1", [_record("https://known.example/", links)])

    svc.process_folder(folder)

    out = _output_lines(tmp_path)
    new_links = [r for r in out if r["status"] == "new"]
    results = [r for r in out if r["status"] == "ok"]
    assert sorted(r["url"] for r in new_links) == sorted(links)
    assert len(results) == 1
    assert results[0]["outlinks"] and len(results[0]["outlinks"]) == 4
    ids = {r["url"].split("/")[2]: r["domain_id"] for r in new_links}
    assert ids["known.example"] == 1
    assert len(set(ids.values())) == 3
    # One closed output file for each destination/stream, not each outlink.
    files = list(tmp_path.glob('ingestor_*/*/*/*.parquet'))
    assert len(files) <= 3
    assert not list(tmp_path.glob('ingestor_*/*/*/*.tmp'))
    # A single domain lookup covers both sources and outlinks.
    domain_sql = _domain_sql(statements)
    assert len(domain_sql) == 3
    assert sum(s.startswith("INSERT") for s in domain_sql) == 1


def test_domain_cache_survives_across_folders(router):
    svc, statements, tmp_path = router
    links = ["https://known.example/a", "https://other.example/b"]
    svc.process_folder(_crawl_folder(tmp_path, "f1", [_record("https://known.example/", links)]))
    statements.clear()
    svc.process_folder(_crawl_folder(tmp_path, "f2", [_record("https://known.example/x", links)]))
    assert _domain_sql(statements) == []


def test_domain_cache_expires(router, monkeypatch):
    svc, statements, tmp_path = router
    links = ["https://known.example/a"]
    svc.process_folder(_crawl_folder(tmp_path, "f1", [_record("https://known.example/", links)]))
    statements.clear()
    born = svc._domain_cache_born
    monkeypatch.setattr(
        router_service.time, "monotonic",
        lambda: born + router_service.DOMAIN_CACHE_TTL_SEC + 1,
    )
    svc.process_folder(_crawl_folder(tmp_path, "f2", [_record("https://known.example/x", links)]))
    assert len(_domain_sql(statements)) == 1


def test_failed_record_writes_nothing(router, monkeypatch):
    svc, _, tmp_path = router

    def boom(*args, **kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr(svc, "_parent_scores", boom)
    svc.process_folder(_crawl_folder(
        tmp_path, "f1", [_record("https://known.example/", ["https://known.example/a"])],
    ))
    assert _output_lines(tmp_path) == []


def test_folder_done_reports_records_links_and_duration(router, caplog):
    svc, _, tmp_path = router
    folder = _crawl_folder(tmp_path, "f1", [
        _record("https://known.example/", ["https://known.example/a", "https://b.example/"]),
        _record("https://known.example/2", ["https://known.example/c"]),
    ])
    with caplog.at_level("INFO", logger="router"):
        svc.process_folder(folder)
    (done,) = [r for r in caplog.records if getattr(r, "event", None) == "route.folder_done"]
    assert (done.records, done.links, done.errors) == (2, 3, 0)
    assert done.duration_s >= 0


def test_parent_scores_are_batched_and_propagated_to_outlinks(router):
    svc, statements, root = router
    records = [_record(f"https://known.example/page{i}", [
        "https://known.example/a", "https://new.example/b",
    ]) for i in range(300)]
    shard = svc.sharder.domain_to_shard("known.example")
    scores = {record["url"]: i / 1000 for i, record in enumerate(records)}
    with svc.engine.begin() as conn:
        conn.execute(text(
            f"INSERT INTO url_state_current_{shard:03d} (url,url_score) VALUES (:url,:score)"
        ), [{"url": url, "score": score} for url, score in scores.items()])
    statements.clear()
    svc.process_folder(_crawl_folder(root, "sample", records))
    new_links = [row for row in _output_lines(root) if row["status"] == "new"]
    assert len(new_links) == 600
    assert all(row["parent_page_score"] == scores[row["discovered_from"]] for row in new_links)
    assert sum(s.startswith("SELECT url, url_score FROM") for s in statements) == 1

def test_missing_parent_scores_return_none_and_records_without_links_skip_lookup(router):
    svc, statements, root = router
    records = [_record("https://known.example/no-links", []),
               _record("https://known.example/missing", ["https://known.example/a"])]
    svc.process_folder(_crawl_folder(root, "missing", records))
    assert sum(s.startswith("SELECT url, url_score FROM") for s in statements) == 1
    output = _output_lines(root)
    assert len([row for row in output if row["status"] == "ok"]) == 2
    (link,) = [row for row in output if row["status"] == "new"]
    assert link["parent_page_score"] is None

def test_session_failure_does_not_skip_later_records_or_write_failed_record(router, monkeypatch):
    svc, statements, root = router
    svc.cfg = replace(svc.cfg, batch_outlinks=1)
    factory = svc.Session
    calls = 0

    def sessions():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("session unavailable")
        return factory()

    monkeypatch.setattr(svc, "Session", sessions)
    records = [_record("https://known.example/failed", ["https://known.example/skipped"]),
               _record("https://known.example/next", ["https://known.example/kept"])]
    svc.process_folder(_crawl_folder(root, "failure", records))
    output = _output_lines(root)
    assert [row["url"] for row in output if row["status"] == "ok"] == [records[1]["url"]]
    assert [row["url"] for row in output if row["status"] == "new"] == ["https://known.example/kept"]
    assert sum(s.startswith("SELECT url, url_score FROM") for s in statements) == 1

def test_parent_score_refreshes_at_next_record_in_same_folder(router, monkeypatch):
    svc, _, root = router
    record = _record("https://known.example/", ["https://known.example/a"])
    shard = svc.sharder.domain_to_shard("known.example")
    with svc.engine.begin() as conn:
        conn.execute(text(f"INSERT INTO url_state_current_{shard:03d} VALUES (:url,0.1)"),
                     {"url": record["url"]})
    lookup = svc._parent_scores
    seen = []

    def read_then_update(sess, parents):
        score = lookup(sess, parents)
        seen.append(score[record["url"]])
        if len(seen) == 1:
            sess.execute(text(f"UPDATE url_state_current_{shard:03d} SET url_score=0.9"))
        return score

    monkeypatch.setattr(svc, "_parent_scores", read_then_update)
    svc.process_folder(_crawl_folder(root, "changing-score", [record, record]))
    assert seen == [0.1, 0.9]
    assert [row["parent_page_score"] for row in _output_lines(root)
            if row["status"] == "new"] == [0.1, 0.9]

def test_direct_routing_preserves_overrides_split_hosts_and_instance_configuration(router):
    svc, _, _ = router
    cfg = replace(svc.cfg, domain_overrides={"example.com": 2},
                  split_subdomains={"en.wikipedia.org"})
    other = RouterService(cfg)
    hosts = ("example.com", "www.example.com", "en.wikipedia.org", "127.0.0.1")
    try:
        for instance in (svc, other):
            links = [{"url": f"https://{host}/", "anchor": host} for host in hosts]
            page = _record("https://known.example/page", [])
            page["outlinks"] = links + [{"anchor": "missing URL"}]
            batches, _ = instance._prepare_batch([page], {})
            discovery = batches["discovery"]
            assert discovery["url"].to_pylist() == [link["url"] for link in links]
            assert discovery["shard_id"].to_pylist() == [instance.sharder.route(host)[1] for host in hosts]
        assert discovery["shard_id"].to_pylist()[:3] == [2, 2, 1]
    finally:
        other.engine.dispose()

def test_batched_reads_use_each_records_shard_and_keep_output_order(router):
    svc, statements, root = router
    hosts = ["known.example"]
    for i in range(20):
        host = f"other{i}.example"
        if svc.sharder.domain_to_shard(host) != svc.sharder.domain_to_shard(hosts[0]):
            hosts.append(host)
            break
    assert len(hosts) == 2
    records = [_record(f"https://{host}/", ["https://known.example/a"]) for host in hosts]
    expected = {}
    with svc.engine.begin() as conn:
        for i, record in enumerate(records):
            sid = svc.sharder.domain_to_shard(hosts[i])
            expected[record["url"]] = (sid, 0.2 + i / 10)
            conn.execute(text(f"INSERT INTO url_state_current_{sid:03d} VALUES (:url,:score)"),
                         {"url": record["url"], "score": expected[record["url"]][1]})
    statements.clear()
    svc.process_folder(_crawl_folder(root, "different-shards", records))
    output = _output_lines(root)
    links = [row for row in output if row["status"] == "new"]
    assert [row["discovered_from"] for row in links] == [record["url"] for record in records]
    assert [row["parent_page_score"] for row in links] == [expected[record["url"]][1] for record in records]
    queries = [s for s in statements if s.startswith("SELECT url, url_score FROM")]
    assert len(queries) == 2
    assert all(f"url_state_current_{expected[record['url']][0]:03d}" in query
               for record, query in zip(records, queries))

def test_folder_log_counts_input_records_and_duration(router, caplog):
    svc, _, root = router
    with caplog.at_level("INFO", logger="router"):
        svc.process_folder(_crawl_folder(root, "metrics", [
            _record("https://known.example/", ["https://known.example/a"]),
            _record("https://known.example/empty", []),
        ]))
    done, = [record for record in caplog.records if record.msg == "route.folder_done"]
    assert done.record_cnt == 2
    assert done.file_cnt == 1
    assert done.errors == 0
    assert done.duration_sec >= 0


def test_folder_metrics_separate_input_attempts_from_flushed_results(router, monkeypatch, caplog):
    svc, _, root = router
    lookup = svc._parent_scores

    def reject_one_record(session, parents):
        if any(url.endswith("/rejected") for urls in parents.values() for url in urls):
            raise RuntimeError('record rejected before output')
        return lookup(session, parents)

    monkeypatch.setattr(svc, '_parent_scores', reject_one_record)
    folder = _crawl_folder(root, 'mixed-outcomes', [
        _record('https://known.example/first', [
            'https://known.example/a', 'https://known.example/b',
        ]),
        _record('https://known.example/rejected', ['https://known.example/skipped']),
        _record('https://known.example/last', ['https://known.example/c']),
    ])
    with caplog.at_level('INFO', logger='router'):
        svc.process_folder(folder)
    done, = [rec for rec in caplog.records if getattr(rec, 'event', None) == 'route.folder_done']
    assert (done.record_cnt, done.records, done.links, done.errors) == (3, 2, 3, 1)
    assert len([rec for rec in _output_lines(root) if rec['status'] == 'ok']) == 2


def test_folder_duration_log_names_share_one_measurement(router, monkeypatch, caplog):
    svc, _, root = router
    tick = svc._domain_cache_born

    def monotonic():
        nonlocal tick
        tick += 0.125
        return tick

    monkeypatch.setattr(router_service.time, 'monotonic', monotonic)
    with caplog.at_level('INFO', logger='router'):
        svc.process_folder(_crawl_folder(root, 'duration-alias', []))
    done, = [rec for rec in caplog.records if getattr(rec, 'event', None) == 'route.folder_done']
    assert done.duration_sec > 0
    assert done.duration_s == done.duration_sec


def test_input_budget_counts_linkless_pages_and_keeps_large_pages_whole(router):
    svc, _, _ = router
    with pytest.raises(ValueError, match="batch_outlinks"):
        replace(svc.cfg, batch_outlinks=0)
    svc.cfg = replace(svc.cfg, batch_outlinks=3, output_max_buffer_mib=1)
    pages = [_record(f"https://known.example/{i}", ["https://known.example/a"] * n)
             for i, n in enumerate([2, 0, 1, 5, 0, 0, 0, 0])]
    sizes = [100, 100, 100, 100, 1024**2, 100, 100, 100]
    batches = list(svc._batches(zip(pages, sizes)))
    assert batches == [pages[:2], pages[2:3], pages[3:4], pages[4:5], pages[5:]]


def test_cross_file_batches_publish_once_per_destination_and_kind(router, monkeypatch):
    svc, _, root = router
    svc.cfg = replace(svc.cfg, batch_outlinks=3)
    pages = [_record(f"https://known.example/{i}", ["https://known.example/a"]) for i in range(4)]
    folder = _crawl_folder(root, "two-files", pages[:2])
    (folder / "other.jsonl").write_text("".join(json.dumps(r) + "\n" for r in pages[2:]))
    sizes = []
    append = svc.parquet_writer.append_batch

    def capture(path, kind, batch):
        sizes.append((kind, batch.num_rows))
        return append(path, kind, batch)

    monkeypatch.setattr(svc.parquet_writer, "append_batch", capture)
    svc.process_folder(folder)
    assert sorted(sizes) == [("content", 1), ("content", 3), ("discovery", 1), ("discovery", 3)]
    assert len(_output_lines(root)) == 8


def test_retry_does_not_cache_rolled_back_domains_or_duplicate_output(router, monkeypatch):
    svc, statements, root = router
    lookup = svc._parent_scores
    attempts = 0

    def fail_once(sess, parents):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise router_service.OperationalError("lookup", {}, RuntimeError("disconnect"))
        return lookup(sess, parents)

    monkeypatch.setattr(svc, "_parent_scores", fail_once)
    pages = [_record(f"https://known.example/{i}", ["https://new.example/a"]) for i in range(3)]
    svc.process_folder(_crawl_folder(root, "retry", pages))
    assert attempts == 2
    assert sum(s.startswith("INSERT INTO domain_state") for s in statements) == 2
    assert len(_output_lines(root)) == 6
    with svc.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM domain_state WHERE domain='new.example'")).scalar() == 1


def test_output_failure_is_not_replayed_as_single_pages(router, monkeypatch):
    svc, _, root = router
    calls = []

    def fail(*args):
        calls.append(1)
        raise OSError("full disk")

    monkeypatch.setattr(svc.parquet_writer, "append_batch", fail)
    pages = [_record(f"https://known.example/{i}", []) for i in range(3)]
    with pytest.raises(router_service.RouterOutputError):
        svc.process_folder(_crawl_folder(root, "failure", pages))
    assert len(calls) == 1

def test_router_batch_outlinks_yaml(tmp_path, monkeypatch):
    monkeypatch.setattr(router_service.psycopg2, "connect", lambda _: nullcontext(None))
    monkeypatch.setattr(router_service, "load_sharding_config", lambda *_: ({}, set()))
    default = Path(router_service.__file__).parents[1] / "config" / "ingest.yaml"
    assert router_service.load_router_config(str(default), 0).batch_outlinks == 32_768

    custom = tmp_path / "config.yml"
    config = yaml.safe_load(default.read_text())
    config["postgres"] = {"dsn": "unused"}
    config["router"]["batch_outlinks"] = 8192
    custom.write_text(yaml.safe_dump(config))
    assert router_service.load_router_config(str(custom), 0).batch_outlinks == 8192

    del config["router"]["batch_outlinks"]
    custom.write_text(yaml.safe_dump(config))
    assert router_service.load_router_config(str(custom), 0).batch_outlinks == 32_768

    for invalid in (0, -1, False, 2.5):
        config["router"]["batch_outlinks"] = invalid
        custom.write_text(yaml.safe_dump(config))
        with pytest.raises(ValueError, match="router.batch_outlinks"):
            router_service.load_router_config(str(custom), 0)


def test_arrow_hostnames_match_python_parser():
    urls = [
        "https://Normal.Example:8080/x", "HTTP://EXAMPLE.com?x=1", "https://example.com.",
        "https://example.com#fragment", "https://a.b.co.uk/", "https://user:pass@EXAMPLE.com:123/",
        "https://[2001:db8::42]:80/x", "https://例子.测试/路", "//other.org/path",
        "https://abc\tdef.org/", "/relative", "", "https://127.0.0.1/",
    ]
    assert router_service._hostnames(pa.array(urls)).to_pylist() == [
        router_service.host_of(url) for url in urls
    ]
    with pytest.raises(ValueError):
        router_service._hostnames(pa.array(["https://[invalid/"]))


def test_arrow_routing_resets_cap_and_preserves_anchors_and_priorities(router):
    svc, _, root = router
    svc.cfg = replace(svc.cfg, max_same_domain_outlinks=1)
    pages = [_record(f"https://known.example/{i}", []) for i in range(4)]
    for i in (1, 3):
        pages[i]["outlinks"] = [
            {"url": "https://known.example/a", "anchor": f"a{i}", "priority": 1.25},
            {"url": "https://other.org/", "anchor": None, "priority": "1.5"},
            {"url": "https://known.example/a", "anchor": "duplicate"},
            {"url": ""},
        ]
    svc.process_folder(_crawl_folder(root, "capped", pages))
    output = _output_lines(root)
    content = [r for r in output if r["status"] == "ok"]
    assert [len(r["outlinks"]) for r in content] == [0, 3, 0, 3]
    assert [r["anchor"] for r in content[1]["outlinks"]] == ["a1", None, "duplicate"]
    same = [r for r in output if r["url"] == "https://known.example/a"]
    assert [r["anchor_text"] for r in same] == ["a1", "a3"]
    assert all(r["url_priority"] == 1.25 and r["source"] == router_service.SOURCE_YOUTUBE_CHANNEL
               and not r["inlink_count_external"] for r in same)
    external = [r for r in output if r["url"] == "https://other.org/"]
    assert len(external) == 2
    assert all(r["url_priority"] is None and r["source"] == router_service.SOURCE_NATURAL
               and r["inlink_count_external"] == 1 for r in external)


def test_arrow_conversion_error_blocks_folder_checkpoint(router):
    svc, _, root = router
    page = _record("https://known.example/", ["https://known.example/a"])
    page["outlinks"][0]["anchor"] = {"malformed": True}
    folder = _crawl_folder(root, "invalid-anchor", [page])
    with pytest.raises(router_service.RouterOutputError):
        svc.process_folder(folder)
    assert not _output_lines(root)
