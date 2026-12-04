"""Frontier GC frozen-domain eviction: hash-sliced (default) vs the old ordered query.

Unit tests use a fake Session. The DB test is opt-in (GC_TEST_DSN, YugabyteDB:
yb_hash_code) and runs in a private, disposable schema.
"""
import logging
import os
import unittest
import uuid

import pytest

from containers.scheduler_control.gc import main as gc_main
from containers.scheduler_control.gc import service


def cfg(**kw):
    base = dict(total_shards=1, frontier_cap=1_000_000, yield_floor=0.01, sample_percent=0.5,
                stale_pending_days=60, frozen_pending_days=7, batch_size=3,
                run_hour_utc=4, run_minute_utc=0, check_interval_sec=3600, catch_up_on_start=True)
    base.update(kw)
    return service.FrontierGCConfig(**base)


class Result:
    def __init__(self, rows=(), rowcount=0):
        self._rows, self.rowcount = list(rows), rowcount

    def fetchall(self):
        return self._rows


class FakeDB:
    """Records every statement; `deletes(sql, params)` returns the rowcount of a DELETE."""

    def __init__(self, frozen, deletes):
        self.frozen, self.deletes, self.executed = frozen, deletes, []

    def __call__(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def commit(self):
        pass

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.executed.append((sql, dict(params or {})))
        if "discovery_frozen = TRUE" in sql and "DELETE" not in sql:
            return Result([(d,) for d in self.frozen])
        if "DELETE" in sql:
            return Result(rowcount=self.deletes(sql, params))
        raise AssertionError(sql)


def frozen_deletes(db):
    return [(s, p) for s, p in db.executed if "DELETE" in s and "domain_state" not in s.split("DELETE")[0]
            and "url_score_updated_at IS NULL" not in s]


def stale_deletes(db):
    return [(s, p) for s, p in db.executed if "DELETE" in s and "url_score_updated_at IS NULL" in s]


def test_hash_sliced_walks_every_slice_without_order_by_and_repeats_full_batches():
    def deletes(sql, p):
        if "yb_hash_code" in sql and p["lo"] == 128:
            deletes.left -= 1
            return 3 if deletes.left >= 0 else 1  # two full batches, then a short one
        return 0
    deletes.left = 2
    db = FakeDB(frozen=[11, 12], deletes=deletes)
    svc = service.FrontierGCService(cfg(), Session=db)
    out = svc._evict_shard(0)
    fd = frozen_deletes(db)
    sql, params = fd[0]
    assert "ORDER BY" not in sql
    assert "yb_hash_code(url) >= :lo AND yb_hash_code(url) < :hi" in sql
    assert "domain_id = ANY(:ids)" in sql and "should_crawl = TRUE" in sql
    assert "first_seen < now() - make_interval(days => :days)" in sql
    assert "FOR UPDATE SKIP LOCKED" in sql and "LIMIT :batch" in sql
    assert params["ids"] == [11, 12] and params["days"] == 7 and params["batch"] == 3
    los = [p["lo"] for _, p in fd]
    # 1024 slices of width 64 cover the 16-bit hash space; slice 128 ran 3 times
    assert sorted(set(los)) == list(range(0, 65536, 64))
    assert los.count(128) == 3 and len(los) == 1024 + 2
    assert all(p["hi"] == p["lo"] + 64 for _, p in fd)
    assert out["frozen_evicted"] == 7
    # the stale eviction still runs after the frozen one
    assert len(stale_deletes(db)) == 1


def test_no_frozen_domains_issue_no_frozen_delete():
    db = FakeDB(frozen=[], deletes=lambda s, p: 0)
    out = service.FrontierGCService(cfg(), Session=db)._evict_shard(0)
    assert frozen_deletes(db) == [] and out["frozen_evicted"] == 0
    assert len(stale_deletes(db)) == 1


def test_cap_stops_frozen_eviction_and_logs_it(caplog):
    db = FakeDB(frozen=[11], deletes=lambda s, p: 3 if "yb_hash_code" in s else 0)
    svc = service.FrontierGCService(cfg(frozen_evict_max_rows_per_shard=7), Session=db)
    with caplog.at_level(logging.INFO, logger="gc"):
        out = svc._evict_shard(0)
    assert out["frozen_evicted"] == 9  # whole batches: 3 + 3 + 3 >= 7
    assert len(frozen_deletes(db)) == 3
    rec = [r for r in caplog.records if getattr(r, "event", "") == "gc.frozen_shard_evicted"][0]
    assert rec.capped is True and rec.rows == 9 and rec.domains == 1
    assert len(stale_deletes(db)) == 1


def test_kill_switch_restores_the_ordered_query():
    calls = iter([3, 2, 0])
    db = FakeDB(frozen=[11], deletes=lambda s, p: next(calls) if "discovery_frozen" in s else 0)
    out = service.FrontierGCService(cfg(frozen_evict_hash_sliced=False), Session=db)._evict_shard(0)
    fd = [(s, p) for s, p in db.executed if "DELETE" in s and "discovery_frozen" in s]
    assert len(fd) == 3 and out["frozen_evicted"] == 5
    sql, params = fd[0]
    assert "ORDER BY first_seen" in sql and "yb_hash_code" not in sql
    assert "domain_id IN (SELECT domain_id FROM domain_state WHERE shard_id = :s AND discovery_frozen = TRUE)" in sql
    assert params == {"s": 0, "days": 7, "batch": 3}
    # the ordered path does not list frozen domains separately
    assert not any("ORDER BY domain_id" in s for s, _ in db.executed)


def test_kill_switch_also_honours_the_cap():
    db = FakeDB(frozen=[11], deletes=lambda s, p: 3 if "discovery_frozen" in s else 0)
    out = service.FrontierGCService(
        cfg(frozen_evict_hash_sliced=False, frozen_evict_max_rows_per_shard=5), Session=db)._evict_shard(0)
    assert out["frozen_evicted"] == 6


@pytest.mark.parametrize("env,yaml,want", [
    ({}, {}, (True, 0)),
    ({}, {"frozen_evict_hash_sliced": False, "frozen_evict_max_rows_per_shard": 200000}, (False, 200000)),
    ({"GC_FROZEN_EVICT_HASH_SLICED": "false"}, {}, (False, 0)),
    ({"GC_FROZEN_EVICT_HASH_SLICED": "0", "GC_FROZEN_EVICT_MAX_ROWS_PER_SHARD": "500000"}, {}, (False, 500000)),
    ({"GC_FROZEN_EVICT_HASH_SLICED": "true"}, {"frozen_evict_hash_sliced": False}, (True, 0)),
    ({"GC_FROZEN_EVICT_HASH_SLICED": ""}, {}, (True, 0)),
])
def test_build_config_defaults_yaml_and_env(monkeypatch, env, yaml, want):
    for k in ("GC_FROZEN_EVICT_HASH_SLICED", "GC_FROZEN_EVICT_MAX_ROWS_PER_SHARD"):
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    c = gc_main.build_config({"total_shards": 256, **yaml})
    assert (c.frozen_evict_hash_sliced, c.frozen_evict_max_rows_per_shard) == want
    # existing keys keep their defaults
    assert (c.batch_size, c.frozen_pending_days, c.stale_pending_days) == (5000, 7, 60)


@pytest.mark.parametrize("sliced,event", [(True, "gc.frozen_evict.hash_sliced"),
                                          (False, "gc.frozen_evict.ordered")])
def test_startup_log_names_the_mode(caplog, sliced, event):
    with caplog.at_level(logging.INFO, logger="gc"):
        gc_main.log_frozen_evict_config(cfg(frozen_evict_hash_sliced=sliced, frozen_evict_max_rows_per_shard=9))
    rec = [r for r in caplog.records if getattr(r, "event", "") == event][0]
    assert rec.max_rows_per_shard == 9


@unittest.skipUnless(os.environ.get("GC_TEST_DSN"), "set GC_TEST_DSN (YugabyteDB)")
class FrozenEvictDatabaseTest(unittest.TestCase):
    """Builds a shard where one frozen domain has many old rows, and checks that the
    old ordered query needs a sort that hits temp_file_limit while the hash-sliced
    eviction deletes exactly the eligible rows."""

    N_FROZEN_OLD = 20000

    @classmethod
    def setUpClass(cls):
        import psycopg2
        from psycopg2 import sql as psql
        from psycopg2.extras import execute_values
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker

        cls.dsn = os.environ["GC_TEST_DSN"]
        cls.schema = "gc_frozen_test_" + uuid.uuid4().hex[:16]
        cls.admin = psycopg2.connect(cls.dsn)
        cls.admin.autocommit = True
        with cls.admin.cursor() as cur:
            cur.execute(psql.SQL("CREATE SCHEMA {}").format(psql.Identifier(cls.schema)))
            cur.execute(psql.SQL("SET search_path TO {}").format(psql.Identifier(cls.schema)))
            cur.execute("CREATE TABLE domain_state (domain_id BIGINT PRIMARY KEY, shard_id INT, "
                        "discovery_frozen BOOLEAN NOT NULL DEFAULT FALSE)")
            cur.execute("CREATE TABLE url_state_current_000 (url TEXT PRIMARY KEY, domain_id BIGINT, "
                        "should_crawl BOOLEAN, first_seen TIMESTAMPTZ, url_score_updated_at TIMESTAMPTZ, "
                        "pad TEXT)")
            cur.execute("INSERT INTO domain_state VALUES (1, 0, TRUE), (2, 0, FALSE), (3, 0, TRUE)")
            pad = "x" * 200
            rows = [(f"https://frozen.invalid/{i:06d}", 1, True, "2026-01-01", "2026-01-02", pad)
                    for i in range(cls.N_FROZEN_OLD)]
            rows += [(f"https://frozen.invalid/young/{i}", 1, True, "now()", "2026-01-02", pad) for i in range(50)]
            rows += [(f"https://frozen.invalid/fetched/{i}", 1, False, "2026-01-01", "2026-01-02", pad)
                     for i in range(50)]
            rows += [(f"https://healthy.invalid/{i}", 2, True, "2026-01-01", "2026-01-02", pad) for i in range(300)]
            rows += [(f"https://frozen2.invalid/{i}", 3, True, "2026-01-01", "2026-01-02", pad) for i in range(70)]
            execute_values(cur, "INSERT INTO url_state_current_000 VALUES %s", rows, page_size=2000)
        url = cls.dsn if "://" in cls.dsn else None
        engine = create_engine(url.replace("postgresql://", "postgresql+psycopg2://"),
                               connect_args={"options": f"-c search_path={cls.schema}"}, future=True)
        cls.Session = sessionmaker(bind=engine, future=True)

    @classmethod
    def tearDownClass(cls):
        from psycopg2 import sql as psql
        assert cls.schema.startswith("gc_frozen_test_")
        with cls.admin.cursor() as cur:
            cur.execute(psql.SQL("DROP SCHEMA {} CASCADE").format(psql.Identifier(cls.schema)))
        cls.admin.close()

    def count(self, where):
        from sqlalchemy import text
        with self.Session() as s:
            return s.execute(text(f"SELECT count(*) FROM url_state_current_000 WHERE {where}")).scalar()

    def test_1_old_ordered_query_hits_temp_file_limit(self):
        from sqlalchemy import exc, text
        with self.Session() as s:
            s.execute(text("SET work_mem = '64kB'"))
            s.execute(text("SET temp_file_limit = '256kB'"))
            with self.assertRaises(exc.OperationalError) as e:
                s.execute(text("""
                    SELECT url FROM url_state_current_000
                    WHERE domain_id IN (SELECT domain_id FROM domain_state
                                        WHERE shard_id = 0 AND discovery_frozen = TRUE)
                      AND should_crawl = TRUE AND first_seen < now() - make_interval(days => 7)
                    ORDER BY first_seen LIMIT 5000 FOR UPDATE SKIP LOCKED""")).fetchall()
            self.assertIn("temp_file_limit", str(e.exception))
            s.rollback()

    def test_2_hash_sliced_evicts_exactly_the_eligible_rows_under_the_same_limit(self):
        from sqlalchemy import event
        engine = self.Session.kw["bind"]

        def limits(dbapi_conn, record):
            with dbapi_conn.cursor() as cur:
                cur.execute("SET work_mem = '64kB'")
                cur.execute("SET temp_file_limit = '256kB'")
        event.listen(engine, "connect", limits)
        engine.dispose()
        try:
            svc = service.FrontierGCService(cfg(batch_size=1000, frozen_evict_max_rows_per_shard=4000),
                                            Session=self.Session)
            first = svc._evict_frozen_hash_sliced(0)
            self.assertGreaterEqual(first, 4000)
            self.assertLess(first, 5000)  # capped at whole batches
            rest = service.FrontierGCService(cfg(batch_size=1000), Session=self.Session)._evict_frozen_hash_sliced(0)
            self.assertEqual(first + rest, self.N_FROZEN_OLD + 70)
        finally:
            event.remove(engine, "connect", limits)
            engine.dispose()
        self.assertEqual(self.count("domain_id = 1 AND url LIKE 'https://frozen.invalid/0%'"), 0)
        self.assertEqual(self.count("domain_id = 3"), 0)
        self.assertEqual(self.count("url LIKE 'https://frozen.invalid/young/%'"), 50)
        self.assertEqual(self.count("url LIKE 'https://frozen.invalid/fetched/%'"), 50)
        self.assertEqual(self.count("domain_id = 2"), 300)
