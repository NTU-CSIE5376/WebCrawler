"""Frontier GC freeze rule: recent fetch success rate (default) vs the old yield rule.

Unit tests use a fake Session. The DB test is opt-in (GC_TEST_DSN) and runs in a
private, disposable schema.
"""
import logging
import os
import unittest
import uuid

import pytest

from containers.scheduler_control.gc import main as gc_main
from containers.scheduler_control.gc import service

CAP = 1_000_000


def cfg(**kw):
    base = dict(total_shards=1, frontier_cap=CAP, yield_floor=0.01, sample_percent=0.5,
                stale_pending_days=60, frozen_pending_days=7, batch_size=5000,
                run_hour_utc=4, run_minute_utc=0, check_interval_sec=3600, catch_up_on_start=True)
    base.update(kw)
    return service.FrontierGCConfig(**base)


def gc(**kw):
    return service.FrontierGCService(cfg(**kw), Session=None)


# Prod numbers (domain_stats_daily, last 7 days, read-only on 2026-12-04).
@pytest.mark.parametrize("name,pending,ok,fail,frozen,want", [
    # healthy domains with a big frontier that the old rule froze
    ("komoot.com", 36_168_739, 47_012, 89, True, (False, "healthy")),
    ("mapy.com", 2_000_000, 116_475, 8, True, (False, "healthy")),
    ("ublink.org", 2_000_000, 65_888, 2_509, True, (False, "healthy")),
    # blocked domains stay frozen / get frozen
    ("x.com", 2_000_000, 0, 237_521, True, (True, "low_success")),
    ("www.songkick.com", 2_000_000, 156, 191_969, False, (True, "low_success")),
    ("spglobal.com", 1_418_362, 390, 9_971, True, (True, "low_success")),
    # between the floors: keep the current state either way
    ("japan.travel", 2_000_000, 41_994, 24_098, True, (True, "hysteresis")),
    ("japan.travel unfrozen", 2_000_000, 41_994, 24_098, False, (False, "hysteresis")),
    # fewer than min_attempts fetches in the window: a frozen domain is unfrozen
    # (too quiet to cost anything), an unfrozen one is not frozen
    ("allmusic.com", 2_000_000, 0, 0, True, (False, "low_activity")),
    ("quiet unfrozen", 2_000_000, 0, 150, False, (False, "insufficient_attempts")),
    # a frontier drained by frozen eviction is not a reason to unfreeze (scmp.com-like, 12/11)
    ("drained", CAP, 0, 5_000, True, (True, "low_success")),
    ("drained quiet", 243_202, 0, 0, True, (False, "low_activity")),
    ("drained healthy", 26_469, 27_826, 2_000, True, (False, "healthy")),
    # an unfrozen domain under the cap is never frozen, whatever its success
    ("small unfrozen", CAP, 0, 5_000, False, (False, "pending_under_cap")),
])
def test_freeze_decision_on_prod_numbers(name, pending, ok, fail, frozen, want):
    assert gc().freeze_decision(pending, ok, fail, frozen) == want


@pytest.mark.parametrize("ok,fail,frozen,want", [
    (100, 100, False, (False, "hysteresis")),   # exactly 0.5: not below the freeze floor
    (99, 101, False, (True, "low_success")),
    (150, 50, True, (False, "healthy")),        # exactly 0.75 unfreezes
    (149, 51, True, (True, "hysteresis")),
    (0, 200, False, (True, "low_success")),     # exactly min_attempts is judged
    (0, 199, False, (False, "insufficient_attempts")),
    (0, 199, True, (False, "low_activity")),     # 199 fetches: too few, frozen -> unfreeze
    (0, 200, True, (True, "low_success")),       # 200: judged, stays frozen
])
def test_freeze_decision_boundaries(ok, fail, frozen, want):
    assert gc().freeze_decision(CAP + 1, ok, fail, frozen) == want


def test_min_attempts_zero_still_needs_one_fetch():
    assert gc(freeze_min_attempts=0).freeze_decision(CAP + 1, 0, 0, False) == (False, "insufficient_attempts")
    assert gc(freeze_min_attempts=0).freeze_decision(CAP + 1, 0, 0, True) == (False, "low_activity")


# Prod gc.unfreeze reason=pending_under_cap events, 12/06-12/11 (Loki).
@pytest.mark.parametrize("pending,ok,fail,want", [
    (534_050, 395, 5_391, (True, "low_success")),      # spglobal.com, re-frozen on 12/10
    (819_790, 5_823, 11_545, (True, "low_success")),   # ny.gov
    (362_449, 34_570, 51_527, (True, "low_success")),  # weebly.com
    (243_202, 1_099, 77_741, (True, "low_success")),   # akindo-sushiro-job.net
    (213_114, 107, 4_024, (True, "low_success")),      # scmp.com
    (795_014, 0, 1_033, (True, "low_success")),        # deezer.com
    (26_469, 27_826, 9_520, (True, "hysteresis")),     # cambridge.org 0.745
    (369_462, 31_890, 10_619, (False, "healthy")),     # 0.75019
    (495_698, 0, 0, (False, "low_activity")),
    (192_423, 0, 43, (False, "low_activity")),
])
def test_prod_pending_under_cap_unfreezes(pending, ok, fail, want):
    assert gc().freeze_decision(pending, ok, fail, True) == want


@pytest.mark.parametrize("pending,ok,fail,frozen,want", [
    (CAP, 0, 5_000, True, (False, "pending_under_cap")),
    (0, 0, 0, True, (False, "pending_under_cap")),
    (CAP + 1, 0, 5_000, True, (True, "low_success")),
])
def test_kill_switch_restores_unfreeze_under_cap(pending, ok, fail, frozen, want):
    assert gc(unfreeze_under_cap=True).freeze_decision(pending, ok, fail, frozen) == want


def test_freeze_evict_cycle_no_longer_unfreezes_a_failing_domain():
    """12/06-12/11 prod cycle: frozen at 1.1M pending, frozen eviction takes it under
    the cap, and the next pass unfroze it (pending_under_cap) although it kept failing."""
    db = FakeDB(candidates={7: 1_129_550}, frozen=set(), stats={7: (390, 9_971)})
    svc = service.FrontierGCService(cfg(), Session=db)
    assert svc._refresh_freeze(0) == {"froze": 1, "unfroze": 0}
    db.frozen = {7}
    for pending, stats in ((534_050, (395, 5_391)), (10, (0, 900))):
        db.candidates, db.stats = {7: pending}, {7: stats}
        assert svc._refresh_freeze(0) == {"froze": 0, "unfroze": 0}
    # once it goes quiet (< 200 fetches in the window) it is let go
    db.candidates, db.stats = {7: 10}, {7: (0, 150)}
    assert svc._refresh_freeze(0) == {"froze": 0, "unfroze": 1}
    assert db.updates == [(7, True), (7, False)]


@pytest.mark.parametrize("kw", [
    {"freeze_success_floor": 0.8, "unfreeze_success_floor": 0.75},
    {"freeze_success_floor": -0.1},
    {"unfreeze_success_floor": 1.5},
    {"freeze_window_days": 0},
    {"freeze_min_attempts": -1},
])
def test_invalid_rule_config_fails_fast(kw):
    with pytest.raises(ValueError):
        gc(**kw)


class Result:
    def __init__(self, rows=(), rowcount=0, scalar=None):
        self._rows, self.rowcount, self._scalar = list(rows), rowcount, scalar

    def fetchall(self):
        return self._rows

    def first(self):
        return self._rows[0] if self._rows else None

    def scalar(self):
        return self._scalar


class FakeDB:
    """candidates: {domain_id: pending}; frozen: set; stats: {domain_id: (ok, fail)};
    legacy: {domain_id: (total, pending, ok)} for the old rule."""

    def __init__(self, candidates, frozen, stats=None, legacy=None):
        self.candidates, self.frozen = candidates, set(frozen)
        self.stats, self.legacy = stats or {}, legacy or {}
        self.executed, self.updates = [], []

    def __call__(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def commit(self):
        pass

    def execute(self, stmt, params=None):
        sql, params = str(stmt), dict(params or {})
        self.executed.append((sql, params))
        if "GROUP BY domain_id" in sql and "HAVING" in sql:
            return Result([(d, p) for d, p in self.candidates.items() if p > params["cap"] / 2.0])
        if "FROM domain_state" in sql and "discovery_frozen = TRUE" in sql:
            return Result([(d,) for d in self.frozen])
        if "FROM domain_stats_daily" in sql:
            return Result([(d, *self.stats[d]) for d in params["ids"] if d in self.stats])
        if sql.startswith("SELECT count(*) FROM url_state_current"):
            return Result(scalar=self.candidates.get(params["d"], 0))
        if "count(*) AS total" in sql:
            from collections import namedtuple
            Row = namedtuple("Row", "total pending ok")
            return Result([Row(*self.legacy[params["d"]])])
        if sql.startswith("UPDATE domain_state"):
            self.updates.append((params["d"], params["f"]))
            return Result(rowcount=1)
        raise AssertionError(sql)


def test_refresh_applies_only_changes_and_logs_them(caplog):
    db = FakeDB(candidates={1: 36_168_739, 2: 2_000_000, 3: 2_000_000, 4: 600_000},
                frozen={1, 4, 5},
                stats={1: (47_012, 89), 2: (0, 237_521), 3: (41_994, 24_098)})
    svc = service.FrontierGCService(cfg(), Session=db)
    with caplog.at_level(logging.INFO, logger="gc"):
        out = svc._refresh_freeze(0)
    # 1 healthy -> unfreeze; 2 blocked -> freeze; 3 hysteresis (not frozen) -> no write.
    # 4 (600k, under cap/2, a candidate only because it is frozen) and 5 (pending 0)
    # have no fetches in the window -> unfreeze (low_activity), not because of the cap.
    assert sorted(db.updates) == [(1, False), (2, True), (4, False), (5, False)]
    assert out == {"froze": 1, "unfroze": 3}
    stats_sql = [(s, p) for s, p in db.executed if "domain_stats_daily" in s]
    assert len(stats_sql) == 1  # one batched read for the whole shard
    sql, params = stats_sql[0]
    assert "event_date > current_date - :days" in sql and params["days"] == 7
    assert sorted(params["ids"]) == [1, 2, 3, 4, 5]
    recs = {r.domain_id: r for r in caplog.records if getattr(r, "event", "") in ("gc.freeze", "gc.unfreeze")}
    assert set(recs) == {1, 2, 4, 5}
    assert recs[1].event == "gc.unfreeze" and recs[1].reason == "healthy" and recs[1].success == pytest.approx(0.99811, abs=1e-5)
    assert recs[2].event == "gc.freeze" and recs[2].reason == "low_success" and recs[2].fetch_fail == 237_521
    assert recs[5].reason == "low_activity" and recs[5].success is None
    assert recs[4].reason == "low_activity"
    assert all(r.applied and not r.dry_run for r in recs.values())


def test_dry_run_logs_decisions_without_writing(caplog):
    db = FakeDB(candidates={1: 36_168_739, 2: 2_000_000}, frozen={1},
                stats={1: (47_012, 89), 2: (0, 237_521)})
    svc = service.FrontierGCService(cfg(freeze_dry_run=True), Session=db)
    with caplog.at_level(logging.INFO, logger="gc"):
        out = svc._refresh_freeze(0)
    assert db.updates == [] and out == {"froze": 0, "unfroze": 0}
    recs = [r for r in caplog.records if getattr(r, "event", "") in ("gc.freeze", "gc.unfreeze")]
    assert {(r.domain_id, r.event) for r in recs} == {(1, "gc.unfreeze"), (2, "gc.freeze")}
    assert all(r.dry_run and not r.applied for r in recs)


def test_kill_switch_restores_the_yield_rule_and_its_false_freeze():
    # Illustrative komoot-like domain: fetches almost all succeed (prod 7-day stats), but
    # only 300k of ~36.5M known URLs were ever fetched, so the old yield is 0.8% < 1%.
    db = FakeDB(candidates={1: 36_168_739}, frozen=set(),
                stats={1: (47_012, 89)}, legacy={1: (36_468_739, 36_168_739, 300_000)})
    svc = service.FrontierGCService(cfg(freeze_by_success_rate=False), Session=db)
    out = svc._refresh_freeze(0)
    assert db.updates == [(1, True)] and out["froze"] == 1
    assert not any("domain_stats_daily" in s for s, _ in db.executed)
    # the new rule leaves it alone
    db2 = FakeDB(candidates={1: 36_168_739}, frozen=set(), stats={1: (47_012, 89)})
    service.FrontierGCService(cfg(), Session=db2)._refresh_freeze(0)
    assert db2.updates == []


def test_no_candidates_skip_the_stats_read():
    db = FakeDB(candidates={}, frozen=set())
    assert service.FrontierGCService(cfg(), Session=db)._refresh_freeze(0) == {"froze": 0, "unfroze": 0}
    assert not any("domain_stats_daily" in s for s, _ in db.executed)


KEYS = ("GC_FREEZE_BY_SUCCESS_RATE", "GC_FREEZE_WINDOW_DAYS", "GC_FREEZE_SUCCESS_FLOOR",
        "GC_UNFREEZE_SUCCESS_FLOOR", "GC_FREEZE_MIN_ATTEMPTS", "GC_FREEZE_DRY_RUN",
        "GC_UNFREEZE_ON_PENDING_UNDER_CAP")


@pytest.mark.parametrize("env,yaml,want", [
    ({}, {}, dict(freeze_by_success_rate=True, freeze_window_days=7, freeze_success_floor=0.5,
                  unfreeze_success_floor=0.75, freeze_min_attempts=200, freeze_dry_run=False,
                  unfreeze_under_cap=False)),
    ({"GC_UNFREEZE_ON_PENDING_UNDER_CAP": "true"}, {}, dict(unfreeze_under_cap=True)),
    ({}, {"unfreeze_under_cap": True}, dict(unfreeze_under_cap=True)),
    ({}, {"freeze_by_success_rate": False, "freeze_window_days": 1, "freeze_dry_run": True},
     dict(freeze_by_success_rate=False, freeze_window_days=1, freeze_dry_run=True)),
    ({"GC_FREEZE_BY_SUCCESS_RATE": "false", "GC_FREEZE_DRY_RUN": "1"}, {},
     dict(freeze_by_success_rate=False, freeze_dry_run=True)),
    ({"GC_FREEZE_SUCCESS_FLOOR": "0.4", "GC_UNFREEZE_SUCCESS_FLOOR": "0.8", "GC_FREEZE_MIN_ATTEMPTS": "50",
      "GC_FREEZE_WINDOW_DAYS": "3"}, {"freeze_success_floor": 0.1},
     dict(freeze_success_floor=0.4, unfreeze_success_floor=0.8, freeze_min_attempts=50, freeze_window_days=3)),
    ({"GC_FREEZE_BY_SUCCESS_RATE": ""}, {"freeze_by_success_rate": False}, dict(freeze_by_success_rate=False)),
])
def test_freeze_config_from_defaults_yaml_and_env(monkeypatch, env, yaml, want):
    for k in KEYS:
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    got = gc_main.freeze_config_from(yaml)
    for k, v in want.items():
        assert got[k] == v, k
    # every key reaches the config dataclass
    assert set(got) <= set(service.FrontierGCConfig.__dataclass_fields__)


@pytest.mark.parametrize("on,event", [(True, "gc.freeze_rule.success_rate"), (False, "gc.freeze_rule.yield")])
def test_startup_log_names_the_rule(caplog, on, event):
    with caplog.at_level(logging.INFO, logger="gc"):
        gc_main.log_freeze_rule(cfg(freeze_by_success_rate=on, freeze_dry_run=True))
    rec = [r for r in caplog.records if getattr(r, "event", "") == event][0]
    assert rec.dry_run is True and rec.window_days == 7 and rec.min_attempts == 200
    assert rec.unfreeze_under_cap is False


@unittest.skipUnless(os.environ.get("GC_TEST_DSN"), "set GC_TEST_DSN")
class FreezeRuleDatabaseTest(unittest.TestCase):
    """One shard with a small frontier_cap; each domain is one case."""

    CAP = 100

    @classmethod
    def setUpClass(cls):
        import psycopg2
        from psycopg2 import sql as psql
        from psycopg2.extras import execute_values
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker

        dsn = os.environ["GC_TEST_DSN"]
        cls.schema = "gc_freeze_test_" + uuid.uuid4().hex[:16]
        cls.admin = psycopg2.connect(dsn)
        cls.admin.autocommit = True
        with cls.admin.cursor() as cur:
            cur.execute(psql.SQL("CREATE SCHEMA {}").format(psql.Identifier(cls.schema)))
            cur.execute(psql.SQL("SET search_path TO {}").format(psql.Identifier(cls.schema)))
            cur.execute("CREATE TABLE domain_state (domain_id BIGINT PRIMARY KEY, shard_id INT, "
                        "discovery_frozen BOOLEAN NOT NULL DEFAULT FALSE)")
            cur.execute("CREATE TABLE domain_stats_daily (domain_id BIGINT, event_date DATE, "
                        "num_fetch_ok INT, num_fetch_fail INT, PRIMARY KEY (domain_id, event_date))")
            cur.execute("CREATE TABLE url_state_current_000 (url TEXT PRIMARY KEY, domain_id BIGINT, "
                        "should_crawl BOOLEAN, last_fetch_ok TIMESTAMPTZ)")
        engine = create_engine(dsn.replace("postgresql://", "postgresql+psycopg2://"),
                               connect_args={"options": f"-c search_path={cls.schema}"}, future=True)
        cls.Session = sessionmaker(bind=engine, future=True)
        cls.execute_values = staticmethod(execute_values)

    @classmethod
    def tearDownClass(cls):
        from psycopg2 import sql as psql
        assert cls.schema.startswith("gc_freeze_test_")
        with cls.admin.cursor() as cur:
            cur.execute(psql.SQL("DROP SCHEMA {} CASCADE").format(psql.Identifier(cls.schema)))
        cls.admin.close()

    # domain_id: (frozen, pending, [(days_ago, ok, fail), ...])
    CASES = {
        1: (True, 150, [(0, 300, 2), (3, 200, 3)]),          # healthy, big frontier -> unfreeze
        2: (False, 150, [(1, 0, 900)]),                       # blocked -> freeze
        3: (True, 150, [(30, 5000, 0)]),                      # only old stats -> quiet -> unfreeze
        4: (False, 150, [(2, 300, 200)]),                     # 0.6 -> keep unfrozen
        5: (True, 10, [(0, 0, 500)]),                         # drained but failing -> stays frozen
        9: (True, 10, [(1, 0, 150)]),                         # drained and quiet -> unfreeze
        6: (True, 150, [(10, 0, 1000), (1, 300, 0)]),         # old failures fall out of the window
        7: (False, 150, [(6, 0, 300)]),                       # day 6 is inside a 7-day window -> freeze
        8: (False, 150, [(7, 0, 300)]),                       # day 7 is outside -> no evidence
    }

    def setUp(self):
        with self.admin.cursor() as cur:
            cur.execute(f"SET search_path TO {self.schema}")
            for t in ("domain_state", "domain_stats_daily", "url_state_current_000"):
                cur.execute(f"DELETE FROM {t}")
            for d, (frozen, pending, stats) in self.CASES.items():
                cur.execute("INSERT INTO domain_state VALUES (%s, 0, %s)", (d, frozen))
                self.execute_values(cur, "INSERT INTO url_state_current_000 VALUES %s",
                                    [(f"https://d{d}.invalid/{i}", d, True, None) for i in range(pending)]
                                    + [(f"https://d{d}.invalid/done/{i}", d, False, "2026-01-01") for i in range(5)])
                for days_ago, ok, fail in stats:
                    cur.execute("INSERT INTO domain_stats_daily VALUES (%s, current_date - %s, %s, %s)",
                                (d, days_ago, ok, fail))

    def frozen(self):
        with self.admin.cursor() as cur:
            cur.execute("SELECT domain_id FROM domain_state WHERE discovery_frozen ORDER BY 1")
            return [r[0] for r in cur.fetchall()]

    def svc(self, **kw):
        return service.FrontierGCService(cfg(frontier_cap=self.CAP, **kw), Session=self.Session)

    def test_success_rate_rule(self):
        out = self.svc()._refresh_freeze(0)
        self.assertEqual(self.frozen(), [2, 5, 7])
        self.assertEqual(out, {"froze": 2, "unfroze": 4})

    def test_dry_run_writes_nothing(self):
        before = self.frozen()
        self.svc(freeze_dry_run=True)._refresh_freeze(0)
        self.assertEqual(self.frozen(), before)

    def test_kill_switch_keeps_the_old_rule(self):
        # old rule: pending > cap and fetched/all < 1% -> every big domain is frozen,
        # including the healthy ones (5 fetched rows of 155)
        self.svc(freeze_by_success_rate=False, yield_floor=0.05)._refresh_freeze(0)
        self.assertEqual(self.frozen(), [1, 2, 3, 4, 6, 7, 8])
