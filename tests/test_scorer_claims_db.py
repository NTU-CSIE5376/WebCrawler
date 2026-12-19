"""Opt-in PostgreSQL/Yugabyte tests in a private, disposable schema.

Set RANKER_CLAIM_TEST_DSN. No production tables are read or written.
"""
import os
import threading
import time
import unittest
import uuid
from unittest.mock import patch
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from containers.scheduler_control.scorer.service import (
    GoldenDiscoveryRankerConfig, GoldenDiscoveryRankerService,
)


@unittest.skipUnless(os.environ.get("RANKER_CLAIM_TEST_DSN"), "set RANKER_CLAIM_TEST_DSN")
class RankerClaimDatabaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn = os.environ["RANKER_CLAIM_TEST_DSN"]
        cls.schema = "ranker_claim_test_" + uuid.uuid4().hex[:16]
        cls.admin = psycopg2.connect(cls.dsn)
        cls.admin.autocommit = True
        with cls.admin.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema)))
            cls.addClassCleanup(cls._remove_schema)
            cur.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(cls.schema)))
            cur.execute("SET statement_timeout='30s'")
            cur.execute("""CREATE TABLE domain_state (
                domain_id BIGINT PRIMARY KEY, shard_id INT, domain_score DOUBLE PRECISION)""")
            cur.execute("""CREATE TABLE url_state_current_000 (
                url TEXT PRIMARY KEY, domain_id BIGINT, should_crawl BOOLEAN,
                first_seen TIMESTAMPTZ, url_score DOUBLE PRECISION,
                url_score_updated_at TIMESTAMPTZ, inlink_count_approx BIGINT,
                inlink_count_external BIGINT, anchor_text TEXT,
                discovery_source_type SMALLINT NOT NULL DEFAULT 0,
                discovered_from VARCHAR)""")
            # Correctness fixtures do not need a secondary index. Production
            # index use is checked separately with a non-executing EXPLAIN.
            cur.execute("SELECT to_regprocedure('yb_lock_status(oid,uuid)') IS NOT NULL")
            cls.yugabyte = cur.fetchone()[0]
            # YugabyteDB preloads pg_hint_plan; stock PostgreSQL (CI's postgres:16) does not.
            cur.execute("SELECT current_setting('pg_hint_plan.enable_hint', true)")
            cls.pg_hint_plan = cur.fetchone()[0] == "on"

    @classmethod
    def _remove_schema(cls):
        try:
            assert cls.schema.startswith("ranker_claim_test_")
            with cls.admin.cursor() as cur:
                cur.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema)))
        finally:
            cls.admin.close()

    def setUp(self):
        self.connections = []
        self.reset()

    def tearDown(self):
        for conn in self.connections:
            conn.rollback()
            conn.close()

    def reset(self, domains=4, per_domain=12):
        self.per_domain = per_domain
        now = datetime.now(timezone.utc)
        with self.admin.cursor() as cur:
            cur.execute("DELETE FROM url_state_current_000")
            cur.execute("DELETE FROM domain_state")
            execute_values(cur, "INSERT INTO domain_state VALUES %s", [(d, 0, float(domains-d+1)) for d in range(1, domains+1)])
            rows = [(self.url(d,i), d, True, now-timedelta(days=20), .2,
                     now-timedelta(days=10)+timedelta(seconds=i), i+1, i%2, f"anchor-{d}-{i}")
                    for d in range(1, domains+1) for i in range(per_domain)]
            execute_values(cur, "INSERT INTO url_state_current_000 VALUES %s", rows, page_size=1000)

    @staticmethod
    def url(domain, i):
        return f"https://claim-test.invalid/{domain}/{i:05d}"

    def connection(self):
        conn = psycopg2.connect(self.dsn)
        conn.set_session(isolation_level="READ COMMITTED", autocommit=True)
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
            cur.execute("SET statement_timeout='30s'")
        conn.autocommit = False
        self.connections.append(conn)
        return conn

    def ranker(self, batch=3, **kw):
        return GoldenDiscoveryRankerService(GoldenDiscoveryRankerConfig(
            total_shards=1, num_workers=2, worker_id=0, batch_size=batch,
            scan_interval_sec=60, max_batches_per_shard=1,
            domain_priority_steering_enabled=True, **kw), Session=None, scorer=None)

    def claim(self, conn, batch=3, **kw):
        with conn.cursor() as cur:
            return self.ranker(batch, **kw)._claim_steering_batch(cur, 0)

    def legacy_claim(self, conn, batch):
        with conn.cursor() as cur:
            cur.execute("""
                SELECT u.url, u.inlink_count_approx, u.inlink_count_external, u.anchor_text
                FROM domain_state d CROSS JOIN LATERAL (
                    SELECT url,inlink_count_approx,inlink_count_external,anchor_text,url_score_updated_at
                    FROM url_state_current_000 u
                    WHERE u.domain_id=d.domain_id AND u.should_crawl=TRUE
                      AND u.first_seen<NOW()-INTERVAL '3 days'
                      AND (u.url_score_updated_at IS NULL OR u.url_score_updated_at<NOW()-INTERVAL '5 days')
                      AND (url_score IS NULL OR url_score<=1.0)
                    ORDER BY u.url_score_updated_at ASC NULLS FIRST LIMIT %s
                    FOR UPDATE OF u SKIP LOCKED
                ) u WHERE d.shard_id=0 AND d.domain_score>0
                ORDER BY d.domain_score DESC,u.url_score_updated_at ASC NULLS FIRST LIMIT %s
            """, (batch,batch))
            return cur.fetchall()

    def explicit_lock_count(self, conn):
        if not self.yugabyte:
            return None
        with conn.cursor() as cur:
            cur.execute("SELECT yb_backend_xid FROM pg_stat_activity WHERE pid=pg_backend_pid()")
            txn = cur.fetchone()[0]
        with self.admin.cursor() as cur:
            cur.execute("SET yb_locks_txn_locks_per_tablet=20000")
            cur.execute("""SELECT count(DISTINCT(tablet_id,hash_cols,range_cols))
                FROM yb_lock_status('url_state_current_000'::regclass::oid,%s::uuid)
                WHERE locktype='row' AND is_explicit AND granted""", (txn,))
            return cur.fetchone()[0]

    def test_same_priority_and_no_locks_on_discarded_candidates(self):
        a, probe = self.connection(), self.connection()
        old = self.legacy_claim(a,3)
        with probe.cursor() as cur:
            with self.assertRaises(psycopg2.Error) as caught:
                cur.execute("SELECT url FROM url_state_current_000 WHERE url=%s FOR UPDATE NOWAIT", (self.url(2,0),))
        self.assertEqual(caught.exception.pgcode,"55P03")
        probe.rollback(); a.rollback()
        new = self.claim(a)
        # The claim also returns the MGL columns; the legacy query has only the first four.
        self.assertEqual(old,[r[:4] for r in new])
        self.assertEqual([r[0] for r in new],[self.url(1,i) for i in range(3)])
        with probe.cursor() as cur:
            cur.execute("SELECT url FROM url_state_current_000 WHERE url=%s FOR UPDATE NOWAIT", (self.url(2,0),))
            self.assertEqual(cur.fetchone()[0],self.url(2,0))

    def test_workers_return_disjoint_partial_batches_without_refilling(self):
        a,b = self.connection(),self.connection()
        first,second = self.claim(a,1),self.claim(b)
        self.assertEqual([r[0] for r in first],[self.url(1,0)])
        self.assertEqual([r[0] for r in second],[self.url(1,i) for i in range(1,3)])
        self.assertFalse({r[0] for r in first}&{r[0] for r in second})

    def test_fully_locked_candidates_return_empty_and_can_be_revisited(self):
        blocker,worker = self.connection(),self.connection()
        with blocker.cursor() as cur:
            cur.execute("SELECT url FROM url_state_current_000 WHERE url=ANY(%s) FOR UPDATE", ([self.url(1,i) for i in range(6)],))
        self.assertEqual(self.claim(worker),[])
        if self.yugabyte:
            self.assertEqual(self.explicit_lock_count(worker),0)
        blocker.rollback()
        self.assertEqual([r[0] for r in self.claim(worker)],[self.url(1,i) for i in range(3)])

    def test_age_ttl_pending_and_manual_priority_guards(self):
        with self.admin.cursor() as cur:
            cur.execute("UPDATE url_state_current_000 SET first_seen=NOW() WHERE url=%s",(self.url(1,0),))
            cur.execute("UPDATE url_state_current_000 SET url_score_updated_at=NOW() WHERE url=%s",(self.url(1,1),))
            cur.execute("UPDATE url_state_current_000 SET should_crawl=FALSE WHERE url=%s",(self.url(1,2),))
            cur.execute("UPDATE url_state_current_000 SET url_score=3.0 WHERE url=%s",(self.url(1,3),))
            cur.execute("UPDATE domain_state SET domain_score=0 WHERE domain_id=2")
            cur.execute("UPDATE domain_state SET shard_id=1 WHERE domain_id=3")
        rows=self.claim(self.connection(),100)
        expected={self.url(1,i) for i in range(4,12)}|{self.url(4,i) for i in range(12)}
        self.assertEqual({r[0] for r in rows},expected)

    def test_write_once_does_not_rescore_stale_rows(self):
        with self.admin.cursor() as cur:
            cur.execute("UPDATE url_state_current_000 SET url_score_updated_at=NULL WHERE url=%s",(self.url(1,4),))
        self.assertEqual([r[0] for r in self.claim(self.connection(),rescore_ttl_days=0)],[self.url(1,4)])

    def test_rechecks_changes_between_discovery_and_claim(self):
        owner=self
        for update in ("url_score=3.0","should_crawl=FALSE","url_score_updated_at=NOW()","first_seen=NOW()"):
            with self.subTest(update=update):
                self.reset()
                conn=self.connection()
                with conn.cursor() as cursor:
                    class RaceCursor:
                        changed=False
                        def execute(self,query,params):
                            if "FOR UPDATE OF u" in query and not self.changed:
                                with owner.admin.cursor() as cur:
                                    cur.execute("UPDATE url_state_current_000 SET "+update+" WHERE url=%s",(owner.url(1,0),))
                                self.changed=True
                            cursor.execute(query,params)
                        def fetchall(self): return cursor.fetchall()
                    rows=self.ranker()._claim_steering_batch(RaceCursor(),0)
                self.assertEqual([r[0] for r in rows],[self.url(1,i) for i in range(1,3)])
                conn.rollback()

    def test_changes_during_claim_recheck_eligibility_and_release_locks_on_rollback(self):
        owner=self
        conn=self.connection()
        errors=[]
        def update_after_snapshot():
            try:
                time.sleep(.05)
                with owner.admin.cursor() as cur:
                    cur.execute("UPDATE url_state_current_000 SET url_score=3.0 WHERE url=%s",(owner.url(1,0),))
            except Exception as exc:
                errors.append(exc)
        with conn.cursor() as cursor:
            class RaceCursor:
                changed=False
                def execute(self,query,params):
                    if "FOR UPDATE OF u" in query and not self.changed:
                        self.changed=True
                        thread=threading.Thread(target=update_after_snapshot)
                        # Delay the first claim after its statement snapshot.
                        # The scalar subquery runs once, before rows are locked.
                        query=query.replace("u.anchor_text,\n","u.anchor_text || (SELECT pg_sleep(.3))::text,\n",1)
                        assert "pg_sleep" in query, "claim query layout changed; update the delay injection"
                        thread.start()
                        try:
                            cursor.execute(query,params)
                        finally:
                            thread.join()
                    else:
                        cursor.execute(query,params)
                def fetchall(self): return cursor.fetchall()
            rows=self.ranker()._claim_steering_batch(RaceCursor(),0)
        self.assertEqual(errors,[])
        self.assertEqual([r[0] for r in rows],[self.url(1,i) for i in range(1,3)])
        probe=self.connection()
        if self.yugabyte:
            self.assertEqual(self.explicit_lock_count(conn),2)
            with probe.cursor() as cur:
                cur.execute("SELECT url FROM url_state_current_000 WHERE url=%s FOR UPDATE NOWAIT",(self.url(1,0),))
                self.assertEqual(cur.fetchone()[0],self.url(1,0))
        else:
            # PostgreSQL retains the lock on a row that matched its snapshot,
            # even if a concurrent update makes it fail the eligibility recheck.
            # https://www.postgresql.org/docs/16/sql-select.html#SQL-FOR-UPDATE-SHARE
            with probe.cursor() as cur:
                with self.assertRaises(psycopg2.errors.LockNotAvailable):
                    cur.execute("SELECT url FROM url_state_current_000 WHERE url=%s FOR UPDATE NOWAIT",(self.url(1,0),))
        probe.rollback();conn.rollback()
        # Both engines release all candidate locks when the transaction ends.
        with probe.cursor() as cur:
            cur.execute("SELECT url FROM url_state_current_000 WHERE url=ANY(%s) FOR UPDATE NOWAIT",([self.url(1,i) for i in range(3)],))
            self.assertEqual(len(cur.fetchall()),3)

    def test_full_scoring_transaction_updates_only_claimed_rows(self):
        class Scorer:
            def score_many_rows(self,rows):
                assert len(rows)==3 and rows[0]["anchor_text"]=="anchor-1-0"
                return [.4]*len(rows)
        dsn=self.dsn.replace("postgresql://","postgresql+psycopg2://",1)
        engine=create_engine(dsn,connect_args={"options":f"-c search_path={self.schema} -c statement_timeout=30000"})
        try:
            svc=self.ranker();svc.Session=sessionmaker(bind=engine);svc.scorer=Scorer()
            self.assertEqual(svc._score_batch(0),3)
            with self.admin.cursor() as cur:
                cur.execute("SELECT count(*) FROM url_state_current_000 WHERE url_score=.4")
                self.assertEqual(cur.fetchone()[0],3)
        finally:
            engine.dispose()

    def test_partial_scoring_batch_commits_and_releases_its_locks(self):
        owner=self
        scored=[]
        class Scorer:
            def score_many_rows(self,rows):
                scored.append([r["url"] for r in rows])
                return [.4]*len(rows)
        blocker=self.connection()
        with blocker.cursor() as cur:
            cur.execute("SELECT url FROM url_state_current_000 WHERE url=%s FOR UPDATE",(self.url(1,0),))
        engine=create_engine(self.dsn.replace("postgresql://","postgresql+psycopg2://",1),
            connect_args={"options":f"-c search_path={self.schema} -c statement_timeout=30000"})
        try:
            svc=self.ranker();svc.Session=sessionmaker(bind=engine);svc.scorer=Scorer()
            self.assertEqual(svc._score_batch(0),2)
            self.assertEqual(scored,[[owner.url(1,i) for i in (1,2)]])
            with self.admin.cursor() as cur:
                cur.execute("SELECT url FROM url_state_current_000 WHERE url_score=.4 ORDER BY url")
                self.assertEqual([r[0] for r in cur.fetchall()],scored[0])
            probe=self.connection()
            with probe.cursor() as cur:
                cur.execute("SELECT url FROM url_state_current_000 WHERE url=ANY(%s) FOR UPDATE NOWAIT",(scored[0],))
                self.assertEqual(len(cur.fetchall()),2)
            probe.rollback();blocker.rollback()
            self.assertEqual(svc._score_batch(0),3)
            self.assertEqual(scored[1],[owner.url(1,i) for i in (0,3,4)])
        finally:
            engine.dispose()

    def test_statement_timeout_rolls_back_and_releases_claims(self):
        class Scorer:
            def score_many(self,urls): return [.4]*len(urls)
        engine=create_engine(self.dsn.replace("postgresql://","postgresql+psycopg2://",1),
            connect_args={"options":f"-c search_path={self.schema} -c statement_timeout=30000"},
            pool_size=1,max_overflow=0)
        try:
            svc=self.ranker(statement_timeout_sec=1);svc.Session=sessionmaker(bind=engine);svc.scorer=Scorer()
            def stalled_update(cur,*args,**kwargs):
                cur.execute("SHOW statement_timeout")
                self.assertEqual(cur.fetchone()[0],"1s")
                cur.execute("SELECT pg_sleep(2)")
            with patch("containers.scheduler_control.scorer.service.execute_values",stalled_update):
                with self.assertRaises(psycopg2.errors.QueryCanceled):
                    svc._score_batch(0)
            with self.admin.cursor() as cur:
                cur.execute("SELECT count(*) FROM url_state_current_000 WHERE url_score=.4")
                self.assertEqual(cur.fetchone()[0],0)
            with self.connection().cursor() as cur:
                cur.execute("SELECT url FROM url_state_current_000 WHERE url=ANY(%s) FOR UPDATE NOWAIT",([self.url(1,i) for i in range(3)],))
                self.assertEqual(len(cur.fetchall()),3)
            # SET LOCAL must not leak into another transaction on the pooled connection.
            with engine.connect() as conn:
                self.assertEqual(conn.exec_driver_sql("SHOW statement_timeout").scalar(),"30s")
        finally:
            engine.dispose()

    def test_model_failure_rolls_back_and_releases_claims(self):
        class Scorer:
            def score_many(self, urls):
                raise RuntimeError("test model failure")
        dsn=self.dsn.replace("postgresql://","postgresql+psycopg2://",1)
        engine=create_engine(dsn,connect_args={"options":f"-c search_path={self.schema} -c statement_timeout=30000"})
        try:
            svc=self.ranker();svc.Session=sessionmaker(bind=engine);svc.scorer=Scorer()
            with self.assertRaisesRegex(RuntimeError,"test model failure"):
                svc._score_batch(0)
            with self.connection().cursor() as cur:
                cur.execute("SELECT url FROM url_state_current_000 WHERE url=ANY(%s) FOR UPDATE NOWAIT",([self.url(1,i) for i in range(3)],))
                self.assertEqual(len(cur.fetchall()),3)
        finally:
            engine.dispose()

    def test_unscored_single_scan_matches_lateral(self):
        with self.admin.cursor() as cur:
            cur.execute("UPDATE url_state_current_000 SET url_score_updated_at=NULL WHERE url=ANY(%s)",
                        ([self.url(d, i) for d in (1, 2, 4) for i in range(0, 12, 3)],))
            cur.execute("UPDATE url_state_current_000 SET url_score=3.0 WHERE url=%s", (self.url(2, 3),))
            cur.execute("UPDATE url_state_current_000 SET first_seen=NOW() WHERE url=%s", (self.url(4, 0),))
        for batch in (100, 3):
            conn = self.connection()
            lateral = self.claim(conn, batch, rescore_ttl_days=0)
            conn.rollback()  # release the claim's row locks before the second query
            single = self.claim(conn, batch, rescore_ttl_days=0, unscored_query="single_scan")
            conn.rollback()
            hint = self.claim(conn, batch, rescore_ttl_days=0, unscored_query="hint")
            conn.rollback()
            if batch == 100:
                self.assertEqual(sorted(single), sorted(lateral))
                self.assertEqual(sorted(hint), sorted(lateral))
                self.assertEqual(len(single), 10)  # 12 NULL rows - 1 manual priority - 1 too young
            else:
                # The highest-tier domain fills the batch in both queries.
                self.assertEqual({r[0].split("/")[-2] for r in single}, {"1"})
                self.assertEqual({r[0].split("/")[-2] for r in lateral}, {"1"})
                self.assertEqual({r[0].split("/")[-2] for r in hint}, {"1"})

    def test_hint_uses_the_rescore_index_despite_bad_stats(self):
        if not self.pg_hint_plan:
            self.skipTest("pg_hint_plan is not loaded; without it the hint comment has no effect on the plan")
        # Prod's index definitions; the partial unscored index is empty at ANALYZE time and then filled, so its
        # stats say ~0 rows (as on prod, 12/03), which made the planner prefer it in every LATERAL loop.
        with self.admin.cursor() as cur:
            cur.execute("""CREATE INDEX IF NOT EXISTS idx_url_state_current_000_golden_discovery_v1_unscored
                ON url_state_current_000 (first_seen ASC) WHERE should_crawl = true AND url_score_updated_at IS NULL""")
            cur.execute("""CREATE INDEX IF NOT EXISTS idx_url_state_current_000_golden_discovery_v2_rescore
                ON url_state_current_000 (domain_id ASC, url_score_updated_at ASC NULLS FIRST) WHERE should_crawl = true""")
            cur.execute("ANALYZE url_state_current_000")
            cur.execute("UPDATE url_state_current_000 SET url_score_updated_at=NULL")
        captured = []
        class Capture:
            def execute(self, q, p):
                captured.append((q, p))
            def fetchall(self):
                return []
        self.ranker(1000, rescore_ttl_days=0, min_age_days=0, unscored_query="hint")._claim_steering_batch(Capture(), 0)
        q, p = captured[0]
        with self.connection().cursor() as cur:
            cur.execute(q.replace("SELECT x.url", "EXPLAIN (COSTS OFF) SELECT x.url", 1), p)
            plan = "\n".join(r[0] for r in cur.fetchall())
        self.assertIn("idx_url_state_current_000_golden_discovery_v2_rescore", plan)
        self.assertNotIn("golden_discovery_v1_unscored", plan)

    def _zero_tier_fixture(self):
        """Domain 1 (score 4) has 2 NULL rows. Domain 5 (score 0) and domain 6 (no domain_state
        row) have NULL rows plus a scored, a manual-priority and a too-young row each."""
        now = datetime.now(timezone.utc)
        with self.admin.cursor() as cur:
            cur.execute("UPDATE url_state_current_000 SET url_score_updated_at=NULL WHERE url=ANY(%s)",
                        ([self.url(1, 0), self.url(1, 1)],))
            cur.execute("INSERT INTO domain_state VALUES (5, 0, 0.0)")
            rows = []
            for d in (5, 6):
                for i in range(3):   # NULL, eligible; first_seen interleaves the two domains
                    rows.append((self.url(d, i), d, True, now - timedelta(days=30 - 2 * i - (d - 5)),
                                 None, None, 1, 0, ""))
                rows.append((self.url(d, 10), d, True, now - timedelta(days=40), .3, now - timedelta(days=1), 1, 0, ""))
                rows.append((self.url(d, 11), d, True, now - timedelta(days=40), 3.0, None, 1, 0, ""))
                rows.append((self.url(d, 12), d, True, now, None, None, 1, 0, ""))
            execute_values(cur, "INSERT INTO url_state_current_000 VALUES %s", rows)
        zero_order = sorted([(d, i) for d in (5, 6) for i in range(3)], key=lambda k: -(30 - 2 * k[1] - (k[0] - 5)))
        return [self.url(d, i) for d, i in zero_order]

    def _score_next(self, kw):
        """Claim one batch of 100, release the locks, then mark those rows scored."""
        conn = self.connection()
        rows = self.claim(conn, 100, **kw)
        conn.rollback()
        self._score(rows)

    def _score(self, rows):
        with self.admin.cursor() as cur:
            cur.execute("UPDATE url_state_current_000 SET url_score=.5, url_score_updated_at=NOW() WHERE url=ANY(%s)",
                        ([r[0] for r in rows],))

    def test_unscored_all_domains_scores_zero_tier_after_top_tier(self):
        zero_order = self._zero_tier_fixture()
        kw = dict(rescore_ttl_days=0, min_age_days=1, unscored_all_domains=True)
        for q in ("lateral", "hint", "single_scan"):
            with self.subTest(unscored_query=q):
                conn = self.connection()
                # Stage 1 first: only the domain_score > 0 rows while any are eligible.
                first = self.claim(conn, 100, unscored_query=q, **kw)
                conn.rollback()
                self.assertEqual(sorted(r[0] for r in first), [self.url(1, 0), self.url(1, 1)])
        self._score_next(kw)
        # Stage 2: domain_score = 0 and unregistered, oldest first_seen first, gates kept
        # (no scored, manual-priority or too-young rows).
        for q in ("lateral", "hint", "single_scan"):
            with self.subTest(unscored_query=q, stage=2):
                conn = self.connection()
                got = self.claim(conn, 100, unscored_query=q, **kw)
                conn.rollback()
                self.assertEqual([r[0] for r in got], zero_order)
                conn = self.connection()
                self.assertEqual([r[0] for r in self.claim(conn, 4, unscored_query=q, **kw)], zero_order[:4])
                conn.rollback()
        self._score_next(kw)
        conn = self.connection()
        self.assertEqual(self.claim(conn, 100, **kw), [])

    def test_unscored_without_all_domains_never_reaches_zero_tier(self):
        # Regression: the original scope stops at domain_score > 0 and leaves these rows NULL forever.
        self._zero_tier_fixture()
        kw = dict(rescore_ttl_days=0, min_age_days=1)
        self._score_next(kw)
        for q in ("lateral", "hint", "single_scan"):
            conn = self.connection()
            self.assertEqual(self.claim(conn, 100, unscored_query=q, **kw), [])
            conn.rollback()
        with self.admin.cursor() as cur:
            cur.execute("""SELECT count(*) FROM url_state_current_000
                           WHERE domain_id IN (5, 6) AND url_score_updated_at IS NULL""")
            self.assertEqual(cur.fetchone()[0], 10)

    def test_zero_tier_concurrent_workers_claim_disjoint_rows(self):
        zero_order = self._zero_tier_fixture()
        kw = dict(rescore_ttl_days=0, min_age_days=1, unscored_all_domains=True)
        self._score_next(kw)
        a, b = self.connection(), self.connection()
        got_a = [r[0] for r in self.claim(a, 2, **kw)]
        got_b = [r[0] for r in self.claim(b, 4, **kw)]
        # b's search sees a's two rows first; SKIP LOCKED leaves it the next two (a partial batch).
        self.assertEqual(got_a, zero_order[:2])
        self.assertEqual(got_b, zero_order[2:4])

    def test_first_seen_claims_oldest_unscored_rows_of_every_domain(self):
        zero_order = self._zero_tier_fixture()
        now = datetime.now(timezone.utc)
        with self.admin.cursor() as cur:
            # Domain 1 (top tier) NULL rows are newer than the zero-tier ones; one should_crawl FALSE row is oldest.
            cur.execute("UPDATE url_state_current_000 SET first_seen=%s WHERE url=ANY(%s)",
                        (now - timedelta(days=5), [self.url(1, 0), self.url(1, 1)]))
            cur.execute("INSERT INTO url_state_current_000 VALUES (%s, 6, FALSE, %s, NULL, NULL, 1, 0, '')",
                        (self.url(6, 20), now - timedelta(days=90)))
        expected = zero_order + [self.url(1, 0), self.url(1, 1)]
        for all_domains in (False, True):
            with self.subTest(unscored_all_domains=all_domains):
                kw = dict(rescore_ttl_days=0, min_age_days=1, unscored_query="first_seen",
                          unscored_all_domains=all_domains)
                conn = self.connection()
                self.assertEqual([r[0] for r in self.claim(conn, 100, **kw)], expected)
                conn.rollback()
                self.assertEqual([r[0] for r in self.claim(conn, 3, **kw)], expected[:3])
                conn.rollback()

    def test_first_seen_concurrent_workers_claim_disjoint_rows(self):
        zero_order = self._zero_tier_fixture()
        kw = dict(rescore_ttl_days=0, min_age_days=1, unscored_query="first_seen")
        a, b = self.connection(), self.connection()
        got_a = [r[0] for r in self.claim(a, 2, **kw)]
        got_b = [r[0] for r in self.claim(b, 4, **kw)]
        self.assertEqual(got_a, zero_order[:2])
        self.assertEqual(got_b, zero_order[2:4])  # SKIP LOCKED: a partial batch, no overlap

    def test_first_seen_search_stops_after_one_batch_in_a_large_single_domain_backlog(self):
        """12/15 shard 62: one domain added 545k NULL rows. The first_seen search must read about
        batch_size index entries, not the whole backlog (single_scan sorts all of it)."""
        backlog, batch = 20000, 100
        now = datetime.now(timezone.utc)
        with self.admin.cursor() as cur:
            cur.execute("""CREATE INDEX IF NOT EXISTS idx_url_state_current_000_golden_discovery_v1_unscored
                ON url_state_current_000 (first_seen ASC) WHERE should_crawl = true AND url_score_updated_at IS NULL""")
            self.addCleanup(self._drop_unscored_index)
            cur.execute("INSERT INTO domain_state VALUES (7, 0, 0.8)")
            execute_values(cur, "INSERT INTO url_state_current_000 VALUES %s",
                           [(self.url(7, i), 7, True, now - timedelta(days=2, seconds=-i), None, None, 1, 0, "")
                            for i in range(backlog)], page_size=5000)
            cur.execute("ANALYZE url_state_current_000")
        kw = dict(rescore_ttl_days=0, min_age_days=1, unscored_query="first_seen")
        conn = self.connection()
        got = [r[0] for r in self.claim(conn, batch, **kw)]
        conn.rollback()
        self.assertEqual(got, [self.url(7, i) for i in range(batch)])
        captured = []

        class Capture:
            def execute(self, q, p):
                captured.append((q, p))

            def fetchall(self):
                return []
        self.ranker(batch, **kw)._claim_steering_batch(Capture(), 0)
        q, p = captured[0]
        with self.connection().cursor() as cur:
            cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + q, p)
            plan = cur.fetchone()[0][0]["Plan"]
        nodes, stack = [], [plan]
        while stack:
            n = stack.pop(); nodes.append(n); stack.extend(n.get("Plans", []))
        self.assertNotIn("Sort", {n["Node Type"] for n in nodes})
        scans = [n for n in nodes if "Scan" in n["Node Type"]]
        self.assertEqual([n.get("Index Name") for n in scans],
                         ["idx_url_state_current_000_golden_discovery_v1_unscored"])
        self.assertLessEqual(scans[0]["Actual Rows"], batch)

    def _drop_unscored_index(self):
        with self.admin.cursor() as cur:
            cur.execute("DROP INDEX IF EXISTS idx_url_state_current_000_golden_discovery_v1_unscored")

    @unittest.skipUnless(os.environ.get("RANKER_CLAIM_TEST_LARGE"),"set RANKER_CLAIM_TEST_LARGE for 1000-row lock comparison")
    def test_thousand_row_lock_comparison(self):
        self.reset(domains=8,per_domain=2000)
        conn=self.connection()
        old=self.legacy_claim(conn,1000)
        old_locks=self.explicit_lock_count(conn);conn.rollback()
        new=self.claim(conn,1000)
        new_locks=self.explicit_lock_count(conn)
        # The claim also returns the MGL columns; the legacy query has only the first four.
        self.assertEqual(old,[r[:4] for r in new])
        self.assertEqual(len(new),1000)
        if self.yugabyte:
            self.assertEqual(old_locks,8000)
            self.assertEqual(new_locks,1000)
