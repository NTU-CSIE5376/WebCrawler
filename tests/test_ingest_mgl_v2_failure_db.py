"""Regression: an MGL v2 inline inference failure must not fail the ingest batch.

Runs IngestDB.process_batch end to end against PostgreSQL (real upsert, real COMMIT) with a model that
raises or returns the wrong number of scores, and checks what a fresh connection sees afterwards:
the batch committed, new URLs and their link metadata are stored unscored (url_score_updated_at NULL,
so the background ranker picks them up), and an existing row keeps its score and timestamp.

Set INGEST_MGL_FAILURE_TEST_DSN (a disposable PostgreSQL database) to run it; a schema is created and
dropped per run.
"""
from __future__ import annotations

import os
import unittest
import uuid
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2 import sql
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from containers.scheduler_ingest.ingestor.discovery_ingestor import database as ingest_db_ops
from containers.scheduler_ingest.ingestor.discovery_ingestor.database import DiscoveryDatabase

SHARD = 9
P = "https://fail-test.invalid/"
OLD_SCORED_AT = datetime(2026, 11, 1, tzinfo=timezone.utc)


class _Raises:
    def score_many_rows(self, rows):
        raise RuntimeError("model blew up")


class _ShortBy1:
    def score_many_rows(self, rows):
        return [0.01] * (len(rows) - 1)


def _link(url, inl=1, anchor="Story"):
    return {"url": url, "status": "new", "shard_id": SHARD, "domain_id": 7, "domain_score": 0.8,
            "discovered_from": P, "discovery_source_type": 1, "parent_page_score": 0.5,
            "inlink_count_approx": inl, "inlink_count_external": 0, "anchor_text": anchor}


@unittest.skipUnless(os.environ.get("INGEST_MGL_FAILURE_TEST_DSN"),
                     "set INGEST_MGL_FAILURE_TEST_DSN to run the PostgreSQL ingest failure test")
class IngestMglV2FailureCommitTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn = os.environ["INGEST_MGL_FAILURE_TEST_DSN"]
        cls.schema = f"ingest_mgl_failure_{uuid.uuid4().hex[:12]}"
        cls.admin = psycopg2.connect(cls.dsn)
        cls.admin.autocommit = True
        with cls.admin.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema)))
        cls.addClassCleanup(cls._drop_schema)
        cls._exec("""CREATE TABLE domain_state (
            domain_id BIGINT PRIMARY KEY, discovery_frozen BOOLEAN NOT NULL DEFAULT FALSE)""")
        cols = """url TEXT {pk}, domain_id BIGINT, domain_score DOUBLE PRECISION,
            url_score DOUBLE PRECISION, url_score_updated_at TIMESTAMPTZ, discovered_from VARCHAR,
            discovery_source_type SMALLINT NOT NULL DEFAULT 0, parent_page_score DOUBLE PRECISION,
            inlink_count_approx BIGINT NOT NULL DEFAULT 0, inlink_count_external BIGINT NOT NULL DEFAULT 0,
            anchor_text VARCHAR, source SMALLINT NOT NULL DEFAULT 0, should_crawl BOOLEAN DEFAULT TRUE,
            first_seen TIMESTAMPTZ DEFAULT NOW()"""
        cls._exec(f"CREATE TABLE url_state_current_{SHARD:03d} ({cols.format(pk='PRIMARY KEY')})")
        cls._exec(f"CREATE TABLE url_state_history_{SHARD:03d} ({cols.format(pk='NOT NULL')})")
        cls.engine = create_engine(
            "postgresql+psycopg2://" + cls.dsn.split("://", 1)[1],
            connect_args={"options": f"-csearch_path={cls.schema}"},
        )
        cls.addClassCleanup(cls.engine.dispose)

    @classmethod
    def _exec(cls, statement, params=None):
        with cls.admin.cursor() as cur:
            cur.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(cls.schema)))
            cur.execute(statement, params)
            return cur.fetchall() if cur.description else None

    @classmethod
    def _drop_schema(cls):
        try:
            assert cls.schema.startswith("ingest_mgl_failure_")
            with cls.admin.cursor() as cur:
                cur.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema)))
        finally:
            cls.admin.close()

    def setUp(self):
        self._exec(f"DELETE FROM url_state_current_{SHARD:03d}")
        self._exec(f"DELETE FROM url_state_history_{SHARD:03d}")
        self._exec("DELETE FROM domain_state")
        self._exec("INSERT INTO domain_state VALUES (7, FALSE)")
        # An existing natural frontier row whose inlink counter crosses a bucket (2 -> 3), so the
        # ingestor plans a write-time rescore for it.
        self._exec(
            f"""INSERT INTO url_state_current_{SHARD:03d}
                (url, domain_id, domain_score, url_score, url_score_updated_at, discovered_from,
                 discovery_source_type, parent_page_score, inlink_count_approx, anchor_text)
                VALUES (%s, 7, 0.8, 0.25, %s, %s, 1, 0.5, 2, 'Old')""",
            (P + "existing", OLD_SCORED_AT, P),
        )

    def _ingest(self, model):
        db = DiscoveryDatabase(sessionmaker(bind=self.engine, autoflush=False), inline_score_timeout_sec=10.0,
                      mgl_v2_ranker=model, rescore_existing=True, score_change_min_dlogit=0.1)
        recs = [_link(P + "existing"), _link(P + "new-a", inl=2, anchor="big news"), _link(P + "new-b")]
        with self.assertLogs(ingest_db_ops.LOGGER, level="ERROR") as logs:
            results = db.process_batch(recs)
        errors = [r for r in logs.records
                  if getattr(r, "event", "") == "golden_discovery_ranker_v1.ingest_mgl_v2_error"]
        return results, errors

    def _rows(self):
        # Read through the admin connection: only committed data is visible here.
        return {r[0]: r[1:] for r in self._exec(
            f"""SELECT url, url_score, url_score_updated_at, inlink_count_approx, anchor_text, discovered_from
                FROM url_state_current_{SHARD:03d}""")}

    def _assert_committed_unscored(self, results, errors):
        self.assertEqual(results, [False, True, True])  # existing row updated, two URLs inserted
        rows = self._rows()
        self.assertEqual(set(rows), {P + "existing", P + "new-a", P + "new-b"})
        for url in (P + "new-a", P + "new-b"):
            score, scored_at, *_ = rows[url]
            self.assertEqual(score, 0.0, url)
            self.assertIsNone(scored_at, url)  # unscored: the background ranker picks it up
        self.assertEqual(rows[P + "new-a"][2:], (2, "big news", P))  # link metadata committed
        # Existing row: link metadata merged, score and timestamp untouched.
        self.assertEqual(rows[P + "existing"], (0.25, OLD_SCORED_AT, 3, "Old", P))
        history = self._exec(f"SELECT url, url_score_updated_at FROM url_state_history_{SHARD:03d} ORDER BY url")
        self.assertEqual(history, [(P + "new-a", None), (P + "new-b", None)])
        (err,) = errors
        self.assertEqual((err.shard_id, err.stage, err.new_unscored, err.rescore_skipped),
                         (SHARD, "new_links", 2, 1))

    def test_raising_model_still_commits_the_batch(self):
        self._assert_committed_unscored(*self._ingest(_Raises()))

    def test_wrong_score_count_still_commits_the_batch(self):
        results, errors = self._ingest(_ShortBy1())
        self._assert_committed_unscored(results, errors)
        self.assertIn("returned 1 scores for 2 rows", errors[0].error)


if __name__ == "__main__":
    unittest.main()
