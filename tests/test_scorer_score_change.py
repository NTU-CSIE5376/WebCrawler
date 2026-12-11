"""Ranker: keep url_score when the new score barely moved; one-shot rescore_before backfill gate; rescore gate."""
from __future__ import annotations

import unittest

from containers.scheduler_control.scorer import service as service_mod
from containers.scheduler_control.scorer.service import GoldenDiscoveryRankerConfig, GoldenDiscoveryRankerService
from libs.scoring.score_update import inputs_changed, logit, should_write


class _Cursor:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.calls.append((sql, params))

    def fetchall(self):
        return self.rows


class _Session:
    def __init__(self, cursor):
        self._cursor = cursor
        self.connection = lambda: type("C", (), {"connection": self})()

    def begin(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return self._cursor


class _Fixed:
    def __init__(self, scores):
        self.scores = scores

    def score_many_rows(self, recs):
        return list(self.scores[: len(recs)])


# (url, inlink, ext, anchor, dst, parent, stored url_score, scored?)
ROWS = [
    ("https://a.com/same", 4, 0, "x", 1, "https://a.com/", 0.0100, True),    # tiny move -> keep score
    ("https://a.com/moved", 4, 0, "x", 1, "https://a.com/", 0.0100, True),   # big move -> write
    ("https://a.com/inline0", 1, 0, "x", 1, "https://a.com/", 0.0, False),   # inline timeout row: never scored
    ("https://a.com/null", 1, 0, "x", 1, "https://a.com/", None, False),
]
NEW = [0.0101, 0.05, 0.0100, 0.02]


def _run(min_dlogit, rescore_before=None, steering=True):
    cur = _Cursor(list(ROWS))
    cfg = GoldenDiscoveryRankerConfig(total_shards=256, num_workers=1, worker_id=0, batch_size=10,
                                      scan_interval_sec=60, max_batches_per_shard=1,
                                      domain_priority_steering_enabled=steering,
                                      rescore_before=rescore_before, score_change_min_dlogit=min_dlogit)
    svc = GoldenDiscoveryRankerService(cfg=cfg, Session=_Session(cur), scorer=_Fixed(NEW),
                                       shadow_scorer=_Fixed(NEW), mgl_live=True)
    writes = []
    orig = service_mod.execute_values
    service_mod.execute_values = lambda c, sql, rows, page_size=None: writes.append((sql, list(rows)))
    try:
        with unittest.TestCase().assertLogs("golden_discovery_ranker_v1", level="INFO") as logs:
            n = svc._score_batch(3)
    finally:
        service_mod.execute_values = orig
    return n, writes, cur.calls, logs.records


class ScoreChangeTest(unittest.TestCase):
    def test_small_move_keeps_url_score_but_completes_row(self):
        n, writes, _, logs = _run(0.1)
        self.assertEqual(n, 4)
        score_sql = [w for w in writes if "url_score = v.score" in w[0]]
        touch_sql = [w for w in writes if "url_score = v.score" not in w[0]]
        self.assertEqual([u for u, _ in score_sql[0][1]],
                         ["https://a.com/moved", "https://a.com/inline0", "https://a.com/null"])
        self.assertEqual(touch_sql[0][1], [("https://a.com/same",)])
        self.assertNotIn("url_score =", touch_sql[0][0].replace("url_score_updated_at =", ""))
        rec = [r for r in logs if r.getMessage().endswith("score_batch")][0]
        self.assertEqual((rec.scored_urls, rec.score_writes, rec.score_unchanged), (4, 3, 1))

    def test_zero_threshold_always_writes(self):
        _, writes, _, _ = _run(0.0)
        self.assertEqual(len(writes), 1)
        self.assertEqual(len(writes[0][1]), 4)

    def test_non_steering_path_reads_stored_score_too(self):
        _, writes, calls, _ = _run(0.1, steering=False)
        self.assertIn("url_score_updated_at IS NOT NULL", calls[-1][0])
        self.assertEqual(sum(len(w[1]) for w in writes), 4)


class RescoreBeforeTest(unittest.TestCase):
    def test_cutoff_replaces_ttl_clause(self):
        _, _, calls, _ = _run(0.0, rescore_before="2026-11-27T00:00:00+00:00")
        claim = [c for c in calls if "FOR UPDATE" in c[0]][-1]
        self.assertIn("url_score_updated_at < %s::timestamptz", claim[0])
        self.assertNotIn("make_interval(days => %s))", claim[0].split("first_seen")[1])
        self.assertIn("2026-11-27T00:00:00+00:00", claim[1])

    def test_default_keeps_ttl_clause(self):
        _, _, calls, _ = _run(0.0)
        claim = [c for c in calls if "FOR UPDATE" in c[0]][-1]
        self.assertNotIn("timestamptz", claim[0])
        self.assertIn("url_score_updated_at < NOW() - make_interval", claim[0])


class ScoreUpdateRulesTest(unittest.TestCase):
    def test_should_write(self):
        self.assertTrue(should_write(None, False, 0.2, 0.1))
        self.assertTrue(should_write(0.0, False, 0.2, 0.1))       # inline timeout row stores 0.0 unscored
        self.assertFalse(should_write(0.0100, True, 0.0101, 0.1))
        self.assertTrue(should_write(0.0100, True, 0.0115, 0.1))  # ~0.14 logit
        self.assertTrue(should_write(0.0100, True, 0.0101, 0.0))
        self.assertAlmostEqual(logit(0.5), 0.0)
        self.assertTrue(should_write(1.0, True, 0.999999, 0.1) in (True, False))  # clamps, no math error

    def test_inputs_changed_on_log2_buckets(self):
        # bucket = floor(log2(n + 1)): rescore at n = 1, 3, 7, 15 ...
        self.assertFalse(inputs_changed(1, 2, 0, 0, False))
        self.assertTrue(inputs_changed(2, 3, 0, 0, False))
        self.assertTrue(inputs_changed(1, 5, 0, 0, False))
        self.assertFalse(inputs_changed(3, 6, 0, 0, False))
        self.assertTrue(inputs_changed(6, 7, 0, 0, False))
        self.assertTrue(inputs_changed(4, 4, 0, 1, False))       # first external inlink
        self.assertFalse(inputs_changed(4, 4, 1, 2, False))
        self.assertTrue(inputs_changed(4, 4, 0, 0, True))        # parent replaced
        self.assertTrue(inputs_changed(None, 1, None, 0, False))


if __name__ == "__main__":
    unittest.main()
