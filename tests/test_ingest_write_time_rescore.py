"""Ingestor + MGL P_self v2: new links scored from the full record, existing frontier rows rescored at write
time (log2 inlink gate, parent change) and written only when the score moved by min_dlogit; off = unchanged."""
from __future__ import annotations

import os
import tempfile
import unittest
from unittest.mock import patch

import joblib

from containers.scheduler_ingest.ingestor.discovery_ingestor import database as ingest_db_ops
from containers.scheduler_ingest.ingestor.libs import config as ingest_main
from containers.scheduler_ingest.ingestor import write_time_rescore as wtr
from containers.scheduler_ingest.ingestor.discovery_ingestor.database import DiscoveryDatabase
from tests.test_mgl_pself_v2_runtime import _synthetic_artifact

P = "https://a.com/"


def _link(url, inl=1, ext=0, pps=0.5, parent=P, anchor="Story", priority=None):
    rec = {"url": url, "status": "new", "shard_id": 9, "domain_id": 7, "domain_score": 0.8,
           "discovered_from": parent, "discovery_source_type": 1, "parent_page_score": pps,
           "inlink_count_approx": inl, "inlink_count_external": ext, "anchor_text": anchor}
    if priority is not None:
        rec["url_priority"] = priority
        rec["source"] = 4
    return rec


def _old(inl=1, ext=0, anchor="Old", parent=P, dst=1, pps=0.5, score=0.01, scored=True, source=0, crawl=True):
    return wtr.ExistingRow(inl, ext, anchor, parent, dst, pps, score, scored, source, crawl)


class _Cursor:
    def __init__(self, existing: dict[str, wtr.ExistingRow]):
        self.existing = existing
        self.sql = []

    def execute(self, sql, params=None):
        self.sql.append(sql)
        self._last = (sql, params)

    def fetchall(self):
        sql, params = self._last
        if "FROM url_state_current_009 WHERE url = ANY" in sql:
            urls = params[0]
            if "url_score_updated_at IS NOT NULL" in sql:
                return [(u, *self.existing[u].__dict__.values()) for u in urls if u in self.existing]
            return [(u,) for u in urls if u in self.existing]
        return []


class _V2:
    """score = 0.001 * (inlink + 1) [+ 0.2 when the anchor mentions 'big'], records every call."""

    def __init__(self):
        self.calls = []

    def score_many_rows(self, rows):
        self.calls.append([dict(r) for r in rows])
        return [0.001 * (r["inlink_count_approx"] + 1) + (0.2 if "big" in (r.get("anchor_text") or "") else 0)
                for r in rows]


class _Raises(_V2):
    def score_many_rows(self, rows):
        super().score_many_rows(rows)
        raise RuntimeError("model blew up")


class _ShortBy1(_V2):
    def score_many_rows(self, rows):
        return super().score_many_rows(rows)[:-1]


class _FailsOnSecondCall(_V2):
    """New links score fine; the rescore call (second) raises."""

    def score_many_rows(self, rows):
        out = super().score_many_rows(rows)
        if len(self.calls) == 2:
            raise RuntimeError("rescore blew up")
        return out


def _run(items, existing, v2=True, rescore=True, timeout=10.0, min_dlogit=0.1, ranker_cls=_V2):
    ranker = ranker_cls() if v2 else None
    db = DiscoveryDatabase(Session=None, inline_ranker=None, inline_score_timeout_sec=timeout,
                  mgl_v2_ranker=ranker, rescore_existing=rescore, score_change_min_dlogit=min_dlogit)
    cap = {"sql": "", "history_rows": []}
    rows = {}

    def fake_execute_values(cur, sql, values, page_size, fetch=False, template=None):
        cap["sql"] += sql
        if fetch:
            rows.update((row[0], row) for row in values)
            return [(row[0],) for row in values]
        if sql.lstrip().startswith("UPDATE"):
            cur.rowcount = len(values)
            for row in values:
                score, scored_at = row[7:9] if len(row) > 7 else (None, None)
                rows[row[0]] = (row[0], None, None, score, scored_at)
        else:
            cap["history_rows"] = values

    cur = _Cursor(existing)
    with patch.object(ingest_db_ops, "execute_values", fake_execute_values):
        db.write_shard(cur=cur, shard_id=9, items=list(enumerate(items)))
    return ranker, rows, cap


class BulkLinksMglV2Test(unittest.TestCase):
    def test_new_links_scored_from_full_record(self):
        ranker, rows, cap = _run([_link(P + "new", inl=2, anchor="big news")], {}, rescore=False)
        (call,) = ranker.calls
        self.assertEqual(call[0]["anchor_text"], "big news")
        self.assertEqual(call[0]["discovered_from"], P)
        self.assertEqual(call[0]["inlink_count_approx"], 2)
        self.assertAlmostEqual(rows[P + "new"][3], 0.203)
        self.assertIsNotNone(rows[P + "new"][4])
        self.assertNotIn("should_crawl IS NOT FALSE", cap["sql"])  # rescore clause absent when off

    def test_existing_rows_follow_gate_and_threshold(self):
        existing = {
            P + "cross": _old(inl=2, score=0.5),            # 2+1 = 3 crosses -> score 0.004, far from 0.5
            P + "inside": _old(inl=3, score=0.5),           # 3+1 = 4 stays in bucket -> not rescored
            P + "tiny": _old(inl=2, score=0.0041),          # crosses, new 0.004 ~ 0.025 logit -> kept
            P + "inject": _old(inl=2, score=0.5, source=1),
            P + "manual": _old(inl=2, score=3.0),
            P + "crawled": _old(inl=2, score=0.5, crawl=False),
            P + "never": _old(inl=2, score=0.0, scored=False),   # inline timeout row -> written
        }
        items = [_link(u) for u in existing] + [_link(P + "new")]
        ranker, rows, cap = _run(items, existing)
        scored_urls = [r["url"] for call in ranker.calls for r in call]
        self.assertEqual(sorted(scored_urls), sorted([P + "new", P + "cross", P + "tiny", P + "never"]))
        written = {u for u, r in rows.items() if r[4] is not None}
        self.assertEqual(written, {P + "new", P + "cross", P + "never"})
        self.assertAlmostEqual(rows[P + "cross"][3], 0.004)
        merged = [r for call in ranker.calls for r in call if r["url"] == P + "cross"][0]
        self.assertEqual(merged["inlink_count_approx"], 3)
        self.assertEqual(merged["anchor_text"], "Old")     # first anchor sticks, as in the upsert
        self.assertIn("should_crawl IS NOT FALSE", cap["sql"])
        self.assertIn("COALESCE(current_url.url_score, 0) <= 1.0", cap["sql"])
        # history only for inserted rows
        self.assertEqual([r[0] for r in cap["history_rows"]], [P + "new"])

    def test_parent_switch_triggers_rescore(self):
        existing = {P + "x": _old(inl=4, pps=0.2, score=0.5)}
        ranker, rows, _ = _run([_link(P + "x", inl=1, pps=0.9, parent="https://b.com/hub")], existing)
        merged = ranker.calls[-1][0]
        self.assertEqual(merged["discovered_from"], "https://b.com/hub")
        self.assertIsNotNone(rows[P + "x"][4])

    def test_lower_parent_score_does_not_switch(self):
        existing = {P + "x": _old(inl=4, pps=0.9, score=0.5)}
        ranker, rows, _ = _run([_link(P + "x", inl=1, pps=0.2, parent="https://b.com/hub")], existing)
        # no new url, inlink 4 -> 5 stays in its bucket, parent kept: the model is never called
        self.assertEqual([r for call in ranker.calls for r in call], [])
        self.assertIsNone(rows[P + "x"][4])

    def test_zero_timeout_scores_nothing(self):
        existing = {P + "cross": _old(inl=2, score=0.5)}
        ranker, rows, _ = _run([_link(P + "cross"), _link(P + "new")], existing, timeout=0)
        self.assertEqual(ranker.calls, [])
        self.assertTrue(all(r[4] is None for r in rows.values()))

    def test_priority_rows_bypass_v2(self):
        ranker, rows, _ = _run([_link(P + "chan", priority=1.5)], {})
        self.assertEqual([r for call in ranker.calls for r in call], [])
        self.assertEqual(rows[P + "chan"][3], 1.5)

    def test_v2_off_keeps_url_only_path(self):
        _, rows, cap = _run([_link(P + "new")], {}, v2=False)
        self.assertIsNone(rows[P + "new"][4])  # no inline ranker at all in this test
        self.assertNotIn("should_crawl IS NOT FALSE", cap["sql"])


class InlineInferenceFailureTest(unittest.TestCase):
    """A failing MGL v2 model never fails the ingest batch: URLs and link metadata are still upserted,
    new URLs stay unscored for the background ranker, existing scores are kept, and the failure is logged."""

    EXISTING = {P + "cross": _old(inl=2, score=0.5), P + "never": _old(inl=2, score=0.0, scored=False)}

    def _items(self):
        return [_link(u) for u in self.EXISTING] + [_link(P + "new", inl=2, anchor="big news")]

    def _assert_nothing_scored(self, rows):
        self.assertEqual(set(rows), {P + "new", P + "cross", P + "never"})  # every URL is still upserted
        for url, row in rows.items():
            self.assertIsNone(row[4], url)            # url_score_updated_at: unscored / unchanged
        self.assertEqual(rows[P + "new"][3], 0.0)     # stored like an inline timeout row
        self.assertEqual(rows[P + "new"][10], "big news")  # link metadata still written
        self.assertEqual(rows[P + "new"][8], 2)

    def _error_lines(self, logs):
        return [r for r in logs.records if getattr(r, "event", "") == "golden_discovery_ranker_v1.ingest_mgl_v2_error"]

    def test_raising_model_leaves_new_urls_unscored_and_keeps_existing_scores(self):
        with self.assertLogs(ingest_db_ops.LOGGER, level="ERROR") as logs:
            _, rows, cap = _run(self._items(), dict(self.EXISTING), ranker_cls=_Raises)
        self._assert_nothing_scored(rows)
        (err,) = self._error_lines(logs)
        self.assertEqual((err.shard_id, err.stage, err.new_unscored, err.rescore_skipped), (9, "new_links", 1, 2))
        self.assertIn("model blew up", err.error)
        self.assertEqual([r[0] for r in cap["history_rows"]], [P + "new"])

    def test_wrong_score_count_is_treated_as_failure(self):
        with self.assertLogs(ingest_db_ops.LOGGER, level="ERROR") as logs:
            _, rows, _ = _run(self._items(), dict(self.EXISTING), ranker_cls=_ShortBy1)
        self._assert_nothing_scored(rows)
        (err,) = self._error_lines(logs)
        self.assertIn("returned 0 scores for 1 rows", err.error)

    def test_rescore_failure_keeps_new_scores_and_existing_scores(self):
        with self.assertLogs(ingest_db_ops.LOGGER, level="ERROR") as logs:
            _, rows, _ = _run(self._items(), dict(self.EXISTING), ranker_cls=_FailsOnSecondCall)
        self.assertAlmostEqual(rows[P + "new"][3], 0.203)
        self.assertIsNotNone(rows[P + "new"][4])
        self.assertIsNone(rows[P + "cross"][4])   # existing score kept (no rescore written)
        self.assertIsNone(rows[P + "never"][4])
        (err,) = self._error_lines(logs)
        self.assertEqual((err.stage, err.new_unscored, err.rescore_skipped), ("rescore_existing", 0, 2))


class MergeRulesTest(unittest.TestCase):
    def test_merge_mirrors_upsert(self):
        m, changed = wtr.merge("u", _old(inl=2, ext=1, anchor=None, pps=None), _link("u", inl=3, ext=2, pps=0.1,
                                                                                    anchor="New", parent="https://b.com/"))
        self.assertEqual((m["inlink_count_approx"], m["inlink_count_external"], m["anchor_text"]), (5, 3, "New"))
        self.assertTrue(changed)  # NULL parent score loses to any real score, parent url differs
        m, changed = wtr.merge("u", _old(pps=0.5), _link("u", pps=0.5, parent="https://b.com/"))
        self.assertFalse(changed)  # ties keep the existing parent
        m, changed = wtr.merge("u", _old(pps=0.1), _link("u", pps=0.9, parent=P))
        self.assertFalse(changed)  # same parent url and type: inputs unchanged

    def test_eligible(self):
        self.assertTrue(wtr.eligible(_old(), _link("u")))
        self.assertTrue(wtr.eligible(_old(score=None, source=None, crawl=None), _link("u")))
        self.assertFalse(wtr.eligible(_old(source=2), _link("u")))
        self.assertFalse(wtr.eligible(_old(score=1.5), _link("u")))
        self.assertFalse(wtr.eligible(_old(crawl=False), _link("u")))
        self.assertFalse(wtr.eligible(_old(), _link("u", priority=1.2)))


class LoaderTest(unittest.TestCase):
    def setUp(self):
        self._env = dict(os.environ)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._env)

    def _artifact(self):
        d = tempfile.mkdtemp()
        p = os.path.join(d, "v2.joblib")
        joblib.dump(_synthetic_artifact(), p)
        return p

    def test_default_is_off(self):
        with self.assertLogs("ingestor", level="INFO") as logs:
            self.assertEqual(ingest_main._load_mgl_v2({}), (None, False, 0.1))
        self.assertTrue(any("ingest_mgl_v2.disabled" in m for m in logs.output))
        self.assertTrue(any("ingest_rescore_existing.disabled" in m for m in logs.output))

    def test_missing_artifact_disables_without_failing(self):
        raw = {"golden_discovery_ranker_v1": {"ingest_mgl_v2_enabled": True, "ingest_rescore_existing_enabled": True,
                                              "ingest_mgl_v2_artifact": "/nonexistent.joblib"}}
        with self.assertLogs("ingestor", level="INFO") as logs:
            ranker, rescore, _ = ingest_main._load_mgl_v2(raw)
        self.assertIsNone(ranker)
        self.assertFalse(rescore)
        rec = [r for r in logs.records if r.getMessage().endswith("ingest_mgl_v2.disabled")][0]
        self.assertEqual(rec.reason, "artifact_load_failed")

    def test_enabled_by_config_and_env_kill_switch(self):
        raw = {"golden_discovery_ranker_v1": {"ingest_mgl_v2_enabled": True, "ingest_rescore_existing_enabled": True,
                                              "ingest_mgl_v2_artifact": self._artifact(),
                                              "ingest_score_change_min_dlogit": 0.2}}
        with self.assertLogs("ingestor", level="INFO"):
            ranker, rescore, md = ingest_main._load_mgl_v2(raw)
        self.assertIsNotNone(ranker)
        self.assertTrue(rescore)
        self.assertEqual(md, 0.2)
        os.environ["GOLDEN_DISCOVERY_RANKER_V1_INGEST_MGL_V2_ENABLED"] = "false"
        with self.assertLogs("ingestor", level="INFO"):
            self.assertEqual(ingest_main._load_mgl_v2(raw)[:2], (None, False))


class InlineScorerSelectionTest(LoaderTest):
    """With MGL v2 enabled every inline score comes from v2: a v2 load failure never falls back to v1."""

    V1_ON = {"ingest_inline_enabled": True}

    def _select(self, ranker_raw):
        sentinel = object()
        with patch.object(ingest_main, "_load_inline_ranker", return_value=sentinel) as load_v1:
            with self.assertLogs("ingestor", level="INFO") as logs:
                out = ingest_main._load_inline_scorers({"golden_discovery_ranker_v1": ranker_raw})
        return out, sentinel, load_v1, logs

    def test_v2_load_failure_turns_inline_scoring_off(self):
        (v1, v2, rescore, _), _, load_v1, logs = self._select(
            {**self.V1_ON, "ingest_mgl_v2_enabled": True, "ingest_rescore_existing_enabled": True,
             "ingest_mgl_v2_artifact": "/nonexistent.joblib"})
        self.assertIsNone(v1)
        self.assertIsNone(v2)
        self.assertFalse(rescore)
        load_v1.assert_not_called()
        rec = [r for r in logs.records if getattr(r, "event", "") == "golden_discovery_ranker_v1.ingest_inline.disabled"]
        self.assertEqual([r.reason for r in rec], ["mgl_v2_unavailable"])

    def test_v2_loaded_replaces_v1(self):
        (v1, v2, rescore, _), _, load_v1, _ = self._select(
            {**self.V1_ON, "ingest_mgl_v2_enabled": True, "ingest_mgl_v2_artifact": self._artifact()})
        self.assertIsNone(v1)
        self.assertIsNotNone(v2)
        load_v1.assert_not_called()

    def test_v2_off_keeps_v1_for_explicit_rollback(self):
        os.environ["GOLDEN_DISCOVERY_RANKER_V1_INGEST_MGL_V2_ENABLED"] = "false"
        (v1, v2, _, _), sentinel, load_v1, _ = self._select({**self.V1_ON, "ingest_mgl_v2_enabled": True})
        self.assertIs(v1, sentinel)
        self.assertIsNone(v2)
        load_v1.assert_called_once()

    def test_unscored_when_inline_scoring_is_off(self):
        # What the ingestor then does with new links: stored unscored, picked up by the background ranker.
        _, rows, _ = _run([_link(P + "new")], {}, v2=False, rescore=False)
        self.assertEqual(rows[P + "new"][3], 0.0)
        self.assertIsNone(rows[P + "new"][4])


if __name__ == "__main__":
    unittest.main()
