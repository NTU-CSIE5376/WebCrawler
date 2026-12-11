"""MGL P_self v2 runtime: parity with the offline trainer, artifact checks, feature layout.

Parity (real data): tests/fixtures/mgl_pself_v2_parity.jsonl holds 300 frontier rows from the 1/2048 crawlerdb
sample with the scores the offline trainer (fable-crawl-selection scripts/s16_prod.py) computed for them.
It runs when MGL_PSELF_V2_ARTIFACT points at the exported artifact (20 MB, not in git) and is skipped
otherwise. Everything else uses a small synthetic artifact so it runs in CI.
"""
from __future__ import annotations

import json
import math
import os
import tempfile
import unittest
from pathlib import Path

import joblib
import lightgbm as lgb
import numpy as np

from libs.scoring import mgl_pself_v2_features as F2
from libs.scoring.mgl_pself_v2_runtime import MglPselfV2Scorer, load_mgl_scorer

FIXTURE = Path(__file__).parent / "fixtures" / "mgl_pself_v2_parity.jsonl"
HV_CHAR = {"analyzer": "char_wb", "ngram_range": [2, 4], "n_features": 1 << 10, "alternate_sign": False,
           "lowercase": True, "norm": "l2", "token_pattern": r"(?u)\b\w\w+\b", "binary": False,
           "strip_accents": None}
HV_WORD = dict(HV_CHAR, analyzer="word", ngram_range=[1, 2], token_pattern=r"(?u)\b\w+\b")
HV_URL = dict(HV_CHAR, analyzer="char", ngram_range=[3, 5])


def _synthetic_artifact(n_features: int = F2.N_FEATURES, **over) -> dict:
    rng = np.random.default_rng(0)
    X = rng.random((200, n_features)) < 0.002
    X[:, F2.COL_U_LR] = rng.normal(size=200)  # make the u_lr column carry the signal
    y = (X[:, F2.COL_U_LR] > 0).astype(int)
    bst = lgb.train({"objective": "binary", "verbose": -1, "num_leaves": 4, "min_data_in_leaf": 5},
                    lgb.Dataset(X.astype(np.float32), y), 5)
    art = {
        "feature_version": F2.FEATURE_VERSION,
        "booster_model_str": bst.model_to_string(),
        "iso_x": np.array([0.0, 1.0]), "iso_y": np.array([0.25, 0.75]),
        "url_lr": {"coef": rng.normal(size=1 << 10).astype(np.float32), "intercept": 0.1, "vectorizer": HV_URL},
        "anchor_lr": {"coef": rng.normal(size=2 << 10).astype(np.float32), "intercept": -0.2,
                      "vectorizers": [HV_CHAR, HV_WORD]},
        "metadata": {"model_name": "synthetic"},
    }
    art.update(over)
    return art


def _rec(url, anchor=None, inlink=1, ext=0, dst=1, parent="https://a.com/"):
    return {"url": url, "anchor_text": anchor, "inlink_count_approx": inlink, "inlink_count_external": ext,
            "discovery_source_type": dst, "discovered_from": parent}


@unittest.skipUnless(os.environ.get("MGL_PSELF_V2_ARTIFACT") and
                     Path(os.environ.get("MGL_PSELF_V2_ARTIFACT", "")).exists(),
                     "set MGL_PSELF_V2_ARTIFACT to the exported mgl_pself_v2.joblib")
class ParityWithTrainerTest(unittest.TestCase):
    def test_scores_match_offline_trainer(self):
        scorer = load_mgl_scorer(os.environ["MGL_PSELF_V2_ARTIFACT"])
        self.assertIsInstance(scorer, MglPselfV2Scorer)
        recs = [json.loads(line) for line in FIXTURE.open()]
        self.assertGreaterEqual(len(recs), 300)
        u = scorer.url_lr([r["url"] for r in recs])
        a = scorer.anchor_lr([r["anchor_text"] for r in recs])
        raw = np.asarray(scorer.score_many_rows(recs))
        cal = np.asarray(scorer.calibrated_many_rows(recs))
        for i, r in enumerate(recs):
            self.assertAlmostEqual(u[i], r["expected_u_lr"], delta=1e-5, msg=r["url"])
            if r["expected_a_lr"] is None:
                self.assertTrue(math.isnan(a[i]), r["url"])
            else:
                self.assertAlmostEqual(a[i], r["expected_a_lr"], delta=1e-5, msg=r["url"])
        np.testing.assert_allclose(raw, [r["expected_raw"] for r in recs], rtol=0, atol=1e-6)
        np.testing.assert_allclose(cal, [r["expected_score"] for r in recs], rtol=0, atol=1e-6)
        # url_score stores the raw score: far more distinct values than the calibrated step function
        self.assertGreater(len(np.unique(raw)), 2 * len(np.unique(cal)))


class ArtifactChecksTest(unittest.TestCase):
    def _path(self, art) -> str:
        d = tempfile.mkdtemp()
        p = os.path.join(d, "a.joblib")
        joblib.dump(art, p)
        return p

    def test_dispatch_by_feature_version(self):
        self.assertIsInstance(load_mgl_scorer(self._path(_synthetic_artifact())), MglPselfV2Scorer)

    def test_rejects_wrong_feature_version(self):
        with self.assertRaises(ValueError):
            MglPselfV2Scorer(_synthetic_artifact(feature_version="mgl_pself_v3"))

    def test_rejects_wrong_feature_count(self):
        with self.assertRaises(ValueError):
            MglPselfV2Scorer(_synthetic_artifact(n_features=F2.N_FEATURES - 1))

    def test_rejects_coef_vectorizer_mismatch(self):
        art = _synthetic_artifact()
        art["url_lr"] = dict(art["url_lr"], coef=np.zeros(7, np.float32))
        with self.assertRaises(ValueError):
            MglPselfV2Scorer(art)


class ScoringBehaviourTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = MglPselfV2Scorer(_synthetic_artifact())

    def test_unparsable_url_scores_zero_and_keeps_alignment(self):
        out = self.s.score_many_rows([_rec("https://a.com/x"), _rec("http://[bad"), _rec("https://a.com/y")])
        self.assertEqual(len(out), 3)
        self.assertEqual(out[1], 0.0)
        self.assertGreater(out[0], 0.0)

    def test_empty_anchor_gives_nan_text_and_shape_features(self):
        a = self.s.anchor_lr([None, "", "  ", "Celine Dion"])
        self.assertTrue(all(math.isnan(x) for x in a[:3]))
        self.assertFalse(math.isnan(a[3]))
        X, ok = self.s._matrix([_rec("https://a.com/x", None), _rec("https://a.com/x", "Celine Dion")])
        row0 = X.getrow(0).toarray().ravel()
        self.assertTrue(np.isnan(row0[F2.COL_HAND:F2.COL_A_LR + 1]).all())
        self.assertFalse(np.isnan(X.getrow(1).toarray().ravel()[F2.COL_A_LR]))

    def test_score_is_raw_not_calibrated(self):
        recs = [_rec(f"https://a.com/p{i}", "x") for i in range(20)]
        raw = np.asarray(self.s.score_many_rows(recs))
        cal = np.asarray(self.s.calibrated_many_rows(recs))
        np.testing.assert_allclose(cal, 0.25 + 0.5 * raw)
        self.assertFalse(np.allclose(raw, cal))

    def test_url_only_interface(self):
        self.assertEqual(len(self.s.score_many(["https://a.com/1", "https://b.com/2"])), 2)


class FeatureLayoutTest(unittest.TestCase):
    """Values the offline trainer (s12 `hand`) produces for these inputs."""

    def test_anchor_hand_matches_trainer(self):
        url = ("https://ja.wikipedia.org/wiki/%E3%83%AA%E3%82%A2%E3%83%A0%E3%83%BB%E3%83%92%E3%83%83%E3%82"
               "%AF%E3%82%B9")
        self.assertEqual(F2.anchor_hand(url, "リアム・ヒックス"),
                         [0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.8333333333333334, 5.0])
        self.assertEqual(F2.anchor_hand("https://www.theguardian.com/film/2025/dec/20/sinners-ryan-coogler",
                                        "Sinners"),
                         [0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.2, 1.0])

    def test_text_preprocessing(self):
        self.assertEqual(F2.norm_anchor("  Skip\n to   Main "), "skip to main")
        self.assertEqual(F2.url_text("https://a.com/Wiki/%E3%83%AA?Q=1"), "/wiki/リ?q=1")
        self.assertEqual(F2.COL_U_LR, 33 + (1 << 14))
        self.assertEqual(F2.N_FEATURES, 16429)


if __name__ == "__main__":
    unittest.main()
