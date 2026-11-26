"""MGL P_self v2 runtime scorer (s16-prod artifact).

Artifact (joblib dict), produced offline by fable-crawl-selection `scripts/s16_prod.py`:
  feature_version      "mgl_pself_v2"
  booster_model_str    LightGBM text model over mgl_pself_v2_features columns
  iso_x, iso_y         isotonic calibration knots (raw -> probability)
  url_lr / anchor_lr   {"coef": float32[n], "intercept": float, "vectorizer(s)": HashingVectorizer params}
  metadata             free-form

`score_many_rows` returns the RAW model probability. That is what url_score stores: the isotonic map is a
step function (52 distinct values on a 40k-row frontier sample, 81% of rows tied with another row of the
same domain), which would turn the offerer's within-domain top-N into a random pick among ties.
`calibrated_many_rows` returns the isotonic probability for consumers that need an expected-golden count.

Golden batches are training labels only; no golden-derived value is a feature. Inference is pinned to one
thread (same reason as the v2 ranker).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import joblib
import lightgbm as lgb
import numpy as np
from scipy import sparse
from sklearn.feature_extraction.text import HashingVectorizer

from . import mgl_pself_v2_features as F2
from .mgl_pself_features import NUM_COLS

_HV_KEYS = ("analyzer", "ngram_range", "n_features", "alternate_sign", "lowercase", "norm", "token_pattern",
            "binary", "strip_accents")


def _hv(params: dict) -> HashingVectorizer:
    kw = {k: params[k] for k in _HV_KEYS if k in params}
    if "ngram_range" in kw:
        kw["ngram_range"] = tuple(kw["ngram_range"])
    return HashingVectorizer(dtype=np.float64, **kw)


class MglPselfV2Scorer:
    feature_version = F2.FEATURE_VERSION

    def __init__(self, art: dict[str, Any]):
        if art.get("feature_version") != F2.FEATURE_VERSION:
            raise ValueError(f"mgl_pself artifact feature_version={art.get('feature_version')!r} "
                             f"!= runtime {F2.FEATURE_VERSION!r}")
        self.booster = lgb.Booster(model_str=art["booster_model_str"])
        if self.booster.num_feature() != F2.N_FEATURES:
            raise ValueError(f"mgl_pself_v2 artifact has {self.booster.num_feature()} features, "
                             f"expected {F2.N_FEATURES}")
        self.iso_x = np.asarray(art["iso_x"], dtype=np.float64)
        self.iso_y = np.asarray(art["iso_y"], dtype=np.float64)
        u, a = art["url_lr"], art["anchor_lr"]
        self.u_hv = _hv(u["vectorizer"])
        self.u_coef = np.asarray(u["coef"], dtype=np.float64)
        self.u_b = float(u["intercept"])
        self.a_hvs = [_hv(p) for p in a["vectorizers"]]
        self.a_coef = np.asarray(a["coef"], dtype=np.float64)
        self.a_b = float(a["intercept"])
        if self.u_coef.shape[0] != self.u_hv.n_features:
            raise ValueError("url_lr coef size does not match its vectorizer")
        if self.a_coef.shape[0] != sum(v.n_features for v in self.a_hvs):
            raise ValueError("anchor_lr coef size does not match its vectorizers")
        self.metadata = dict(art.get("metadata") or {})

    @classmethod
    def load(cls, path: str | Path) -> "MglPselfV2Scorer":
        return cls(joblib.load(path))

    # -- text models ---------------------------------------------------------------------------
    def url_lr(self, urls: list[str]) -> np.ndarray:
        if not urls:
            return np.zeros(0)
        return self.u_hv.transform([F2.url_text(u) for u in urls]) @ self.u_coef + self.u_b

    def anchor_lr(self, anchors: list[str | None]) -> np.ndarray:
        texts = [F2.norm_anchor(a) for a in anchors]
        out = np.full(len(texts), np.nan)
        idx = [i for i, t in enumerate(texts) if t]
        if idx:
            X = sparse.hstack([v.transform([texts[i] for i in idx]) for v in self.a_hvs]).tocsr()
            out[idx] = X @ self.a_coef + self.a_b
        return out

    # -- matrix --------------------------------------------------------------------------------
    def _matrix(self, rows: list[dict]) -> tuple[sparse.csr_matrix, list[int]]:
        base = [F2.base_row(r) for r in rows]
        ok = [i for i, b in enumerate(base) if b is not None]
        ulr = self.url_lr([rows[i]["url"] for i in ok])
        alr = self.anchor_lr([rows[i].get("anchor_text") for i in ok])
        data, ri, ci = [], [], []
        n_num = len(NUM_COLS)
        for r, i in enumerate(ok):
            num, toks = base[i]
            # zeros stay implicit (as in the trainer's csr_matrix); NaN is stored explicitly = missing
            for j, v in enumerate(num):
                if v:
                    data.append(v); ri.append(r); ci.append(j)
            for t in toks:
                data.append(1.0); ri.append(r); ci.append(n_num + t)
            extra = [ulr[r]] + F2.anchor_hand(rows[i]["url"], rows[i].get("anchor_text")) + [alr[r]]
            for j, v in enumerate(extra):
                if v:
                    data.append(v); ri.append(r); ci.append(F2.COL_U_LR + j)
        X = sparse.csr_matrix((np.asarray(data, np.float32), (ri, ci)), shape=(len(ok), F2.N_FEATURES))
        return X, ok

    def raw_many_rows(self, rows: list[dict]) -> np.ndarray:
        """Raw model probability per row; unparsable URLs score 0."""
        out = np.zeros(len(rows))
        if not rows:
            return out
        X, ok = self._matrix(rows)
        if ok:
            out[ok] = self.booster.predict(X, num_threads=1)
        return out

    def score_many_rows(self, rows: list[dict]) -> list[float]:
        """url_score values (raw probabilities, see module doc)."""
        return [float(x) for x in self.raw_many_rows(rows)]

    def calibrated_many_rows(self, rows: list[dict]) -> list[float]:
        raw = self.raw_many_rows(rows)
        return [float(x) for x in np.interp(raw, self.iso_x, self.iso_y)]

    def score_many(self, urls: list[str]) -> list[float]:
        """URL-only interface (no inlink/anchor/parent known yet)."""
        return self.score_many_rows([{"url": u, "inlink_count_approx": 1} for u in urls])


def load_mgl_scorer(path: str | Path):
    """Load a v1 (MglPselfScorer) or v2 (MglPselfV2Scorer) artifact by its feature_version."""
    art = joblib.load(path)
    if art.get("feature_version") == F2.FEATURE_VERSION:
        return MglPselfV2Scorer(art)
    from .mgl_pself_runtime import MglPselfScorer
    return MglPselfScorer.load(path)
