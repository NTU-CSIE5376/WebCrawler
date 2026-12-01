"""When is a recomputed url_score worth writing, and when does a row's model input change enough to rescore?

Shared by the background ranker and the ingestor's write-time rescoring (MGL P_self v2).

Write rule: write the new score when the row has never been scored, or when the score moved by at least
`min_dlogit` in log-odds. A smaller move keeps the stored url_score, so the offerer's url_score index entry
is not rewritten (on YugabyteDB every rewrite leaves a tombstone). min_dlogit <= 0 always writes.
Measured on the frontier sample (fable-crawl-selection reports/s17, s18): with the rescore gate below,
min_dlogit = 0.1 skips 2-4% of triggered writes and leaves within-domain pair order unchanged for 95.7% of
pairs (2.8% of pairs already differ from the gate alone; a model change moves 26%).

Rescore gate: the MGL inputs that change after insert are the inlink counters and the parent. The model
reads log1p(inlink), so a rescore is triggered when floor(log2(n + 1)) of either counter increases (n = 1, 3,
7, 15, ...) or the parent changes. Inlink growth inside a bucket is not rescored.
"""
from __future__ import annotations

import math
from typing import Optional

EPS = 1e-7


def logit(p: float) -> float:
    p = min(max(float(p), EPS), 1.0 - EPS)
    return math.log(p / (1.0 - p))


def should_write(old_score: Optional[float], old_scored: bool, new_score: float, min_dlogit: float) -> bool:
    """old_scored = the row has a model score (url_score_updated_at IS NOT NULL)."""
    if not old_scored or old_score is None or min_dlogit <= 0:
        return True
    return abs(logit(new_score) - logit(old_score)) >= min_dlogit


def _bucket(n: Optional[int]) -> int:
    return int(math.floor(math.log2(max(int(n or 0), 0) + 1)))


def inputs_changed(old_inlink: Optional[int], new_inlink: Optional[int], old_ext: Optional[int],
                   new_ext: Optional[int], parent_changed: bool) -> bool:
    """True when the MGL inputs moved enough to rescore an existing row."""
    return (parent_changed or _bucket(new_inlink) > _bucket(old_inlink) or _bucket(new_ext) > _bucket(old_ext))
