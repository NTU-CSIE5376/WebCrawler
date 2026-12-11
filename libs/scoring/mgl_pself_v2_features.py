"""Feature rows for the MGL P_self v2 ranker (frontier lane, fetch-free).

Layout must match the offline trainer exactly (fable-crawl-selection `scripts/s16_prod.py`):
  [0, 33)            v1 numeric columns: 22 URL-shape + 11 link (mgl_pself_features.NUM_COLS)
  [33, 33 + 2^14)    v1 hashed path/query tokens
  33 + 2^14          u_lr : URL char 3-5 gram logistic regression score
  next 10            anchor shape (HAND), NaN when the anchor is empty
  last               a_lr : anchor char 2-4 gram + word 1-2 gram logistic regression score, NaN when empty

The two text models are linear, so the artifact stores them as plain coefficient vectors plus the
HashingVectorizer parameters; no sklearn estimator is unpickled. Nothing here reads golden data,
url_score or domain_score.
"""
from __future__ import annotations

import math
import re
from urllib.parse import unquote

from .mgl_pself_features import NHASH, NUM_COLS, _link, _lex, _split, _tokens

FEATURE_VERSION = "mgl_pself_v2"
HAND = ["a_has_digit", "a_digit_frac", "a_numeric", "a_cjk_frac", "a_title_frac", "a_sep", "a_is_url",
        "a_ws_noise", "a_slug_jacc", "a_slug_hits"]
COL_U_LR = len(NUM_COLS) + NHASH
COL_HAND = COL_U_LR + 1
COL_A_LR = COL_HAND + len(HAND)
N_FEATURES = COL_A_LR + 1

WORD_RE = re.compile(r"\w+", re.U)
CJK_RE = re.compile(r"[぀-ヿ㐀-鿿가-힯]")
SEP_RE = re.compile(r"[|:–—»›]| - ")
NAN = float("nan")


def norm_anchor(anchor: str | None) -> str:
    """Text fed to the anchor LR."""
    return " ".join((anchor or "").lower().split())[:200]


def url_text(url: str) -> str:
    """Text fed to the URL LR: unquoted path + '?' + query, lowercased, first 160 chars."""
    p = _split(url)
    return "" if p is None else unquote((p.path or "") + "?" + (p.query or "")).lower()[:160]


def _toks(text: str) -> set[str]:
    """Word tokens; CJK runs become character bigrams (no segmenter)."""
    out: set[str] = set()
    for w in WORD_RE.findall(text.lower()):
        if CJK_RE.search(w):
            out.update(w[i:i + 2] for i in range(max(len(w) - 1, 1)))
        elif len(w) > 1 and not w.isdigit():
            out.add(w)
    return out


def _url_toks(url: str) -> set[str]:
    p = _split(url)
    if p is None:
        return set()
    return _toks(unquote(p.path or "").replace("-", " ").replace("_", " ") + " " + unquote(p.query or ""))


def anchor_hand(url: str, anchor: str | None) -> list[float]:
    s = " ".join((anchor or "").split())
    if not s:
        return [NAN] * len(HAND)
    n = len(s)
    nd = sum(c.isdigit() for c in s)
    words = s.split()
    at, ut = _toks(s), _url_toks(url)
    inter = len(at & ut)
    vals = [nd > 0, nd / n, s.replace(" ", "").replace(".", "").replace(",", "").isdigit(),
            len(CJK_RE.findall(s)) / n, sum(w[:1].isupper() for w in words) / len(words), bool(SEP_RE.search(s)),
            s.lower().startswith(("http", "www.")), ("\n" in (anchor or "")) or ("  " in (anchor or "")),
            inter / max(len(at | ut), 1), inter]
    return [float(v) for v in vals]


def base_row(row: dict) -> tuple[list[float], set[int]] | None:
    """v1 numeric columns + token columns (offset from len(NUM_COLS)); None for an unparsable URL."""
    url = row["url"]
    p = _split(url)
    if p is None:
        return None
    num = _lex(url, p) + _link(p, row.get("inlink_count_approx"), row.get("inlink_count_external"),
                               row.get("anchor_text"), row.get("discovery_source_type"),
                               row.get("discovered_from"))
    return [float(x) for x in num], _tokens(p)


def is_finite(x: float) -> bool:
    return not (isinstance(x, float) and math.isnan(x))
