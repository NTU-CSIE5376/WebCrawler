"""Write-time rescoring for the MGL P_self v2 ranker (pure logic, no DB).

When a discovery upsert hits an existing frontier row, the ingestor already knows the row's stored model
inputs (one lookup it does anyway) and the increments it is about to add. It rebuilds the post-upsert inputs
here, rescores only when they moved past the rescore gate (libs.scoring.score_update.inputs_changed), and
writes the new url_score inside the same upsert only when it moved by at least min_dlogit. So the
background ranker no longer needs a TTL pass, and an unchanged score never rewrites the offerer's
url_score index entry.

The merge mirrors the upsert's ON CONFLICT clause: counters add, anchor_text keeps the first non-null value,
and the parent switches only to a strictly higher parent_page_score (NULL ranks lowest).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from libs.ipc.new_link_record import SOURCE_NATURAL
from libs.scoring.score_update import inputs_changed

EXISTING_COLUMNS = ("url", "inlink_count_approx", "inlink_count_external", "anchor_text", "discovered_from",
                    "discovery_source_type", "parent_page_score", "url_score",
                    "url_score_updated_at IS NOT NULL", "source", "should_crawl")


@dataclass(frozen=True)
class ExistingRow:
    inlink: Optional[int]
    ext: Optional[int]
    anchor: Optional[str]
    discovered_from: Optional[str]
    dst: Optional[int]
    parent_page_score: Optional[float]
    url_score: Optional[float]
    scored: bool
    source: Optional[int]
    should_crawl: Optional[bool]

    @classmethod
    def from_db(cls, row: tuple) -> tuple[str, "ExistingRow"]:
        return row[0], cls(*row[1:])


def eligible(old: ExistingRow, rec: dict) -> bool:
    """Natural frontier rows only: never inject/manual (url_score > 1), crawler priorities, or crawled rows."""
    return (rec.get("url_priority") is None
            and (old.source or SOURCE_NATURAL) == SOURCE_NATURAL
            and old.should_crawl is not False
            and (old.url_score is None or old.url_score <= 1.0))


def merge(url: str, old: ExistingRow, rec: dict) -> tuple[dict, bool]:
    """(post-upsert model inputs, parent changed?) for an existing row receiving `rec`."""
    new_pps = rec.get("parent_page_score")
    switch = new_pps is not None and (old.parent_page_score is None or new_pps > old.parent_page_score)
    parent = rec.get("discovered_from") if switch else old.discovered_from
    dst = rec.get("discovery_source_type") if switch else old.dst
    merged = {
        "url": url,
        "inlink_count_approx": int(old.inlink or 0) + int(rec.get("inlink_count_approx", 0)),
        "inlink_count_external": int(old.ext or 0) + int(rec.get("inlink_count_external", 0)),
        "anchor_text": old.anchor if old.anchor is not None else (rec.get("anchor_text") or None),
        "discovered_from": parent,
        "discovery_source_type": dst,
    }
    changed = switch and (parent != old.discovered_from or dst != old.dst)
    return merged, changed


def plan(existing: dict[str, ExistingRow], recs: list[dict]) -> list[dict]:
    """Merged inputs of the existing rows that need a rescore, in `recs` order."""
    out = []
    for rec in recs:
        old = existing.get(rec["url"])
        if old is None or not eligible(old, rec):
            continue
        merged, parent_changed = merge(rec["url"], old, rec)
        if inputs_changed(old.inlink, merged["inlink_count_approx"], old.ext, merged["inlink_count_external"],
                          parent_changed):
            out.append(merged)
    return out
