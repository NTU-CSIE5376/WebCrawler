"""Read-only progress of a bulk rescore, from a 1/2048 hash sample of every shard.

    python scripts/bulk_rescore/progress.py T [--dsn DSN] [--out progress.jsonl]

Counts pending rows (should_crawl, url_score NULL or <= 1, first_seen < T) per
domain_score tier in 8 small yb_hash_code ranges per shard, and how many of
them were (re)scored at or after T. Counts are scaled by 2048. One run reads
every shard once (a few minutes); with --out it resumes per shard.

The sample is spread over the hash space on purpose: a hash-ordered sweep
finishes the start of the space first, so a single range there overstates
progress. Each range is its own statement: an OR of hash ranges is not a range
scan on YugabyteDB.

DSN: --dsn or $CRAWLERDB_DSN, libpq or SQLAlchemy form
(postgresql+psycopg2://user:pass@host:port/crawlerdb). Use a read-only path:
this script only runs SELECTs, with a 5-minute statement timeout.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

SCALE = 2048
RANGES = [(k * 8192 + 1234, k * 8192 + 1238) for k in range(8)]  # 8 x 4 / 65536 = 1/2048

SHARD_SQL = """
SELECT domain_id,
       count(*) AS pending,
       count(*) FILTER (WHERE url_score_updated_at >= %s::timestamptz) AS done
FROM url_state_current_{shard:03d}
WHERE yb_hash_code(url) >= %s AND yb_hash_code(url) < %s
  AND should_crawl AND (url_score IS NULL OR url_score <= 1)
  AND first_seen < %s::timestamptz
GROUP BY domain_id
"""


def libpq_dsn(dsn: str) -> str:
    """Accept the SQLAlchemy form used in the service configs."""
    scheme, sep, rest = dsn.partition("://")
    return f"postgresql://{rest}" if sep and scheme.startswith("postgresql+") else dsn


def tier_counts(domain_rows, domain_score: dict) -> dict[str, list[int]]:
    """{domain_score tier: [pending, done]} from (domain_id, pending, done) rows.

    Domains without a domain_state row count as tier 0.0.
    """
    agg: dict[str, list[int]] = {}
    for domain_id, pending, done in domain_rows:
        tier = str(round(float(domain_score.get(domain_id) or 0), 3))
        a = agg.setdefault(tier, [0, 0])
        a[0] += int(pending)
        a[1] += int(done)
    return agg


def scan_shard(cur, shard: int, t: str) -> dict[str, list[int]]:
    per_domain: dict[int, list[int]] = {}
    for lo, hi in RANGES:
        cur.execute(SHARD_SQL.format(shard=shard), (t, lo, hi, t))
        for domain_id, pending, done in cur.fetchall():
            c = per_domain.setdefault(domain_id, [0, 0])
            c[0] += pending
            c[1] += done
    cur.execute("SELECT domain_id, domain_score FROM domain_state WHERE shard_id = %s AND domain_id = ANY(%s)",
                (shard, list(per_domain)))
    return tier_counts(((d, p, dn) for d, (p, dn) in per_domain.items()), dict(cur.fetchall()))


def summarize(results: dict[int, dict[str, list[int]]], t: str) -> list[str]:
    total: dict[float, list[int]] = {}
    for agg in results.values():
        for tier, (pending, done) in agg.items():
            a = total.setdefault(float(tier), [0, 0])
            a[0] += pending
            a[1] += done
    m = SCALE / 1e6
    lines = [f"T={t}  shards={len(results)}/256  (rows in millions, x{SCALE} sample)"]
    for tier in sorted(total, reverse=True):
        pending, done = total[tier]
        lines.append(f"domain_score={tier}: pending {pending * m:,.1f}M  scored since T {done * m:,.1f}M "
                     f"({done / max(pending, 1):.1%})")
    for label, keep in (("domain_score>0", lambda k: k > 0), ("domain_score=0/none", lambda k: k <= 0)):
        pending = sum(v[0] for k, v in total.items() if keep(k))
        done = sum(v[1] for k, v in total.items() if keep(k))
        lines.append(f"{label}: {done * m:,.1f}M / {pending * m:,.1f}M ({done / max(pending, 1):.1%})")
    return lines


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("t", help="backfill cutoff T (ISO timestamp with zone), the same T as run_backfill.sh")
    ap.add_argument("--dsn", default=os.environ.get("CRAWLERDB_DSN"))
    ap.add_argument("--out", type=Path, help="jsonl of per-shard results; an existing file is resumed")
    a = ap.parse_args(argv)
    if not a.dsn:
        ap.error("--dsn or CRAWLERDB_DSN is required")
    import psycopg2

    results: dict[int, dict[str, list[int]]] = {}
    if a.out and a.out.exists():
        for line in a.out.open():
            r = json.loads(line)
            results[r["shard"]] = r["agg"]
    conn = None
    for shard in range(256):
        if shard in results:
            continue
        for attempt in range(5):
            try:
                if conn is None:
                    conn = psycopg2.connect(libpq_dsn(a.dsn), options="-c statement_timeout=300000")
                    conn.set_session(readonly=True, autocommit=True)
                results[shard] = scan_shard(conn.cursor(), shard, a.t)
                if a.out:
                    with a.out.open("a") as f:
                        f.write(json.dumps({"shard": shard, "agg": results[shard]}) + "\n")
                break
            except Exception as e:  # transient YB errors: reconnect and retry the shard
                print(f"shard {shard} retry {attempt}: {str(e).splitlines()[0]}", file=sys.stderr, flush=True)
                conn = None
                time.sleep(5)
    print("\n".join(summarize(results, a.t)))
    return 0 if len(results) == 256 else 1


if __name__ == "__main__":
    sys.exit(main())
