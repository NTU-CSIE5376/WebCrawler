#!/usr/bin/env bash
# Summarise a bulk-rescore container's ranker logs over a window (default 1h).
#   NAME=bulk-rescore scripts/bulk_rescore/lograte.sh [since]    e.g. 30m
# Prints batches, rows, writes, average batch time, statement timeouts, errors
# and which model scored. A healthy MGL run shows models={'mgl': ...} only.
set -euo pipefail
SINCE="${1:-1h}"
docker logs --since "$SINCE" "${NAME:-bulk-rescore}" 2>&1 | python3 -c '
import json, sys
n = rows = writes = unchanged = timeouts = errors = 0
dur = 0.0
models = {}
for line in sys.stdin:
    try:
        r = json.loads(line)
    except ValueError:
        continue
    ev = r.get("event", "")
    if ev.endswith(".score_batch"):
        n += 1
        rows += int(r.get("scored_urls", 0))
        writes += int(r.get("score_writes", 0))
        unchanged += int(r.get("score_unchanged", 0))
        dur += float(r.get("duration_s", 0))
        models[r.get("model")] = models.get(r.get("model"), 0) + 1
    elif ev.endswith(".statement_timeout"):
        timeouts += 1
    elif ev.endswith("_error") or ev.endswith(".error"):
        errors += 1
        print("ERROR", line.strip()[:300])
print(f"window={sys.argv[1]} batches={n} rows={rows:,} writes={writes:,} unchanged={unchanged:,}")
print(f"avg batch {dur / max(n, 1):.1f}s  statement_timeouts={timeouts}  errors={errors}  models={models}")
' "$SINCE"
