#!/usr/bin/env bash
# Read-only checks before a bulk rescore starts or restarts. run_backfill.sh
# runs it; it can also run on its own. Exit 0 = ok, 1 = refuse to start.
# See docs/12-bulk-rescore-and-compaction.md for what each check prevents.
#
#   1. pause marker   $PAUSE_MARKER exists (default ~/bulk-rescore/PAUSED)
#   2. tserver fds    this host's yb-tserver uses >= FD_MAX_PCT (50) % of its
#                     open-file limit
#   3. WAL segments   this host's tserver holds >= WAL_MAX (150000) WAL segments
#   4. connections    the DSN endpoint has >= CONN_MAX_PCT (66) % of
#                     max_connections in use (needs DSN; skipped when DSN is
#                     unset)
#   5. production TTL the production ranker's latest rescore_gate in Loki shows
#                     rescore_ttl_days > 0 (needs LOKI_URL; prints a warning and
#                     passes when LOKI_URL is unset)
#
# A configured check fails closed: when DSN or LOKI_URL is set but the reading
# is missing or invalid (query failed, timeout, bad JSON, no rescore_gate line),
# that is a problem like any other and only FORCE=1 starts anyway.
#
# Environment: DSN, LOKI_URL (e.g. http://HOST:3100), LOKI_SELECTOR (default
# {service="golden_discovery_ranker_v1"}), YB_CONTAINER (default yugabyte),
# YB_WAL_DIR (default /data/data/yb-data/tserver/wals), FORCE=1 (report but
# pass). Test hooks replace a reading: PREFLIGHT_FDS + PREFLIGHT_FD_LIMIT,
# PREFLIGHT_WAL, PREFLIGHT_CONNS + PREFLIGHT_MAX_CONNS, PREFLIGHT_TTL.
set -uo pipefail

YB_CONTAINER="${YB_CONTAINER:-yugabyte}"
YB_WAL_DIR="${YB_WAL_DIR:-/data/data/yb-data/tserver/wals}"
PAUSE_MARKER="${PAUSE_MARKER:-$HOME/bulk-rescore/PAUSED}"
FD_MAX_PCT="${FD_MAX_PCT:-50}"
WAL_MAX="${WAL_MAX:-150000}"
CONN_MAX_PCT="${CONN_MAX_PCT:-66}"
LOKI_SELECTOR="${LOKI_SELECTOR:-{service=\"golden_discovery_ranker_v1\"\}}"

problems=()
notes=()
is_int() { [[ "$1" =~ ^[0-9]+$ ]]; }

# 1. pause marker
if [[ -f "$PAUSE_MARKER" ]]; then
  problems+=("paused: $(head -c 300 "$PAUSE_MARKER") (remove $PAUSE_MARKER to resume)")
fi

# 2. tserver fds
if [[ -n "${PREFLIGHT_FDS:-}" ]]; then
  fds="$PREFLIGHT_FDS"; limit="${PREFLIGHT_FD_LIMIT:-}"
else
  read -r fds limit < <(timeout 60 docker exec -u 0 "$YB_CONTAINER" sh -c \
    'p=$(pgrep -f bin/yb-tserver | head -1); echo $(ls /proc/$p/fd | wc -l) $(awk "/open files/{print \$4}" /proc/$p/limits)' \
    2>/dev/null) || true
fi
if is_int "${fds:-}" && is_int "${limit:-}" && ((limit > 0)); then
  pct=$((fds * 100 / limit))
  ((pct >= FD_MAX_PCT)) && problems+=("tserver fds ${pct}% ($fds/$limit) >= ${FD_MAX_PCT}%")
  notes+=("fds ${pct}%")
else
  problems+=("cannot read tserver fds from container $YB_CONTAINER (got '${fds:-}' '${limit:-}')")
fi

# 3. WAL segments
if [[ -n "${PREFLIGHT_WAL:-}" ]]; then
  wal="$PREFLIGHT_WAL"
else
  wal=$(timeout 300 docker exec -u 0 "$YB_CONTAINER" sh -c \
    "find '$YB_WAL_DIR' -name 'wal-*' | wc -l" 2>/dev/null) || true
fi
if is_int "${wal:-}"; then
  ((wal >= WAL_MAX)) && problems+=("$wal WAL segments >= $WAL_MAX (WAL is not being garbage-collected)")
  notes+=("wal $wal")
else
  problems+=("cannot count WAL segments in $YB_WAL_DIR (got '${wal:-}')")
fi

# 4. connections on the DSN endpoint. conn_checked=1 once the check is
# configured; from then on a missing or invalid reading is a problem.
conn_checked=0
if [[ -n "${PREFLIGHT_CONNS:-}" ]]; then
  conn_checked=1
  conns="$PREFLIGHT_CONNS"; max_conns="${PREFLIGHT_MAX_CONNS:-}"
elif [[ -n "${DSN:-}" ]]; then
  # postgresql+psycopg2://USER[:PASS]@HOST:PORT/DB
  re='^[a-z0-9+]+://([^:@/]+)(:[^@]*)?@([^:/]+):([0-9]+)/([^?]+)'
  if [[ "$DSN" =~ $re ]]; then
    conn_checked=1
    q() { timeout 60 docker exec "$YB_CONTAINER" /home/yugabyte/bin/ysqlsh -h "${BASH_REMATCH[3]}" \
            -p "${BASH_REMATCH[4]}" -U "${BASH_REMATCH[1]}" -d "${BASH_REMATCH[5]}" -tAc "$1" 2>/dev/null; }
    conns=$(q "SELECT count(*) FROM pg_stat_activity") || true
    max_conns=$(q "SHOW max_connections") || true
  else
    problems+=("cannot parse DSN host/port/user/db")
  fi
fi
if ((conn_checked)); then
  if is_int "${conns:-}" && is_int "${max_conns:-}" && ((max_conns > 0)); then
    cpct=$((conns * 100 / max_conns))
    ((cpct >= CONN_MAX_PCT)) && problems+=("connections ${cpct}% ($conns/$max_conns) >= ${CONN_MAX_PCT}%")
    notes+=("conns $conns/$max_conns")
  else
    problems+=("cannot read connection counts (got '${conns:-}' '${max_conns:-}')")
  fi
fi

# 5. production TTL. ttl_checked=1 once the check is configured; from then on
# an empty reading (curl failure or timeout, invalid JSON, no rescore_gate line
# or no rescore_ttl_days field) is a problem.
ttl_checked=0
if [[ -n "${PREFLIGHT_TTL:-}" ]]; then
  ttl_checked=1
  ttl="$PREFLIGHT_TTL"
elif [[ -n "${LOKI_URL:-}" ]]; then
  ttl_checked=1
  now=$(date +%s)
  ttl=$(curl -fsG --max-time 60 "$LOKI_URL/loki/api/v1/query_range" \
      --data-urlencode "query=$LOKI_SELECTOR |= \"rescore_gate\"" \
      --data-urlencode "start=$(( (now - 7 * 86400) ))000000000" --data-urlencode "end=${now}000000000" \
      --data-urlencode "limit=1" --data-urlencode "direction=backward" 2>/dev/null \
    | python3 -c 'import json,sys
r=json.load(sys.stdin)["data"]["result"]
v=sorted((x for s in r for x in s["values"]), reverse=True)
print(json.loads(v[0][1]).get("rescore_ttl_days","") if v else "none")' 2>/dev/null) || true
else
  ttl=""
  echo "preflight: WARNING LOKI_URL unset, production rescore_ttl_days not checked; confirm it is 0 by hand" >&2
fi
if ((ttl_checked)); then
  if [[ "$ttl" == "0" ]]; then
    notes+=("prod ttl 0")
  elif is_int "$ttl"; then
    problems+=("production ranker runs rescore_ttl_days=$ttl: it rescores rows again and, with a different model, overwrites the backfill")
  else
    problems+=("cannot read the production rescore_gate from Loki (got '$ttl')")
  fi
fi

if ((${#problems[@]})); then
  printf 'preflight: %s\n' "${problems[@]}" >&2
  if [[ "${FORCE:-0}" == 1 ]]; then
    echo "preflight: FORCE=1, continuing anyway" >&2
    exit 0
  fi
  echo "preflight: refusing to start (FORCE=1 to override)" >&2
  exit 1
fi
echo "preflight ok (${notes[*]})" >&2
