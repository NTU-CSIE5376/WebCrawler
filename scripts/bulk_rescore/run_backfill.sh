#!/usr/bin/env bash
# (Re)start a temporary bulk-rescore container: extra golden discovery ranker
# workers that rescore every pending row of domain_score > 0 domains scored
# before a cutoff T, once, with the MGL P_self v2 model. See
# docs/12-bulk-rescore-and-compaction.md before running it.
#
#   scripts/bulk_rescore/run_backfill.sh N T
#     N  number of workers (1..128). Ramp 1 -> 4 -> 16 -> 32, 1-2 h per step.
#     T  cutoff, ISO timestamp with zone, e.g. 2026-12-01T06:54:00+00:00.
#        Keep the SAME T for every restart: rows scored before T are rescored
#        once, rows scored at/after T are left alone.
#
# Environment (all optional except DSN and IMAGE):
#   DSN        SQLAlchemy DSN of the YSQL endpoint to use, normally the tserver
#              on this host (postgresql+psycopg2://yugabyte:yugabyte@HOST:PORT/crawlerdb)
#   IMAGE      scheduler_control image built from this checkout:
#              docker build -f containers/scheduler_control/Dockerfile -t <image> .
#   NAME       container name (default bulk-rescore). One container per NAME.
#   FIRST_ID   first worker id (default 16). Every worker visits every shard; ids
#              only stagger the starting shard. Keep ids out of the production
#              range (0..num_workers-1) so log lines can be told apart.
#   REPO       checkout mounted read-only at /app (default: this repository).
#              It must hold artifacts/<MGL_ARTIFACT>.
#   MGL_ARTIFACT  file under artifacts/ (default mgl_pself_v2.joblib)
#   MIN_DLOGIT score_change_min_dlogit (default 0.1)
#   STATEMENT_TIMEOUT_SEC  per statement (default 30)
#   STATE_DIR  generated config and saved logs (default ~/bulk-rescore/$NAME)
#   FORCE=1    start even when preflight.sh finds a problem
# Stop: docker stop -t 60 $NAME   (graceful; see the runbook for why)
#
# Restart: an existing container named $NAME is replaced only when its labels
# show this script started it for the same STATE_DIR. It is stopped gracefully
# and removed without -f; if the stop fails or it is still running afterwards,
# the script exits and leaves it in place. A container from before these labels
# existed must be stopped and removed by hand once.
set -euo pipefail

usage() { sed -n '2,13p' "$0" >&2; exit 2; }
N="${1:-}"; T="${2:-}"
[[ -n "$N" && -n "$T" ]] || usage
[[ "$N" =~ ^[0-9]+$ && "$N" -ge 1 && "$N" -le 128 ]] || { echo "N must be 1..128" >&2; exit 2; }
date -d "$T" >/dev/null 2>&1 || { echo "T is not a timestamp: $T" >&2; exit 2; }
[[ "$T" =~ (Z|[+-][0-9]{2}:?[0-9]{2})$ ]] || { echo "T needs an explicit zone (Z or +00:00): $T" >&2; exit 2; }
: "${DSN:?set DSN (YSQL endpoint, normally the tserver on this host)}"
: "${IMAGE:?set IMAGE (scheduler_control image built from this checkout)}"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="${REPO:-$(cd "$HERE/../.." && pwd)}"
NAME="${NAME:-bulk-rescore}"
FIRST_ID="${FIRST_ID:-16}"
MGL_ARTIFACT="${MGL_ARTIFACT:-mgl_pself_v2.joblib}"
STATE_DIR="${STATE_DIR:-$HOME/bulk-rescore/$NAME}"
TOTAL=$((FIRST_ID + N))

[[ -f "$REPO/artifacts/$MGL_ARTIFACT" ]] || { echo "missing $REPO/artifacts/$MGL_ARTIFACT" >&2; exit 1; }
[[ -f "$REPO/containers/scheduler_control/scorer/main.py" ]] || { echo "$REPO is not a WebCrawler checkout" >&2; exit 1; }

OWNER_LABEL=bulk_rescore.runner
STATE_LABEL=bulk_rescore.state_dir
OWNER="run_backfill.sh"
# Refuse a name collision before anything else: never touch a container this
# runner did not start.
EXISTING=0
if docker inspect "$NAME" >/dev/null 2>&1; then
  EXISTING=1
  labels=$(docker inspect -f "{{index .Config.Labels \"$OWNER_LABEL\"}}|{{index .Config.Labels \"$STATE_LABEL\"}}" "$NAME") \
    || { echo "cannot read the labels of existing container $NAME; leaving it in place" >&2; exit 1; }
  if [[ "$labels" != "$OWNER|$STATE_DIR" ]]; then
    echo "container $NAME exists but was not started by $OWNER for $STATE_DIR (labels: '$labels');" \
         "leaving it in place. Stop and remove it by hand, or use another NAME." >&2
    exit 1
  fi
fi

DSN="$DSN" "$HERE/preflight.sh"

mkdir -p "$STATE_DIR/logs"
# Only the two sections scorer/main.py reads. The backfill-specific keys are
# passed as env below, so they show up in `docker inspect`.
cat > "$STATE_DIR/control.yaml" <<EOF
postgres:
  dsn: "$DSN"
golden_discovery_ranker_v1:
  enabled: true
  total_shards: 256
  num_workers: $TOTAL
  batch_size: 1000
  scan_interval_sec: 60
  max_batches_per_shard: 4
  statement_timeout_sec: ${STATEMENT_TIMEOUT_SEC:-30}
  domain_priority_steering_enabled: true
EOF
cat > "$STATE_DIR/supervisord.conf" <<EOF
[supervisord]
nodaemon=true
logfile=/dev/null
pidfile=/tmp/supervisord.pid

[program:golden_discovery_ranker_v1]
directory=/app
process_name=%(program_name)s_%(process_num)02d
command=python -m containers.scheduler_control.scorer.main --config /state/control.yaml --worker-id %(process_num)d
numprocs=$N
numprocs_start=$FIRST_ID
environment=PYTHONPATH="/app",OMP_NUM_THREADS="1",OPENBLAS_NUM_THREADS="1",MKL_NUM_THREADS="1"
autostart=true
autorestart=unexpected
exitcodes=0
startsecs=0
startretries=20
stopsignal=TERM
stopwaitsecs=30
killasgroup=true
stopasgroup=true
stdout_logfile=/dev/stdout
stderr_logfile=/dev/stderr
stdout_logfile_maxbytes=0
stderr_logfile_maxbytes=0
EOF

if ((EXISTING)); then
  # Keep the previous run's log before the container is replaced.
  docker logs "$NAME" > "$STATE_DIR/logs/run_$(date -u +%Y%m%dT%H%M%SZ).log" 2>&1 || true
  # Graceful stop: supervisord sends TERM and waits, instead of dropping every
  # DB session at once. Never fall back to a forced removal.
  docker stop -t 60 "$NAME" >/dev/null \
    || { echo "docker stop $NAME failed; leaving it in place, nothing started" >&2; exit 1; }
  running=$(docker inspect -f '{{.State.Running}}' "$NAME") \
    || { echo "cannot read the state of $NAME after stop; nothing started" >&2; exit 1; }
  [[ "$running" == "false" ]] \
    || { echo "$NAME still running after docker stop (Running=$running); nothing started" >&2; exit 1; }
  docker rm "$NAME" >/dev/null || { echo "docker rm $NAME failed; nothing started" >&2; exit 1; }
fi

# MGL-only: the legacy artifact path does not exist on purpose, so the ranker
# logs legacy_scorer.disabled reason=mgl_only and can never write legacy scores.
docker run -d --name "$NAME" --restart unless-stopped --network host \
  --label "$OWNER_LABEL=$OWNER" --label "$STATE_LABEL=$STATE_DIR" \
  --log-driver json-file --log-opt max-size=200m --log-opt max-file=5 \
  -v "$REPO":/app:ro -v "$STATE_DIR":/state:ro \
  -e GOLDEN_DISCOVERY_RANKER_V1_ENABLED=true \
  -e GOLDEN_DISCOVERY_RANKER_V1_WORKERS="$TOTAL" \
  -e GOLDEN_DISCOVERY_RANKER_V1_ARTIFACT=/app/artifacts/no-legacy-model.joblib \
  -e GOLDEN_DISCOVERY_RANKER_V1_DOMAIN_PRIORITY_STEERING_ENABLED=true \
  -e GOLDEN_DISCOVERY_RANKER_V1_MGL_LIVE_ENABLED=true \
  -e GOLDEN_DISCOVERY_RANKER_V1_MGL_SHADOW_ENABLED=false \
  -e GOLDEN_DISCOVERY_RANKER_V1_MGL_SHADOW_ARTIFACT="/app/artifacts/$MGL_ARTIFACT" \
  -e GOLDEN_DISCOVERY_RANKER_V1_RESCORE_BEFORE="$T" \
  -e GOLDEN_DISCOVERY_RANKER_V1_MIN_AGE_DAYS=0 \
  -e GOLDEN_DISCOVERY_RANKER_V1_SCORE_CHANGE_MIN_DLOGIT="${MIN_DLOGIT:-0.1}" \
  "$IMAGE" /usr/bin/supervisord -n -c /state/supervisord.conf >/dev/null

echo "started $NAME: workers $FIRST_ID..$((TOTAL - 1)) (N=$N), T=$T, image=$IMAGE"
echo "check: docker logs $NAME 2>&1 | grep -E 'legacy_scorer|mgl_live[._]|rescore_gate' | head"
echo "rates: NAME=$NAME $HERE/lograte.sh 30m"
