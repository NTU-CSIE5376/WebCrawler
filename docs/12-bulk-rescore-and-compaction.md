# 12. Bulk Rescore and Index Compaction

How to rescore a large part of the frontier at once (for example after a scoring
model change) and how to clean up the index tombstones a bulk rewrite leaves.
Based on the MGL P_self v2 backfill of 2026-12-01..04 (~3.7 B pending rows of
`domain_score > 0` domains, plus ~1 B rows in `domain_score = 0` /
unregistered domains) and the index compaction of 2026-12-06.

Tools:

| tool | where it runs | what |
|---|---|---|
| `scripts/bulk_rescore/run_backfill.sh N T` | a DB host with Docker | extra ranker workers in container `$NAME`, `rescore_before=T`, MGL-only |
| `scripts/bulk_rescore/preflight.sh` | same host (run_backfill.sh calls it) | refuses to start on high tserver fds, WAL build-up, connections, or a production TTL > 0 |
| `scripts/bulk_rescore/lograte.sh [since]` | same host | batches, rows/h, batch time, timeouts, errors, models from `docker logs` |
| `scripts/bulk_rescore/progress.py T` | anywhere with read access | share of pending rows scored since T, per domain_score tier (1/2048 sample) |
| `scripts/yb_compact.py` | a host with the `yugabyte` container | throttled, resumable `compact_table_by_id` over per-shard index families |

## 12.1 When the production ranker is enough

Since #168 the production ranker scores new links at write time and runs in
`unscored_only` mode (`rescore_ttl_days: 0`, see
[11-production-config-alignment.md](./11-production-config-alignment.md)).
It does not rescore old rows. A bulk rescore is needed only when stored
scores must change: a new model or a feature-version change.

The upstream ranker already does the work. `rescore_before: T` rescores every
pending row of `domain_score > 0` domains that was scored before T (or never),
once; rows scored at or after T drop out. `run_backfill.sh` only adds workers
with that setting, so the production deployment stays unchanged.

## 12.2 Order of operations

1. **New links first.** Deploy the new model to ingest write-time scoring and to
   the production ranker. From then on every new score uses the new model, and
   the switch time is the cutoff T.
2. **No TTL during the backfill.** The production ranker must not run a TTL
   (`rescore_ttl_days: 0`). A TTL running the old model rewrites backfilled rows
   (on 2026-12-01 a 5-day TTL would have undone the backfill). Even with the same
   model, a TTL rewrites `url_score_updated_at` on every row it visits.
   `preflight.sh` checks the latest production `rescore_gate` in Loki
   (`LOKI_URL`).
3. **Pick T once.** Use the switch time with an explicit zone. Keep the same T
   for every restart: changing it re-queues rows already done.
4. **Preflight, then ramp.**
   - Start with `run_backfill.sh 1 "$T"`. Check that `legacy_scorer.disabled
     reason=mgl_only`, `mgl_live.enabled` and `rescore_gate mode=before` appear
     in `docker logs`, and that `lograte.sh 30m` shows only the new model and
     `errors=0`.
   - Then go to 4, 16 and 32 workers, 1–2 h per step.
   - Step back when rows/h stops growing, timeouts climb, ingest lag rises,
     `/data` passes 85 %, or the endpoint has more than about 2/3 of
     `max_connections` in use.
   - On 2026-12-01: 1 worker ≈ 0.7 M rows/h, 32 workers ≈ 24.5 M rows/h
     against the tserver on the same host.
5. **Watch WAL and fds every few hours** (section 12.4). Track progress daily
   with `progress.py "$T" --out progress_$(date +%m%d).jsonl`.
6. **Finish.**
   - `docker stop -t 60 $NAME`. Stop gracefully: supervisord stops the workers
     one by one, so their DB sessions close in order; on 2026-12-01 dropping
     every session at once coincided with a tserver crash.
   - Leave the production ranker in `unscored_only`.
   - Compact the score indexes (section 12.5).

```bash
# on the DB host, from a checkout of main with artifacts/mgl_pself_v2.joblib
docker build -f containers/scheduler_control/Dockerfile -t bulk-rescore:$(git rev-parse --short HEAD) .
export DSN=postgresql+psycopg2://yugabyte:yugabyte@<this host>:<ysql port>/crawlerdb
export IMAGE=bulk-rescore:$(git rev-parse --short HEAD) LOKI_URL=http://<loki host>:3100
T=2026-12-01T06:54:00+00:00
scripts/bulk_rescore/run_backfill.sh 1 "$T"
NAME=bulk-rescore scripts/bulk_rescore/lograte.sh 30m
python scripts/bulk_rescore/progress.py "$T" --dsn "$DSN" --out progress_$(date +%m%d).jsonl
```

Point `DSN` at the tserver on the same host. Spread the load over the cluster's
YSQL endpoints, not through the endpoint the production pipeline uses.

## 12.3 Pitfalls seen in 2026-12

| what happened | cause | what to do |
|---|---|---|
| Batch time grew from 3.6 s to 5.7 s over 6 h | Rows rescored oldest-`url_score_updated_at` first leave index tombstones at the front of every domain range of the rescore index; every claim skips them again | Expected on long runs. If it hurts, use the claim cursor branch (section 12.6), or restart the workers after compacting the `v2_rescore` indexes |
| yb-tserver crash loop: `FATAL Too many open files` (12/02–12/03) | WAL segments were not garbage-collected during the bulk write: 479 k segments (89 GB) on one node, fd limit 1,048,576 | Stop the backfill. Before resuming, check fds and WAL count (section 12.4) and resume with fewer workers. Raising nofile and WAL GC settings is a cluster-admin change |
| One domain's date-trap pages took over its crawl budget (weblio.jp `/ranking/.../<date>`, 12/02) | Mixed score scales: rows scored inline by the old model after T (~0.96) outranked rows the backfill had already moved to the new scale (0.01–0.1) | Switch inline scoring to the new model *before* T (step 1). Otherwise also rescore rows first seen in [T, switch end), which the steering backfill does not reach (section 12.6) |
| 18 shards timed out on every visit after the switch (12/03) | `unscored_only` with the LATERAL query on a never-analyzed partial index | Fixed by `unscored_query: hint` (#179) |
| ~1.6 M rows still NULL in `domain_score = 0` domains (12/05) | `rescore_before` and the default unscored search only cover `domain_score > 0` | `unscored_all_domains: true` (#181) drains them in production |
| Bulk write slowed the production pipeline | Extra hash-sweep workers on the same host as the main backfill took CPU (load ~190 on 144 cores) and cut the main backfill from 22.4 k to 20.2 k rows/s | One bulk job per host. Put a second job on another tserver host |
| Index reads stayed slow after the backfill | `v1_selection` saw 84 % obsolete keys per read on 12/06, acct_date 59 %, v2_rescore 40 % | Compact the index families (section 12.5) |
| The backfill did not appear in Loki or Grafana | Loki collects only the production pipeline host | Use `lograte.sh` and `progress.py` |

## 12.4 Health checks during a bulk job

On each tserver host (docker group is enough; `-u 0` reads `/proc` of the tserver):

```bash
docker exec -u 0 yugabyte sh -c 'p=$(pgrep -f bin/yb-tserver | head -1); ls /proc/$p/fd | wc -l; grep "open files" /proc/$p/limits'
docker exec -u 0 yugabyte sh -c 'find /data/data/yb-data/tserver/wals -name "wal-*" | wc -l'
```

- Stop at 50 % of the fd limit, or when the WAL segment count keeps growing for
  hours. 150 k segments is the preflight limit. On 2026-12-06, after the
  backfill, one node held about 8 k.
- `preflight.sh` runs the same two checks on the local node. Run it with `FORCE=1`
  to only see the readings; it then always exits 0.
- A configured check fails closed: with `DSN` set, unreadable connection counts
  block the start; with `LOKI_URL` set, a Loki timeout, invalid JSON or no
  `rescore_gate` line blocks it. Only `FORCE=1` starts anyway.
- `run_backfill.sh` labels its container (`bulk_rescore.runner`,
  `bulk_rescore.state_dir`) and on restart replaces only a container with its
  own labels for the same `STATE_DIR`. It stops it with `docker stop -t 60`,
  removes it without `-f` only after it reports stopped, and exits, leaving the
  container in place, when the stop fails. A container started before the
  labels existed must be stopped and removed by hand once.
- A `PAUSE_MARKER` file (default `~/bulk-rescore/PAUSED`) blocks every start.
  An external guard can create it.

## 12.5 Index compaction after a bulk rewrite

A bulk rescore rewrites `url_score` / `url_score_updated_at` on billions of
rows. The per-shard indexes on those columns keep the old keys as tombstones
until a full compaction:

- `idx_url_state_current_NNN_golden_discovery_v1_selection`
- `idx_url_state_current_NNN_golden_discovery_v2_rescore`
- `idx_url_event_counter_NNN_acct_date` (accounting)

Background compaction had not removed them days later, so `scripts/yb_compact.py`
compacts them table by table. On 2026-12-06 the pilot table (shard 000
`v1_selection`) went from 7.26 to 5.04 GB in 73 s, and 733 of the 768 tables
were done in under 7 h (mostly 4 at a time).

```bash
ARGS="--masters <m1>:7100,<m2>:7100,<m3>:7100 --tservers <t1>,<t2>,<t3> --loki http://<loki host>:3100 --loki-host <pipeline host label>"
python3 scripts/yb_compact.py $ARGS --dry-run        # first pending tables + guard readings
python3 scripts/yb_compact.py $ARGS --pilot          # one table; compare SST size before/after
tmux new -s yb-compact "python3 scripts/yb_compact.py $ARGS --concurrency 2 --gap-min 30 --cpu-window 5"
touch ~/yb-compact/STOP                              # stop after the current table (PAUSE pauses)
```

- **Guards.** The script waits while:
  - another full compaction runs;
  - a tserver uses more than `--max-cores`;
  - the local fds are above `--fd-max`;
  - with `--loki`: production DB errors (10 min) exceed `--max-prod-errors`, or
    offerer `peek_shard` p90 exceeds `--max-peek-p90` s.

  Compaction is disk-bound: offerer peek latency shows the impact on
  production earlier than CPU does.
- **Pacing.** On 12/06, 4 at a time with a 15 s gap raised tserver CPU from 8–10
  to 12–14 cores, with 0 DB errors and offerer peek p50 1.1 s.
- **FlushTables hang.** `compact_table_by_id` sometimes waits on
  `FlushTables` until its timeout, although `compaction_status` already shows
  every tablet compacted. Keep `--timeout` short (300 s): a timed-out table
  counts as done only when `compaction_status` shows a request at or after the
  start and a completed full compaction after it (`verified_by_status: true`
  in `compact.log`).
- **Resume and progress.** The script resumes from `done.txt`. Progress:
  `wc -l ~/yb-compact/done.txt` out of the 768 tables.

## 12.6 Cases that need a branch version

The upstream ranker covers rows of `domain_score > 0` domains scored before T.
The cases below were solved on fork branches of `hacheng0193/WebCrawler`. They
are not in main because a routine model switch does not need them. Each branch
sits on the pre-squash `feat/mgl-pself-v2`, so rebase onto main before use,
and run it only in a bulk container, never in production.

| need | branch (head) | what it adds |
|---|---|---|
| Claims slow down as tombstones pile up on a multi-day run | `perf/backfill-claim-cursor` (5b90a09) | per-(shard, domain) seek cursor past rescored index entries; `rescore_cursor_reset_sec` |
| Rescore `domain_score = 0` or unregistered domains scored before T | `perf/backfill-zero-sweep` (7be3467) | hash-slice sweep of each shard's primary key in 1024 chunks with resumable `chunk_NNNN.done` markers |
| Rows first seen in [T, T2) still carry old-model inline scores (step 1 done late) | same branch, `recent_before = T2` | second sweep scope: any domain, `T <= first_seen < T2`, scored before T2 |
| Only some shards are left (the per-shard claim is serial, ~1 M rows/h per shard) | `perf/backfill-zero-sweep-shards` (3eccc5f) | `zero_sweep_shards`: sweep a shard subset |
| Tail of `domain_score > 0` rows on a few shards | `perf/backfill-sweep-all-domains` (48ae709) | sweep also takes `domain_score > 0` rows; workers start on different shards and chunks |
| Leave never-scored rows to the production unscored drain | `perf/backfill-skip-unscored` (043680a) | `rescore_include_unscored: false` |

Never-scored rows in all domains no longer need a branch: production's
`unscored_all_domains` (#181) drains them.
