# Separate discovery and content ingestion

`discovery_ingestor` and `content_ingestor` independently read the existing
router/sitemap output under `crawl_result/ingestor_NN`. The router already
routes discoveries by destination domain/shard; this change does not add new
shards or change URL ownership. Producers and the feature extractor retain
their existing file contract. Each component reads the stream once, selecting
its own record kind, rather than one worker completing both passes in order.

Discovery combines normalized URLs incrementally, across files and folders.
It sums approximate/external inlinks, keeps the first nonempty anchor, the
highest-scored parent and its provenance, and the highest applicable manual
priority. It flushes one shard at 64,000 distinct URLs, evicts the largest
shard buffer at the shared 2 GiB estimated-record budget, and flushes all tails
after 600 seconds without discovery input. A 600-second maximum pending age
also flushes during continuous traffic, bounding checkpoint delay. Shutdown
flushes all tails. Timers are cooperative: an in-flight SQL transaction can
finish after a deadline. The budget covers all shard buffers **within one
discovery process**, not the fleet or its full RSS. The bounded URL-policy LRU,
Python/driver allocations, filtering, and serialization need additional RAM.
The policy audit logs record cache misses; they are not per-occurrence counts.
Audit output uses bounded batches, configurable under `trap_filter` in
`ingest.yaml`: 4,096 events, 1 MiB serialized bytes or one second, whichever
comes first. An idle timer flushes during DB waits; graceful shutdown flushes
the last batch even if a database write fails. See `docs/10-frontier-trap-rules.md`.

Content independently processes parsed results in 2,000-record, single-shard
transactions with a 64 MiB estimated buffer budget and flushes every folder
tail. It excludes raw HTML and outlinks from its in-memory DB batches: the
router's content hash and page metadata are sufficient for this path, and the
extractor still reads the unmodified source records. Normal offered URLs
already exist in the frontier. For a new URL whose
result precedes its discovery, the result INSERT initializes natural source
and score defaults; new router records also supply the domain score. Existing
scores/source are not overwritten. Discovery metadata becomes eventually
consistent, and intermediate discovery history snapshots may be fewer after
aggregation. Discovery runs an existence lookup and sends new URLs to INSERT
and known URLs to UPDATE. If an insert conflicts or an update no longer finds
its target, discovery skips the row and logs counts in
`ingest.discovery_write_skipped`. Only successful inserts create an initial
history snapshot. Content retains its fetch-result UPSERT, and background
scoring remains in place.
Ordinary discovery updates merge counters, anchor text, and parent metadata.
Only crawler-assigned channel priority updates include the score columns.

`DiscoveryDatabase` and `ContentDatabase` live with their workers. Each owns its
SQL and inherits connection pooling and transaction handling from
`IngestionDatabase`. Each implements `write_shard()` for its SQL and
`statement_stage()` for its timing labels. Each worker process opens its own pool.

The discovery worker defaults to 8,192 keys per Yugabyte UPDATE join batch.
Set `discovery_ingestor.database.yb_bnl_batch_size` in `ingest.yaml` to override it
or use `null` to inherit the database setting. The override expires when the
discovery transaction commits or rolls back.

Both workers acquire the same per-shard POSIX file lock around the database
transaction and commit. This prevents the new workers from writing the same
shard concurrently; unrelated shards can progress independently. Deploy them
on the same shared filesystem/lock directory. This is not a distributed lock
for separate hosts with independent filesystems. Offerers, scorers, injectors,
and other database writers continue to use database concurrency control.
`ingest.shard_write` records lock wait and statement wall times for lookups,
discovery inserts and updates, content UPSERT, history, other SQL, optional
inline scoring, and commit. It omits SQL values.

## Checkpoints and failure behavior

Discovery's scan cursor can run ahead of its durable checkpoint. It advances
the checkpoint once each buffered batch has committed or been explicitly skipped. Content has
its own checkpoint, so a discovery tail does not block parsed-result progress.
Confirmed serialization failures (`40001`) and deadlocks (`40P01`) retry the
whole transaction up to three attempts, with exponential random backoff and a
fresh session after rollback. This also covers explicit server aborts at COMMIT.
If the final attempt also returns a confirmed abort, both workers log
`ingest.batch_error` with `skipped=true`, increment `error_count` and
`ingest_error` by the number of database rows, and continue. For discovery,
this counts distinct URLs after aggregation. Skipped writes are lost once
the checkpoint advances. Monitor these errors alongside checkpoint throughput.

Other failures still stop the worker. Connection retries remain restricted to
execution before COMMIT. An uncertain commit acknowledgment never qualifies
for skipping or automatic retry. Cleanup waits for both
components and the extractor. For compatibility with an existing cleanup cron,
the old combined checkpoint advances to the slower of the new checkpoints.

The exact Yugabyte `XX000` error `Duplicate request <id> from client <uuid>
(min running <id>)` is also retried, only during execution before COMMIT.
The whole explicit transaction is rolled back and a fresh session replays the
batch, with three attempts and exponential backoff. This refers to an internal
write RPC that Yugabyte has already replicated. Other internal errors are not
retried, and the same message during COMMIT is not sufficient to replay it.

Recovery remains **at least once**, as in the old folder pipeline: restarting
from the last durable checkpoint can replay already committed batches from an
unfinished interval and increment counters again. The maximum-age flush bounds
this interval during normal operation; it does not make additive writes exactly
once. `IngestionDatabase` does not automatically retry a failed commit
acknowledgment.

## Discovery database concurrency

Set `discovery_ingestor.database.max_in_flight_batches` in `ingest.yaml`
to tune parallel writes per discovery owner. The default is `1` for
synchronous writes. Try `2` and then `4` to overlap transactions on
different shards. Each transaction uses a separate pooled connection,
and batches for the same shard still commit in submission order. The
existing shard lock continues to coordinate discovery and content.

The discovery Arrow buffer budget counts both waiting and in-flight batches.
Python row and database-driver working memory can add to that estimate. A
checkpoint advances only when the folder has been scanned and all pending
writes have committed or been explicitly skipped. Other failures leave input eligible for replay
under the existing at-least-once rules.

## Dedicated discovery shards

Set `discovery_ingestor.per_shard_workers: true` to run one process and one
database connection per discovery shard. The coordinator reads the existing
owner-level Parquet folders once and atomically publishes shard-specific copies
under the discovery checkpoint's adjacent `.shards/input` directory. It holds at
most four staged folders per owner and deletes each after all shards advance their checkpoints.
Allow disk space for these copies and budget for the additional process RSS.

Each process can read and aggregate while its own write is in flight. The
owner's Arrow buffer budget and URL filter cache are divided among the shards.
Audit logs go into shard-specific subdirectories. The different cache eviction
order can change which repeat observations produce audit events.

`discovery_ingestor.database.hosts` can list YSQL endpoints used by dedicated
shards. The worker keeps the configured DSN's credentials, port, and options and
selects the endpoint by shard ID. An empty list uses the configured DSN directly.
`max_in_flight_batches` controls the shared mode. Dedicated mode keeps one
ordered transaction per shard and has no owner-wide write limit.

To return to shared mode, stop the discovery owner gracefully and wait for
the staged folders to drain. The owner checkpoint only advances to progress
acknowledged by every shard. A failed or interrupted drain leaves an active marker
that guards against restarting in shared mode before reconciling the shard
checkpoints. A restart in dedicated mode retains the staged input and resumes
from the shard checkpoints under the existing at-least-once rules.

## Rollout and rollback

1. Stop the combined ingestor for a worker ID after it finishes/checkpoints its
   current folder, preferably while idle. Never run it alongside the pair.
2. Start both components with the same worker ID, routing configuration, source
   directory and lock directory. Missing component checkpoints seed from the
   old combined checkpoint; existing checkpoints are never reset.
3. Keep the existing container memory cap initially. Monitor combined RSS,
   batch errors, stage timings, committed discovery progress and content lag.
4. To roll back, stop at a common folder boundary and drain both components.
   Verify their checkpoints agree before restarting the combined ingestor.
   If they disagree, replay from the slower checkpoint has at-least-once counter
   effects; do not advance it to discard unread work.

The checked-in `ingestor` configuration and old entry point remain for migration
and rollback. Supervisor normally runs only the split components. Do not remove
source folders or reset progress to start a canary. Benchmark scripts are not
part of the source change.
