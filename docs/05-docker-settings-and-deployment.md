# 05. Docker Settings and Deployment Notes

## 5.1 Compose Service Definitions

From `docker-compose.yml`, services are:

- `postgres`
- `scheduler_control`
- `scheduler_ingest`
- `crawler`

Common runtime properties on non-DB services:

- `init: true`
- `restart: unless-stopped`
- bind mount source code: `./:/app`
- shared IPC mount: `/data/ipc:/data/ipc`
- JSON file log driver with rotation:
  - `max-size: 50m`
  - `max-file: 10`

Crawler-specific networking:

- DNS explicitly set to `8.8.8.8` and `1.1.1.1`.

All Compose services have hard memory caps. `memswap_limit` equals `mem_limit`,
so these containers do not use host swap. Defaults target the 755 GiB production
host; set the corresponding environment variables for smaller machines.

| Service | Default cap | Override |
| --- | --- | --- |
| postgres | 128 GiB | `POSTGRES_MEMORY_LIMIT` |
| scheduler_control | 48 GiB | `SCHEDULER_CONTROL_MEMORY_LIMIT` |
| api | 12 GiB | `API_MEMORY_LIMIT` |
| scheduler_ingest | 128 GiB | `SCHEDULER_INGEST_MEMORY_LIMIT` |
| crawler | 64 GiB | `CRAWLER_MEMORY_LIMIT` |
| sitemap_patroller | 8 GiB | `SITEMAP_PATROLLER_MEMORY_LIMIT` |
| loki | 8 GiB | `LOKI_MEMORY_LIMIT` |
| grafana | 2 GiB | `GRAFANA_MEMORY_LIMIT` |

The defaults total 330 GiB. Include databases and other Compose projects on the
same host when budgeting memory; container caps must leave room for the host.
Running containers need `docker update --memory ... --memory-swap ...` or
recreation to apply limits. A cap can cause container OOM kills; it contains
memory exhaustion rather than fixing unbounded allocation. Configure database
and JVM internal memory budgets below their container cap as well.

## 5.2 Dockerfiles

### `containers/scheduler_control/Dockerfile`

- Base: `python:3.12-slim`
- Installs: `supervisor`
- Python deps: `sqlalchemy`, `psycopg2-binary`, `pyyaml`, `joblib`, `numpy`, `scipy`, `scikit-learn`
- Entrypoint: supervisord

### `containers/scheduler_ingest/Dockerfile`

- Base: `python:3.12-slim`
- Installs: `supervisor`
- Python deps: `tldextract`, `pyyaml`, `sqlalchemy`, `psycopg2-binary`, `joblib`, `numpy`, `scipy`, `scikit-learn`
- Entrypoint: supervisord

### `containers/crawler/Dockerfile`

- Base: `python:3.12-slim`
- Installs: `supervisor`
- Python deps: `scrapy`, `requests`, `tldextract`
- `PYTHONPATH=/app`
- Entrypoint: supervisord

## 5.3 Supervisor Process Topology

- `scheduler_control`: 16 offerers + 1 accounting rolloff worker + optional Golden Discovery Ranker v1 workers
- `scheduler_ingest`: 16 routers + 16 ingestors + 16 extractors + 1 stats aggregator
- `crawler`: 16 spiders total:
  - 15 baseline AutoThrottle spiders (`crawler_id=0..14`)
  - 1 independently configurable AutoThrottle canary spider (`crawler_id=15`)

Total long-running app processes with default HTML parser pools fully started
(excluding postgres internals and Python process-management helpers):

- Default: `17 + 49 + 16 + 64 = 146`
- With Golden Discovery Ranker v1 enabled: `21 + 49 + 16 + 64 = 150`

Supervisor keeps per-process global concurrency and AutoThrottle target/start/max
tuning. Baseline workers use global concurrency 256; the canary uses 384 and a
150,000,000-byte scraper buffer. The default scraper buffer is 100,000,000 bytes;
`CRAWLER_SCRAPER_SLOT_MAX_ACTIVE_SIZE` overrides it.

Compose sets a soft pace of 65 request starts per second per worker via
`CRAWLER_MAX_REQUEST_STARTS_PER_SECOND`. Successful responses can be slower.
`CRAWLER_GC_THRESHOLD0` sets the engine process generation-zero threshold
to 7,000. Each worker runs one JSON writer child by default
(`CRAWLER_JSON_WRITER_PROCESSES`).

HTML extraction runs in four child processes per crawler worker by default.
`CRAWLER_PARSER_PROCESSES` controls this count; set it to `0` for inline parsing.
With 16 crawler workers, the default adds 64 parser processes. At this setting,
each worker submits at most eight responses to its parser pool; additional responses wait
asynchronously under Scrapy's scraper size backpressure. The crawler accounts for requests and waits for writer acknowledgements.
Parser children return
extracted fields without sending the HTML back. Manual bulk crawls use their
existing save path. Heartbeats expose `parser_inflight` (submitted responses)
and `parser_waiting` (callbacks waiting for a slot). Restart workers after
changing this setting; pools drain and join during normal shutdown.
If a parser child dies and breaks the pool, the crawler rejects further parser
work and closes with reason `parser_pool_broken`. Supervisor's `autorestart=true`
restarts it even after a clean exit. Interrupted HTML responses are logged as
`parser.interrupted` with their URL and domain ID before ownership is released;
they produce no page result and are not automatically replayed. Scrapy stats
record `parser/pool_broken` and `parser/interrupted`. Already active callbacks
drain and parser children are joined during closure.
Compose passes `CRAWLER_PARSER_PROCESSES` (default `4`) into the container, and
both Supervisor programs inherit it. Supervisor sends TERM only to the crawler
parent, allowing it to drain and join parser children. After 60 seconds it kills
the process group. Compose allows 90 seconds before forcibly stopping the
container. Recreate the container to apply Compose environment or grace-period
changes; rebuild the image when changing the copied Supervisor configuration.
The crawler container sets both `nofile` limits to 4,096, and Supervisor sets
`minfds=4096` so workers inherit enough descriptors for sockets, DNS, parser
IPC, and output files. Recreate the container to apply the Compose limits;
reloading Supervisor configuration does not change limits of running workers.
On Linux, each parser child also registers `PR_SET_PDEATHSIG=SIGKILL` and checks
the expected parent PID, so an abruptly killed crawler cannot leave its parser
children running. Failure to register the signal fails worker initialization.
This kernel protection is Linux-specific; normal pool shutdown still applies
on other platforms.

### 5.3.1 Middleware

Crawler policies are loaded from `containers/crawler/config/site_policies.yml`.
`default.crawler_mode` is `autothrottle`, and
`default.request_limits.max_qps` is `8` (a 0.125-second minimum interval), with
`target_concurrent_requests: 4` for AutoThrottle pacing.
Domains and exact hostnames can override the mode with `fixed` or `autothrottle`
and provide partial `request_limits`; each field inherits from default to domain
to host. Domain rules match the registered domain and its subdomains; host rules
match an exact hostname.

```yaml
default:
  crawler_mode: autothrottle
  request_limits:
    max_qps: 8
    target_concurrent_requests: 4
    max_concurrent_requests: 16
domains:
  wikipedia.org:
    crawler_mode: autothrottle
    middleware: crawler.middlewares.wikipedia.WikipediaMiddleware
    request_limits:
      download_slot: wikipedia
      target_concurrent_requests: 8
      max_qps: 15
      max_concurrent_requests: 7
  youtube.com:
    middleware: crawler.middlewares.youtube.YouTubeMiddleware
hosts:
  example.com:
    crawler_mode: fixed
    request_limits:
      max_qps: 1
```

`SiteMiddlewareDispatcher` selects handlers from these declarative bindings for
request, downloaded-response, and spider-output hooks. Exact host rules inherit
the domain middleware; `middleware: null` disables the custom handler while
keeping the resolved crawl policy. `request_limits: null` resets limits to the
global default. Headers inherit one field at a time; a null header suppresses it.

`allow` is a shared policy option with the same default → domain → exact-host
precedence. It defaults to `true`; `false` makes the common dispatcher raise
`IgnoreRequest` before robots fetching, site handlers, or acquiring a request
budget. It covers normal requests, manual jobs, retries, and redirect destinations
in every crawler process. Domain denials include all subdomains unless an exact
host explicitly sets `allow: true`. Denials remain failures in crawl and manual
job results. Discovery and patrol workers do not use this crawler policy.

```yaml
domains:
  instagram.com:
    allow: false
  facebook.com:
    allow: false
  reddit.com:
    allow: false
  x.com:
    allow: false
  imdb.com:
    allow: false
  sofascore.com:
    allow: false
```

The bundled exclusions reflect the following published policies, checked on
November 8, 2026. They apply to the registered domain and its subdomains through
the shared dispatcher, including normal requests, manual jobs, and redirects.

| Domain | Reason for `allow: false` | Supporting source |
| --- | --- | --- |
| `instagram.com` | Meta requires prior permission for automated collection from its products. This crawler has no configured authorization. | [Instagram terms](https://help.instagram.com/581066165581870), [Meta's explanation of its scraping policy](https://about.fb.com/news/2021/04/how-we-combat-scraping/) |
| `facebook.com` | The robots notice requires express written permission for automated collection; the wildcard group also excludes our crawler. | [Facebook robots.txt](https://www.facebook.com/robots.txt) |
| `reddit.com` | The user agreement distinguishes conditional robots-compliant crawling from scraping, which requires prior written consent. This deployment conservatively excludes content collection without a separate authorization. | [User Agreement, section 7](https://redditinc.com/policies/user-agreement), [robots.txt](https://www.reddit.com/robots.txt) |
| `x.com` | The wildcard group disallows all paths for our crawler. Named search-bot exceptions do not apply. | [X robots.txt](https://x.com/robots.txt) |
| `imdb.com` | The wildcard group disallows all paths; the notice also requires written permission for automated scraping. | [IMDb robots.txt](https://www.imdb.com/robots.txt) |
| `sofascore.com` | The terms restrict scraping without explicit consent, except as permitted by law. This deployment excludes the domain on that basis; its robots file is not a blanket ban. | [Terms, section 2.9](https://www.sofascore.com/sk/terms-and-conditions), [robots.txt](https://www.sofascore.com/robots.txt) |

The policy-aware extension reuses Scrapy's AutoThrottle calculation and applies
the resolved site's minimum interval, calculated as `1 / max_qps`. AutoThrottle
starts at the larger of that minimum and `AUTOTHROTTLE_START_DELAY`; it may slow
down as latency rises. Fixed slots use their configured interval and opt out of
adaptive adjustments. Concurrency is enforced by Scrapy slots per crawler
process. Standard Scrapy delay randomization still applies, so `max_qps` controls
nominal pacing rather than a strict rolling-window or shared multi-process QPS
budget. `download_slot` groups requests into a shared slot within a crawler;
rules sharing a slot must have consistent policies. Normal and manual API
requests use the same downloader and site policies.

`request_limits.target_concurrent_requests` optionally overrides the AutoThrottle
target for a domain or exact host, inheriting through the same policy hierarchy.
When omitted at a domain or host, it inherits the YAML default (`4`). An explicit
null uses `AUTOTHROTTLE_TARGET_CONCURRENCY` (also `4` by default). This target
controls adaptive pacing; `max_concurrent_requests` remains the hard cap.

The YAML is the source of truth for mode, minimum interval, and slot concurrency;
the old `domain_qps.json`, `CRAWLER_USE_AUTOTHROTTLE`, `CRAWLER_DOWNLOAD_DELAY`, and
`CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN` settings are no longer used.

#### Wikipedia

Wikipedia uses AutoThrottle with `target_concurrent_requests: 8`, `max_qps: 15`
(a minimum interval of about 0.0667 seconds), and `max_concurrent_requests: 7`. When explicitly configured
under `domains`, `max_concurrent_requests` is enforced by the generic
`SharedConcurrencyMiddleware` across all crawler processes and subdomains.
This includes robots.txt, redirects, retries, and manual jobs, regardless of
shard routing. Host overrides cannot relax a domain's shared cap; a lower host
limit still applies locally. Default and host-only concurrency limits remain
per process. Domain rules without an explicit concurrency setting do not
create a shared budget.

The shared limit covers crawler requests. The unchanged synchronous sitemap
discovery and patrol workers can each add one concurrent request. The crawler
cap of seven reserves two requests, keeping the combined maximum at nine for
the current one-instance-per-worker deployment. These services do not share an
aggregate QPS limiter; concurrency reservations do not establish a system-wide
15 QPS guarantee. [Issue #145](https://github.com/NTU-CSIE5376/WebCrawler/issues/145)
tracks shared request-rate enforcement and measurement.

The middleware uses file locks under `/data/ipc/request_budgets`, on the IPC
bind mount shared by the crawler containers. Workers wait asynchronously for a
lease and fail closed if the shared directory is unavailable. Responses and
download exceptions release leases; process death releases locks automatically.
For local runs, set `SHARED_REQUEST_BUDGET_DIR` to a writable directory shared by
all participating processes. Do not delete lock files while crawlers run.
Deploy by restarting all crawler processes together so no old workers bypass
the middleware. Existing split whitelist entries can remain: all crawler
processes share the same domain budget regardless of their shard assignment.
The whitelist refresh script excludes Wikipedia from all scopes, avoiding
additional parallel probes and new language-host split entries.

The Wikipedia middleware preserves the requested URL, including its path,
query parameters, and fragment. URL normalization and selection belong
upstream; redirects are handled by Scrapy. Requests must use GET or HEAD,
and robots.txt checks remain enabled.

Wikipedia requests use the configured bot identity and gzip, suppress browser
navigation headers, and disable cookies. Scrapy does not execute JavaScript.
Robots.txt checks and standard bounded retries remain enabled.

On HTTP 429, the common `RetryAfterMiddleware` pauses the affected download slot for at
least 10 seconds, honoring a longer `Retry-After` value (seconds or an HTTP date).
Queued requests and retries for that slot wait together; other slots continue.
Further 429s extend the cooldown without shortening an existing wait. Requests
already in flight can finish.
Cooldowns are local to the downloader slot in its crawler process, consistent
with host routing. They are logged as `crawler.rate_limited` and counted in
`retry_after/cooldowns`.

#### YouTube

The YouTube middleware runs the existing video outlink extractor on normal
HTML `PageItem` output. It preserves the extractor's parsing behavior and adds
video links to the page's outlinks. Manual bulk crawl results and non-HTML
responses bypass this enrichment. The former standalone `youtube_extractor.py`
implementation now lives in the middleware module.

#### X

X uses `allow: false` because the wildcard rules in
[X's robots.txt](https://x.com/robots.txt) disallow all paths for our crawler.
The shared dispatcher rejects all X requests before network access, covering
posts, profiles, and sharing/composer links without a custom middleware.

#### ESPN

`crawler.middlewares.espn.ESPNMiddleware` skips login, members, and personalization
paths on ESPN's public frontend before downloading. It preserves content URLs
and query parameters, identifies as `WebCrawlerBot/1.0`, requests gzip, and disables
cookies. Configured site headers can override the identity. Robots checks,
bounded retries, and the common 429 cooldown remain enabled.

The `espn.com` domain policy uses an AutoThrottle target of 32, nominal 64 QPS,
a shared domain concurrency cap of 16, and one `espn.com` download slot. The target
controls pacing; the hard cap remains 16 across crawler processes and subdomains.
Global defaults remain unchanged.

A fresh 10,000-URL benchmark on `www.espn.com` completed in 377.75 seconds with
9,826 successful HTTP-200 pages (26.01 pages/sec), no HTTP 429s, and no cooldowns.
First-half and second-half rates were 26.05 and 25.98 pages/sec. The run used one
crawler with a two-CPU quota and 4 GiB RAM, retaining the production middleware,
HTML parser, and JSON output pipeline. These are measured tuning values, not
limits published by ESPN; the benchmark did not validate rates for other ESPN
hosts. Other hosts share the domain slot, so their cooldowns also affect it.

#### Yahoo

`crawler.middlewares.yahoo.YahooMiddleware` identifies requests as
`WebCrawlerBot/1.0`, suppresses browser navigation headers, and disables cookies.
It preserves requested URLs and lets Scrapy negotiate supported compression.
Robots checks, bounded retries, and the shared 429 cooldown remain enabled.

The `yahoo.com` policy enforces a shared concurrency budget of 16 across crawler
processes and subdomains. All Yahoo hosts inherit an AutoThrottle target of eight
and nominal 16 QPS, using the `yahoo.com` downloader slot and sharing its
AutoThrottle delay and 429 cooldown.

A fresh 10,000-URL main-site validation using the current domain policy
(target eight, shared cap 16, nominal 16 QPS) completed in 1,109.36 seconds with
9,964 rendered articles (8.98 articles/sec; 9.10 HTTP QPS), no HTTP 429s, no
cooldowns, and no spider errors. First-half and second-half article rates were
9.06 and 8.91/sec. Final failures were 27 HTTP 404s, one HTTP 403, and three
redirect-limit failures; five additional HTML pages fell outside the main-site
article criterion. All 10,000 inputs completed.

The earlier 3,000-URL run with cap eight recorded 9.30 articles/sec; a separate
10,000-URL run at nominal 24 QPS recorded 8.07 articles/sec after 29 recovered
429s. The current validation used previously unrequested, robots-permitted
`www.yahoo.com` article URLs with normal retries, cooldowns, parsing, and output
writes enabled. It validates one crawler's main-site throughput; mixed-host and
multi-process throughput were not measured. Yahoo provided no cache-hit
classification, so these results do not establish a cache hit/miss rate.

#### Sofascore

The `sofascore.com` domain uses `allow: false` because its
[terms, section 2.9](https://www.sofascore.com/sk/terms-and-conditions) prohibit
scraping without explicit consent, except as permitted by law. The shared
dispatcher blocks the domain and all subdomains, including app-install links,
for ordinary and manual requests before downloading.

On November 8, 2026, the benchmark host received HTTP 403 JSON from Varnish for
`www.sofascore.com/robots.txt`; earlier player-page probes received the same
rejection. No throughput settings were selected from these failures. The
published [robots rules](https://www.sofascore.com/robots.txt) contain path-specific
exclusions rather than a wildcard ban on all paths. The domain exclusion reflects
the terms restriction rather than a blanket robots rule.

## 5.4 Operational Configuration Coupling

The following must remain aligned:

- `offerer.total_shards`, `router.num_shards`, and actual number of shard tables.
- `offerer.shards_per_offerer` and offerer process count.
- `router.shards_per_ingestor` and ingest/extractor process counts.
- queue/result/progress path templates across all services.

## 5.5 Current DSN and Network Assumption

Configured DSN in YAML:

- `postgresql+psycopg2://crawler:crawler@172.16.191.1:5432/crawlerdb`

Implication:

- Services currently expect PostgreSQL at host IP `172.16.191.1`, not `postgres` service DNS name.
- If using compose-internal networking for DB, update DSN host accordingly.

## 5.6 Startup and Health Considerations

- `postgres` has healthcheck but application services do not declare `depends_on` with health conditions.
- Services rely on internal retry/restart behavior.
- Router has explicit transient DB retry (3 attempts with backoff).
- Accounting rolloff runs daily in UTC and also supports one-shot execution (`--once`) for manual verification.

## 5.7 Golden Discovery Ranker v1 Rollout Notes

- Run `scripts/migrate_add_url_score_updated_at.py` before deploying code that reads or writes `url_score_updated_at`; ingest and accounting paths reference the column even when the ranker is disabled.
- The migration also creates partial `*_golden_discovery_v1_unscored` and `*_golden_discovery_v1_selection` indexes on `url_state_current_*` with `CREATE INDEX CONCURRENTLY`. These indexes protect the background ranker lookup and offerer selection path but add disk usage and modest write-maintenance overhead.
- Keep `golden_discovery_ranker_v1.enabled` / `GOLDEN_DISCOVERY_RANKER_V1_ENABLED` false until the column, indexes, and mounted artifact are verified.
- Keep `GOLDEN_DISCOVERY_RANKER_V1_INGEST_INLINE_ENABLED=false` until the ranker artifact is also mounted in `scheduler_ingest`.
- Bound inline ingest scoring with `GOLDEN_DISCOVERY_RANKER_V1_INGEST_INLINE_SCORE_TIMEOUT_SEC`; URLs not scored within the budget are inserted with `url_score_updated_at=NULL` for the background scorer to handle later.
- Enable the ranker before switching the offerer strategy. The expected sign of progress is a growing count of rows where `url_score_updated_at IS NOT NULL`.
- Switch `OFFERER_STRATEGY=golden_discovery_ranker_v1` only after ranker progress looks healthy. If DB load rises, disable the ranker first, then revert the offerer strategy to the prior value.

## 5.8 Data Durability

- DB durability: persisted via `/data/postgres` mount.
- IPC data durability: persisted via `/data/ipc` mount.
- Queue/crawl/stats files survive container restarts if host paths persist.

## 5.9 Deployment Checklist

1. Ensure `/data/postgres` and `/data/ipc` exist with writable permissions.
2. Initialize DB schema (all non-sharded + 256 shard table families).
3. Verify YAML DSN host resolves from containers.
4. Confirm shard parameters match schema generation.
5. Start compose stack and verify all supervisord child processes are healthy.
6. Monitor `/data/ipc/stats/bad` for aggregation failures.
