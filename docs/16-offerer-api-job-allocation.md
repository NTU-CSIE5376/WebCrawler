# Latency-aware offerer job allocation

The offerer owns URL value and allocation. It queries unfinished API jobs and
fresh processing feedback, peeks eligible frontier candidates, allocates URLs,
atomically claims scored-first URLs with skip-locked handling, and submits
`processing_mode=ingest` jobs over HTTP. No score enters the crawler contract.
Per-shard frontier probes count up to the current refill budget per candidate
and remove domains that have no eligible URLs.
For equal URL value, usable frontier and expected completion work affect the
allocation instead of taking only the first domain in score order.

For domain i, new URLs x_i are integer decisions. Let p_i be existing pending
URLs, v_i normalized frontier value, and T_i the soft target derived from
observed parallelism / mean end-to-end latency over a 60-second horizon.
Unknown domains bootstrap with eight URLs. Maximize value plus an exploration
bonus, minus a piecewise overload penalty (slopes 1, 4, 16). Three nonnegative
slack variables allow p_i+x_i to exceed T_i, so slow valuable domains can be
probed above their measured capacity. Observed capacity is never a hard ceiling.
Hard limits cover available frontier, 50,000 new URLs per refill, 100,000
outstanding URLs per offerer and active-domain inventory. A single domain can
use the entire refill budget when the planner assigns it. The offerer splits
large allocations into requests of at most `job_api_max_urls` each. Match
this setting to the API's `manual_bulk_crawl.max_urls`, which defaults to 10,000.

SciPy MIP has a one-second solve budget. A feasible marginal-value greedy plan
is computed first; it remains the result if the MIP plan is unavailable,
infeasible after rounding, or worse under the same measured objective. Planner
logs report chosen method, solve status, objective, targets and allocations.
A reported fallback with solver status zero can therefore mean that the greedy
plan was retained after post-solve validation; it does not mean a timeout.

HTTP publishing uses a durable local outbox with a unique client reference for
each request. It records each acknowledged chunk before sending the next.
After a lost reply, the offerer searches the API for that exact reference before
resubmitting. An unavailable API stops new claims instead of silently switching
to the old file feed. There remains a crash window between committing the DB
claim and writing its outbox; this series does not make those two stores atomic.

During migration, set `offerer.job_api_url` and first enable job input on the
matching crawlers after draining existing work. The legacy file-feed fallback
remains selected only when that URL is empty. The final crawler-retirement PR
sets the job API as the reviewed deployment default. Controls are
`job_url_budget`, `max_outstanding_job_urls`,
`job_planning_horizon_sec`, `job_probe_urls`, `job_overload_penalty`,
`job_allocation_method` and `job_mip_time_limit_sec`. The offerer reads no crawler
QPS or concurrency policy settings.
