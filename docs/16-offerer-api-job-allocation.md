# Predictive offerer job allocation

The offerer owns URL value and allocation. Each API refill reads unfinished
jobs, crawler processing feedback, and the eligible frontier. It solves for
several future refills, claims only the first allocation using the existing
scored-first query with skip-locked handling, and publishes
`processing_mode=ingest` jobs over HTTP. The next cycle rebuilds the model
from fresh measurements. Future allocations are forecasts and create no
claims or API jobs.

## Queue model

The default planning horizon is 180 seconds, with a new refill starting every
60 seconds when the previous refill finishes within that interval. If a refill
takes longer, the next starts as soon as it can. The horizon is rounded up to
whole refill intervals and supports up to 24 steps.

For each domain `i` and step `t`.

| Symbol | Meaning |
| --- | --- |
| `p_i` | Unfinished URLs in the current job inventory |
| `a_i` | Eligible URL count from the bounded frontier probe |
| `v_i` | Candidate URL value normalized against the highest value in this refill |
| `c_i` | Forecast completions per step, calculated as interval × observed parallelism ÷ mean end-to-end latency, capped at 1,000,000 |
| `T_i` | Soft queue target (max(	ext{probe URLs}, 2c_i)), which leaves a one-refill reserve |
| `x_{i,t}` | Integer number of URLs to submit at the start of the step |
| `q_{i,t}` | Queue immediately after offering `x_{i,t}` |

The offerer estimates actual drain from successive unfinished-job inventories.
It adds its own acknowledged submissions to the previous outstanding count
and subtracts the latest count. A domain must have unfinished work at both
readings. The offerer smooths successive drain estimates and weights measured
drain at 75% when both it and the latency estimate are available. With neither
source of feedback, the forecast assumes zero drain and uses the eight-URL
probe target. Feedback measures latency through
crawler output and checkpoint completion. Crawler policy settings and scores
stay on their respective sides of the API.

```text
q[i, 0]   = p[i] + x[i, 0]
q[i, t+1] = max(0, q[i, t] - c[i]) + x[i, t+1]
```

The MIP models queue balance explicitly. A completion can consume only
available queued work and cannot exceed the estimated service rate. Forecasts
assume the estimated service rates hold over the horizon. The planner scores
each proposed schedule by replaying the work-conserving recurrence above. No forecast
completion frees room in the immediate refill. Pending work outside the
candidate set is held constant, and currently active domains retain their
inventory slots over the forecast.

Each step is bounded by both the 50,000-URL refill budget and the
100,000-URL outstanding limit, including existing work. Each domain can spend
its observed frontier supply only once over the entire horizon. The set of
new domains activated over the horizon must fit the available domain slots.
One domain can use the full refill budget if it has enough supply and value.
Actual claims may be smaller because the frontier snapshot does not reserve
URLs. The offerer splits large claims into requests of at most
`job_api_max_urls` each. Match this to the API's
`manual_bulk_crawl.max_urls`, which defaults to 10,000.

## Objective and fallback

Maximize the discounted sum of admitted URL value minus queue overload, plus
one exploration bonus per domain receiving work. The objective also rewards forecast completions up to the cumulative soft
QPS target at each step. By default the target is 50 completions per second,
or 3,000 by the first 60-second step and 9,000 by the third. Existing queued work
counts when it is forecast to complete. The schedule can fall short when supply
or forecast capacity is limited and can exceed the target when URL value
justifies it. Pending changes reflect API job completions, which include
failed URLs and can also reflect job removal. The offerer logs modeled QPS and
observed per-domain drain for comparison. Each future step is discounted by another factor of 0.85. The exploration bonus is proportional to
the domain's URL value and the probe size and decreases as observations
accumulate.

The overload penalty charges only what the allocation adds above the queue
forecast with no new offers. Its cost per additional URL rises from 0.2 to
0.8 to 3.2 as the queue crosses `T_i`, `2T_i`, and `3T_i`. Unavoidable
overload from existing URLs consumes the cheaper bands without adding a
constant cost to the solver's objective. New allocations can exceed the soft
target when their value justifies it.

Before solving, the offerer builds a feasible horizon by assigning URLs in
descending marginal value at each step and carrying its forecast queues
forward. The solver has a 15-second time limit and a 1% relative gap target.
The offerer replays any incumbent against the queue model, frontier counts,
and inventory limits. It keeps an incumbent only if feasible and at least
as good as the greedy plan on the same horizon objective. A time-limited
incumbent can qualify. Planner logs include the chosen algorithm, solver
status, fallback reason, and planned URL counts by step.

## Dispatch and configuration

The HTTP outbox records each acknowledged chunk. After a lost reply the
offerer reconciles the client reference before resubmitting. The DB claim and
outbox write remain separate operations.

During migration, set `offerer.job_api_url` and first enable job input on the
matching crawlers after draining existing work. An empty API URL selects the
legacy file feed until the crawler retirement layer. Planner controls are
`scan_interval_sec`, `job_planning_horizon_sec`, `job_probe_urls`,
`job_overload_penalty`, `job_target_qps` (zero disables the QPS objective),
`job_allocation_method`, and
`job_mip_time_limit_sec`. Inventory controls are `job_url_budget`,
`max_outstanding_job_urls`, and `max_domain_files`.
