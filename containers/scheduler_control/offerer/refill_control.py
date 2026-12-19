"""Refill one crawler from eligible domains using its observed service rates."""
import math

from libs.ipc.domain_ranking import RESERVATIONS
from .service_forecast import forecast_domain


def should_refill(performance, queue, url_limit, target_qps, now):
    """Open the gate below the configured usable URL inventory."""
    if not target_qps or queue.get("processing_saturated"):
        return False
    horizon = url_limit / target_qps
    runnable = sum(queue.get(key, 0) for key in
                   ("ready_urls", "downloader_blocked_urls", "processing_blocked_urls", "active_downloads"))
    for row in performance.values():
        waiting = row.get("queue", {}).get("site_blocked_urls", 0)
        if not waiting or row.get("successful_response_qps") == 0:
            continue
        rate = max(row.get("successful_response_qps") or 0, row.get("active_successful_response_qps") or 0)
        cooldown = min(waiting, row.get("service_unavailable_urls", 0))
        resume_delay = max(0, row.get("service_unavailable_until", 0) - now)
        runnable += min(waiting - cooldown, rate * horizon)
        runnable += min(cooldown, rate * max(0, horizon - resume_delay))
    return runnable < url_limit


def allocate_urls(candidates, pending, performance, ranks, *, budget, free_slots,
                  interval, publication_delay, horizon_end, probe_urls):
    """Return per-domain claims. Unused reservations flow into shared demand."""
    demand = {}
    frontier = {}
    exploratory = set()
    coverage = interval + min(interval, publication_delay)
    for row in sorted(candidates, key=lambda r: (-r.domain_score, r.domain_id)):
        domain_id = row.domain_id
        if not math.isfinite(row.domain_score) or row.domain_score <= 0 or domain_id in demand:
            continue
        feedback = performance.get(domain_id, {})
        count = pending.get(domain_id, 0)
        forecast = forecast_domain(feedback, count, horizon_end)
        if forecast.unavailable or forecast.successful_qps == 0:
            continue
        rate = forecast.rate_qps
        remaining = math.ceil(max(0, count - publication_delay * rate))
        wanted = math.ceil(rate * coverage) if rate else probe_urls
        available = budget if row.available_urls is None else row.available_urls
        if remaining >= wanted or available <= 0:
            continue
        demand[domain_id] = wanted - remaining
        frontier[domain_id] = available
        queue = feedback.get("queue", {})
        site_limited = queue.get("site_blocked_urls", 0) and not any(
            queue.get(key) for key in ("ready_urls", "downloader_blocked_urls", "processing_blocked_urls")
        )
        if forecast.successful_qps and not site_limited:
            exploratory.add(domain_id)

    claims = {}

    def give(domain_id, requested):
        nonlocal budget, free_slots
        amount = min(requested, budget, frontier[domain_id] - claims.get(domain_id, 0))
        if amount <= 0:
            return 0
        if domain_id not in claims and not pending.get(domain_id):
            if free_slots <= 0:
                return 0
            free_slots -= 1
        claims[domain_id] = claims.get(domain_id, 0) + amount
        budget -= amount
        return amount

    initial_budget = budget
    for first, last, percent in RESERVATIONS:
        quota = initial_budget * percent // 100
        eligible = sorted(
            (key for key in exploratory if first <= ranks.get(key, 0) <= last),
            key=ranks.get,
        )
        while quota and eligible:
            share = math.ceil(quota / len(eligible))
            again = []
            for key in eligible:
                added = give(key, min(share, quota))
                quota -= added
                if added and claims[key] < frontier[key]:
                    again.append(key)
            eligible = again

    for key, deficit in demand.items():
        if not budget:
            break
        give(key, deficit - claims.get(key, 0))
    return claims
