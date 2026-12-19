"""Estimate crawler service from feedback independently of scheduling targets."""

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class DomainForecast:
    rate_qps: float = 0
    successful_qps: float | None = None
    observed_completion_qps: float | None = None
    unavailable: bool = False


def _valid_rate(value):
    return isinstance(value, (int, float)) and math.isfinite(value) and value >= 0


def forecast_domain(feedback, pending_urls, horizon_end):
    unavailable_until = feedback.get("service_unavailable_until")
    delayed_urls = feedback.get("service_unavailable_urls", 0)
    inflight_urls = feedback.get("inflight_urls", 0)
    unavailable = (
        _valid_rate(unavailable_until)
        and unavailable_until >= horizon_end
        and _valid_rate(delayed_urls) and delayed_urls > 0
        and _valid_rate(inflight_urls)
        and delayed_urls + inflight_urls >= pending_urls > 0
    )

    successful_qps = feedback.get("successful_response_qps")
    if _valid_rate(successful_qps):
        active_qps = feedback.get("active_successful_response_qps")
        rate = (
            max(successful_qps, active_qps)
            if successful_qps > 0 and _valid_rate(active_qps)
            else successful_qps
        )
        return DomainForecast(0 if unavailable else rate, successful_qps, unavailable=unavailable)
    if feedback.get("successful_response_samples"):
        # Too few samples to estimate a rate.
        return DomainForecast(unavailable=unavailable)
    observed_qps = feedback.get("observed_completion_qps")
    if _valid_rate(observed_qps):
        return DomainForecast(
            0 if unavailable else observed_qps,
            observed_completion_qps=observed_qps,
            unavailable=unavailable,
        )
    latency = feedback.get("service_latency_sec")
    parallelism = feedback.get("observed_parallelism")
    samples = feedback.get("samples")
    valid = (
        _valid_rate(latency) and latency > 0
        and _valid_rate(parallelism) and parallelism > 0
        and _valid_rate(samples) and samples >= 3
    )
    rate = parallelism / latency if valid and not unavailable else 0
    return DomainForecast(rate, unavailable=unavailable)
