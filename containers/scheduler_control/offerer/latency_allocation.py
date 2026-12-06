"""Receding-horizon allocation of crawler ingest jobs."""

import heapq
import logging
import math
import time
from dataclasses import dataclass

log = logging.getLogger("offerer")
_DISCOUNT = 0.85
_QUEUE_BUFFER_STEPS = 2
_MAX_STEPS = 24
_QUEUE_COST = 1.25
_OFFER_CHANGE_COST = 0.2
_COMPLETION_VALUE = 1.0
_READY_QUEUE_COST = 2.0


def planning_steps(horizon_sec, refill_interval_sec):
    if not all(math.isfinite(value) and value > 0 for value in (horizon_sec, refill_interval_sec)):
        raise ValueError("Planning horizon and refill interval must be finite and positive")
    steps = math.ceil(horizon_sec / refill_interval_sec)
    if steps > _MAX_STEPS:
        raise ValueError(f"Planning horizon may cover at most {_MAX_STEPS} refills")
    return steps


@dataclass(frozen=True)
class _Domain:
    domain_id: int
    frontier: int
    value: float
    pending: int
    completions: float
    target: float
    ready: int = 0

    def penalty_start(self, step):
        baseline = max(0, self.pending - step * self.completions)
        return max(baseline, self.target)

    def penalty(self, queued, step):
        return max(0, queued - self.penalty_start(step))


@dataclass(frozen=True)
class _Problem:
    domains: list[_Domain]
    steps: int
    refill_budget: int
    first_refill_budget: int
    candidate_queue_limit: int
    free_domains: int
    completion_target: float
    previous_offers: int
    model_readiness: bool = False
    service_capacity: float = math.inf
    lead_fraction: float = 0.0
    outside_ready: float = 0.0

    def budget(self, step):
        return self.first_refill_budget if step == 0 else self.refill_budget

    def initial_queues(self):
        total = [float(domain.pending) for domain in self.domains]
        ready = [float(domain.ready) for domain in self.domains]
        if self.lead_fraction:
            _, served, ready = self.advance(total, ready, self.lead_fraction)
            total = [count - done for count, done in zip(total, served)]
        return total, ready

    def advance(self, available, previously_ready, interval=1.0, dispatched=None):
        site_budgets = [interval * domain.completions for domain in self.domains]
        runnable = (
            [min(count, ready + budget)
             for count, ready, budget in zip(available, previously_ready, site_budgets)]
            if self.model_readiness else available
        )
        possible = [min(count, budget) for count, budget in zip(runnable, site_budgets)]
        fleet_budget = self.service_capacity * interval
        if dispatched is not None:
            if (len(dispatched) != len(possible)
                    or any(done < -1e-6 or done > cap + 1e-6 for done, cap in zip(dispatched, possible))
                    or sum(dispatched) > fleet_budget + 1e-6):
                raise ValueError("infeasible forecast completions")
            served = dispatched
        else:
            total = sum(possible)
            served = ([count * fleet_budget / total for count in possible] if total > fleet_budget else possible)
        return runnable, served, [max(0, ready - done) for ready, done in zip(runnable, served)]

    def ready_baseline(self):
        total, ready = self.initial_queues()
        outside = max(0.0, self.outside_ready - self.completion_target * self.lead_fraction)
        for _ in range(self.steps):
            _, served, ready = self.advance(total, ready)
            total = [count - done for count, done in zip(total, served)]
            outside = max(0.0, outside - self.completion_target)
            yield sum(served), max(self.completion_target - outside, sum(ready))

    def forecast(self, schedule, service=None):
        queued, ready = self.initial_queues()
        for step, actions in enumerate(schedule):
            available = [before + amount for before, amount in zip(queued, actions)]
            dispatched = service[step] if service is not None else None
            _, completed, ready = self.advance(available, ready, dispatched=dispatched)
            yield sum(completed)
            queued = [after - done for after, done in zip(available, completed)]

    def evaluate(self, schedule, service=None):
        """Replay integer actions against the same queue model used by the MIP."""
        if len(schedule) != self.steps or any(len(actions) != len(self.domains) for actions in schedule):
            return None
        queued, ready = self.initial_queues()
        baseline = list(self.ready_baseline())
        completions = []
        remaining = [domain.frontier for domain in self.domains]
        seen = set()
        free_domains = self.free_domains
        objective = 0.0
        previous_offers = self.previous_offers
        for step, actions in enumerate(schedule):
            total = sum(actions)
            if total > self.budget(step) or sum(queued) + total > self.candidate_queue_limit + 1e-7:
                return None
            objective -= _DISCOUNT**step * _OFFER_CHANGE_COST * abs(total - previous_offers)
            previous_offers = total
            for i, (domain, amount) in enumerate(zip(self.domains, actions)):
                if not 0 <= amount <= remaining[i]:
                    return None
                if amount and i not in seen:
                    seen.add(i)
                    free_domains -= int(domain.pending == 0)
                remaining[i] -= amount
                after = queued[i] + amount
                objective += _DISCOUNT**step * (
                    domain.value * amount - _QUEUE_COST * domain.penalty(after, step)
                )
                queued[i] = after
            if free_domains < 0:
                return None
            try:
                _, served, ready = self.advance(queued, ready, dispatched=service[step] if service is not None else None)
            except ValueError:
                return None
            queued = [after - done for after, done in zip(queued, served)]
            completions.append(sum(served))
            if self.model_readiness:
                objective -= _DISCOUNT**step * _READY_QUEUE_COST * max(0, sum(ready) - baseline[step][1])
        for step, (completed, (unavoidable, _)) in enumerate(zip(completions, baseline)):
            target = self.completion_target
            gain = min(target, completed) - min(target, unavoidable)
            objective += _DISCOUNT**step * _COMPLETION_VALUE * gain
        return objective

    def greedy(self):
        """Plan each step by marginal value, advancing the forecast queue between steps."""
        queued, ready = self.initial_queues()
        baseline = list(self.ready_baseline())
        remaining = [domain.frontier for domain in self.domains]
        seen = set()
        free_domains = self.free_domains
        schedule = []
        previous_offers = self.previous_offers
        for step in range(self.steps):
            limit = min(self.budget(step), math.floor(self.candidate_queue_limit - sum(queued) + 1e-7))
            actions = [0] * len(self.domains)
            schedule.append(actions)
            _, forecast, after_ready = self.advance(queued, ready)
            completions = sum(forecast)
            remaining_service = max(0.0, self.service_capacity - completions)
            ready_room = max(0.0, baseline[step][1] - sum(after_ready))
            shortfall = max(0, self.completion_target - completions)
            offered = 0
            boundaries = [domain.penalty_start(step) for domain in self.domains]

            def completion_gain(i, amount):
                before = queued[i] + actions[i]
                return min(amount, remaining_service, max(0, self.domains[i].completions - before))

            def ready_growth(i, amount):
                before = queued[i] + actions[i]
                room = max(0, ready[i] + self.domains[i].completions - before)
                return max(0, min(amount, room) - completion_gain(i, amount)) if self.model_readiness else 0

            def next_offer(i):
                domain = self.domains[i]
                before = queued[i] + actions[i]
                gain = (
                    domain.value + _COMPLETION_VALUE * min(shortfall, completion_gain(i, 1))
                    - _QUEUE_COST * (domain.penalty(before + 1, step) - domain.penalty(before, step))
                    - _READY_QUEUE_COST * max(0, ready_growth(i, 1) - ready_room)
                )
                whole = math.floor(boundaries[i] - before) if boundaries[i] > before else remaining[i]
                if shortfall and completion_gain(i, 1):
                    whole = min(whole, math.floor(min(domain.completions - before, shortfall)))
                if self.model_readiness and ready_growth(i, 1):
                    whole = min(whole, math.floor(ready_room)) if ready_room else 1
                if self.model_readiness and completion_gain(i, 1) and math.isfinite(remaining_service):
                    whole = min(whole, math.floor(remaining_service))
                return -gain, i, max(1, whole)

            eligible = {i for i, count in enumerate(remaining) if count}
            heap = [next_offer(i) for i in eligible]
            heapq.heapify(heap)
            while limit > 0 and heap:
                cost, i, block = heapq.heappop(heap)
                toward_previous = previous_offers - offered
                move_cost = -_OFFER_CHANGE_COST if toward_previous > 0 else _OFFER_CHANGE_COST
                if cost + move_cost >= 0:
                    break
                if toward_previous > 0:
                    block = min(block, toward_previous)
                if i not in seen:
                    if not self.domains[i].pending and free_domains == 0:
                        eligible.remove(i)
                        continue
                    free_domains -= int(self.domains[i].pending == 0)
                    seen.add(i)
                amount = min(block, limit, remaining[i])
                previous_shortfall = shortfall
                prior_service, prior_room = remaining_service, ready_room
                gain = completion_gain(i, amount)
                ready_room = max(0, ready_room - ready_growth(i, amount))
                remaining_service = max(0, remaining_service - gain)
                shortfall = max(0, shortfall - gain)
                actions[i] += amount
                offered += amount
                remaining[i] -= amount
                limit -= amount
                if not remaining[i]:
                    eligible.remove(i)
                if ((shortfall < 1 and shortfall != previous_shortfall)
                        or (ready_room < 1 and ready_room != prior_room)
                        or (remaining_service < 1 and remaining_service != prior_service)):
                    # Crossing a shared boundary changes every domain's marginal gain.
                    heap = [next_offer(index) for index in eligible]
                    heapq.heapify(heap)
                elif remaining[i]:
                    heapq.heappush(heap, next_offer(i))
            available = [before + amount for before, amount in zip(queued, actions)]
            _, done, ready = self.advance(available, ready)
            previous_offers = offered
            queued = [after - count for after, count in zip(available, done)]
        return schedule

    def solve(self, solve_seconds):
        import numpy as np
        from scipy.optimize import Bounds, LinearConstraint, milp
        from scipy.sparse import coo_matrix

        count = len(self.domains)
        shape = (self.steps, count)
        domain_steps = self.steps * count
        actions, queues, served, excess = np.arange(4 * domain_steps).reshape(4, *shape)
        credited, changes = np.arange(4 * domain_steps, 4 * domain_steps + 2 * self.steps).reshape(2, self.steps)
        inactive = {i: 4 * domain_steps + 2 * self.steps + offset
                    for offset, i in enumerate(i for i, domain in enumerate(self.domains) if not domain.pending)}
        size = 4 * domain_steps + 2 * self.steps + len(inactive)
        if self.model_readiness:
            runnable, release_case = np.arange(size, size + 2 * domain_steps).reshape(2, *shape)
            ready_excess = np.arange(size + 2 * domain_steps, size + 2 * domain_steps + self.steps)
            size += 2 * domain_steps + self.steps
        costs = np.zeros(size)
        upper = np.full(size, np.inf)
        integrality = np.zeros(size)
        integrality[actions.ravel()] = 1
        activation = list(inactive.values())
        integrality[activation] = 1
        upper[activation] = 1
        row_ids, col_ids, coefficients, lower, limits = [], [], [], [], []

        def constrain(terms, limit, *, minimum=-np.inf):
            for column, coefficient in terms:
                row_ids.append(len(limits))
                col_ids.append(column)
                coefficients.append(coefficient)
            lower.append(minimum)
            limits.append(limit)

        constrain(((index, 1) for index in activation), self.free_domains)
        start_queues, start_ready = self.initial_queues()
        for step, (_, ready_limit) in enumerate(self.ready_baseline()):
            upper[credited[step]] = self.completion_target
            costs[credited[step]] = -_DISCOUNT**step * _COMPLETION_VALUE
            constrain([(credited[step], 1)] + [(d, -1) for d in served[step]], 0)
            costs[changes[step]] = _DISCOUNT**step * _OFFER_CHANGE_COST
            previous = self.previous_offers if step == 0 else 0
            difference = [(x, 1) for x in actions[step]]
            if step:
                difference.extend((x, -1) for x in actions[step - 1])
            for sign in (1, -1):
                constrain([(column, sign * weight) for column, weight in difference]
                          + [(changes[step], -1)], sign * previous)
            constrain(((x, 1) for x in actions[step]), self.budget(step))
            constrain(((q, 1) for q in queues[step]), self.candidate_queue_limit)
            if math.isfinite(self.service_capacity):
                constrain(((d, 1) for d in served[step]), self.service_capacity)
            if self.model_readiness:
                costs[ready_excess[step]] = _DISCOUNT**step * _READY_QUEUE_COST
                constrain([(r, 1) for r in runnable[step]] + [(d, -1) for d in served[step]]
                          + [(ready_excess[step], -1)], ready_limit)
        for i, domain in enumerate(self.domains):
            domain_actions = [(x, 1) for x in actions[:, i]]
            if i in inactive:
                constrain(domain_actions + [(inactive[i], -domain.frontier)], 0)
            else:
                constrain(domain_actions, domain.frontier)
            upper[actions[:, i]] = min(domain.frontier, self.refill_budget)
            for step in range(self.steps):
                x, q, slack = actions[step, i], queues[step, i], excess[step, i]
                discount = _DISCOUNT**step
                costs[x] = -discount * domain.value
                costs[slack] = discount * _QUEUE_COST
                d = served[step, i]
                upper[d] = domain.completions
                constrain([(d, 1), (q, -1)], 0)
                if step == 0:
                    constrain([(q, 1), (x, -1)], start_queues[i], minimum=start_queues[i])
                else:
                    constrain([(q, 1), (x, -1), (queues[step - 1, i], -1),
                               (served[step - 1, i], 1)], 0, minimum=0)
                constrain([(q, 1), (slack, -1)], domain.penalty_start(step))
                if self.model_readiness:
                    ready = runnable[step, i]
                    case = release_case[step, i]
                    # ready = min(total queue, prior ready + site opportunities).
                    # The two lower bounds enforce a work-conserving site release.
                    limit = min(self.candidate_queue_limit, start_queues[i] + min(
                        domain.frontier, sum(self.budget(t) for t in range(step + 1)),
                    ))
                    gate = [(ready, 1)]
                    opportunities = domain.completions
                    if step:
                        gate.extend([(runnable[step - 1, i], -1), (served[step - 1, i], 1)])
                    else:
                        opportunities += start_ready[i]
                    constrain([(d, 1), (ready, -1)], 0)
                    if domain.completions == 0:
                        constrain(gate, opportunities, minimum=opportunities)
                        upper[case] = 0
                        continue
                    integrality[case] = 1
                    upper[case] = 1
                    constrain([(ready, 1), (q, -1)], 0)
                    constrain(gate, opportunities)
                    constrain([(q, 1), (ready, -1), (case, limit)], limit)
                    if step:
                        gate_slack = min(self.candidate_queue_limit, start_ready[i] + step * domain.completions)
                        gate_slack += domain.completions
                    else:
                        gate_slack = opportunities
                    constrain([(column, -weight) for column, weight in gate]
                              + [(case, -gate_slack)], -opportunities)

        matrix = coo_matrix((coefficients, (row_ids, col_ids)), shape=(len(limits), size)).tocsc()
        result = milp(c=costs, integrality=integrality, bounds=Bounds(np.zeros(size), upper),
                      constraints=LinearConstraint(matrix, lower, limits),
                      options={"time_limit": solve_seconds, "mip_rel_gap": 0.01})
        if result.x is None:
            return None, result.status, "no_incumbent"
        amounts = result.x[actions]
        if not np.isfinite(amounts).all() or not np.allclose(amounts, np.rint(amounts), rtol=0, atol=1e-5):
            return None, result.status, "invalid_integer_actions"
        schedule = np.rint(amounts).astype(int).tolist()
        plan = (schedule, result.x[served].tolist()) if self.model_readiness else schedule
        return plan, result.status, None


def allocate_jobs(candidates, pending, performance, *, url_budget, max_active_domains,
                  max_outstanding_urls=None, refill_interval_sec=60, horizon_sec=180,
                  probe_urls=8, method="mip", solve_seconds=15, target_qps=0, previous_offers=0,
                  queue_feedback=None, publication_delay_sec=0):
    """Forecast several refills and return only the action for the observed snapshot."""
    started = time.monotonic()
    if method not in ("mip", "greedy"):
        raise ValueError("Job allocation must be mip or greedy")
    if not math.isfinite(target_qps) or target_qps < 0:
        raise ValueError("Target QPS must be finite and nonnegative")
    steps = planning_steps(horizon_sec, refill_interval_sec)
    completion_target = target_qps * refill_interval_sec
    if not math.isfinite(completion_target):
        raise ValueError("Completion target per refill must be finite")
    unique = {row.domain_id: row for row in reversed(list(candidates))
              if math.isfinite(row.allocation_value) and row.allocation_value > 0}
    rows = sorted((row for row in unique.values() if row.available_urls is None or row.available_urls > 0),
                  key=lambda row: (-row.allocation_value, row.domain_id))
    outstanding = sum(pending.values())
    if max_outstanding_urls is None:
        max_outstanding_urls = outstanding + url_budget
    if not rows or url_budget <= 0 or outstanding >= max_outstanding_urls:
        return {}, dict(method="none", elapsed_ms=0, targets={}, planning_steps=steps)

    scale = rows[0].allocation_value
    domains = []
    site_limited_domains = 0
    measured_rates = {}
    successful_rates = {}
    for row in rows:
        feedback = performance.get(row.domain_id, {})
        latency = feedback.get("service_latency_sec")
        parallel = feedback.get("observed_parallelism")
        samples = feedback.get("samples")
        valid = all(isinstance(value, (int, float)) and math.isfinite(value) and value > 0
                    for value in (latency, parallel, samples))
        modeled = parallel / latency if valid and samples >= 3 else None
        observed = feedback.get("observed_completion_qps")
        http_rate = feedback.get("successful_response_qps")
        valid_http_rate = isinstance(http_rate, (int, float)) and math.isfinite(http_rate) and http_rate >= 0
        if valid_http_rate:
            rate = http_rate
            successful_rates[str(row.domain_id)] = round(rate, 2)
        elif feedback.get("successful_response_samples"):
            rate = 0  # Too few outcome samples for a rate. Use the exploration reserve.
        elif isinstance(observed, (int, float)) and math.isfinite(observed) and observed >= 0:
            measured_rates[str(row.domain_id)] = round(observed, 2)
            rate = observed
        else:
            rate = modeled or 0
        completions = min(1_000_000, refill_interval_sec * rate)
        # Keep an exploration incentive for unknown sites. A fresh zero-success
        # observation earns neither discovery value nor an exploratory reserve.
        zero_success = valid_http_rate and http_rate == 0
        normalized = row.allocation_value / scale
        value = 0 if zero_success else _OFFER_CHANGE_COST + (1 - _OFFER_CHANGE_COST) * normalized
        domain_queue = feedback.get("queue", {})
        site_limited = domain_queue.get("site_blocked_urls", 0) > 0 and not any(
            domain_queue.get(key, 0)
            for key in ("ready_urls", "downloader_blocked_urls", "processing_blocked_urls")
        )
        site_limited_domains += site_limited
        reserve_steps = 1 if site_limited else _QUEUE_BUFFER_STEPS
        target = 0 if zero_success else max(probe_urls, reserve_steps * completions)
        domains.append(_Domain(
            domain_id=row.domain_id,
            frontier=min(url_budget * steps, row.available_urls) if row.available_urls is not None else url_budget,
            value=value, pending=pending.get(row.domain_id, 0),
            completions=completions, target=target,
            ready=min(pending.get(row.domain_id, 0), sum(
                domain_queue.get(key, 0) for key in (
                    "ready_urls", "downloader_blocked_urls", "processing_blocked_urls")
            )),
        ))

    # Pending work outside this frontier snapshot occupies capacity throughout the forecast.
    outside = outstanding - sum(domain.pending for domain in domains)
    active = sum(count > 0 for count in pending.values())
    queue = queue_feedback or {}
    ready_total = sum(queue.get(key, 0) for key in (
        "ready_urls", "downloader_blocked_urls", "processing_blocked_urls"))
    # The observed fleet rate can raise the capacity forecast above the soft target.
    real_rates = [stats["successful_response_qps"] for stats in performance.values()
                  if isinstance(stats.get("successful_response_qps"), (int, float))
                  and math.isfinite(stats["successful_response_qps"]) and stats["successful_response_qps"] >= 0]
    service_capacity = max(completion_target, sum(real_rates) * refill_interval_sec)
    problem = _Problem(
        domains, steps, url_budget, min(url_budget, max_outstanding_urls - outstanding),
        max_outstanding_urls - outside, max(0, max_active_domains - active),
        completion_target, previous_offers, model_readiness=bool(queue),
        service_capacity=service_capacity if queue and service_capacity else math.inf,
        lead_fraction=max(0, publication_delay_sec) / refill_interval_sec if queue else 0,
        outside_ready=min(outside, max(0, ready_total - sum(domain.ready for domain in domains))),
    )
    schedule = problem.greedy()
    objective = problem.evaluate(schedule)
    service = None
    used, status, reason = "greedy", None, None
    if method == "mip":
        try:
            proposed, status, reason = problem.solve(solve_seconds)
        except ImportError:
            proposed, reason = None, "solver_unavailable"
        if proposed is not None:
            actions, completions = proposed if isinstance(proposed, tuple) else (proposed, None)
            score = problem.evaluate(actions, completions)
            if score is None:
                reason = "infeasible_incumbent"
            elif score < objective - 1e-7:
                reason = "worse_than_greedy"
            else:
                schedule, service, objective, used = actions, completions, score, "mip"
        if reason:
            log.warning("offer.job_mip_fallback", extra={
                "event": "offer.job_mip_fallback", "solver_status": status, "reason": reason,
            })

    plan = {domain.domain_id: count for domain, count in zip(domains, schedule[0]) if count}
    forecast = list(problem.forecast(schedule, service))
    return plan, dict(
        method=used, solver_status=status, fallback_reason=reason,
        elapsed_ms=round((time.monotonic() - started) * 1000, 3), objective=objective,
        targets={str(domain.domain_id): round(domain.target, 2) for domain in domains},
        allocated_urls=sum(plan.values()), planning_steps=steps,
        refill_interval_sec=refill_interval_sec, target_qps=target_qps,
        observed_completion_qps=measured_rates, successful_response_qps=successful_rates,
        previous_offers=previous_offers,
        crawler_queue=queue, first_refill_budget=problem.first_refill_budget, site_limited_domains=site_limited_domains,
        publication_delay_sec=round(publication_delay_sec, 2),
        predicted_qps_by_step=[round(done / refill_interval_sec, 2) for done in forecast],
        planned_urls_by_step=[sum(actions) for actions in schedule],
    )
