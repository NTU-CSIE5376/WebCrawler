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

    def budget(self, step):
        return self.first_refill_budget if step == 0 else self.refill_budget

    def forecast(self, schedule):
        queued = [domain.pending for domain in self.domains]
        for actions in schedule:
            available = [before + amount for before, amount in zip(queued, actions)]
            completed = [min(after, domain.completions) for domain, after in zip(self.domains, available)]
            yield sum(completed)
            queued = [after - done for after, done in zip(available, completed)]

    def evaluate(self, schedule):
        """Replay integer actions against the same queue model used by the MIP."""
        if len(schedule) != self.steps or any(len(actions) != len(self.domains) for actions in schedule):
            return None
        queued = [domain.pending for domain in self.domains]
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
                queued[i] = max(0, after - domain.completions)
            if free_domains < 0:
                return None
        baseline = self.forecast([[0] * len(self.domains)] * self.steps)
        cumulative = baseline_cumulative = 0.0
        for step, (completed, unavoidable) in enumerate(zip(self.forecast(schedule), baseline)):
            cumulative += completed
            baseline_cumulative += unavoidable
            target = (step + 1) * self.completion_target
            gain = min(target, cumulative) - min(target, baseline_cumulative)
            objective += _DISCOUNT**step * _COMPLETION_VALUE * gain
        return objective

    def greedy(self):
        """Plan each step by marginal value, advancing the forecast queue between steps."""
        queued = [domain.pending for domain in self.domains]
        remaining = [domain.frontier for domain in self.domains]
        seen = set()
        free_domains = self.free_domains
        schedule = []
        completed_before = 0.0
        previous_offers = self.previous_offers
        for step in range(self.steps):
            limit = min(self.budget(step), math.floor(self.candidate_queue_limit - sum(queued) + 1e-7))
            actions = [0] * len(self.domains)
            schedule.append(actions)
            completions = sum(min(before, domain.completions) for before, domain in zip(queued, self.domains))
            shortfall = max(0, (step + 1) * self.completion_target - completed_before - completions)
            offered = 0
            boundaries = [domain.penalty_start(step) for domain in self.domains]

            def completion_gain(i, amount):
                before = queued[i] + actions[i]
                return min(amount, max(0, self.domains[i].completions - before))

            def next_offer(i):
                domain = self.domains[i]
                before = queued[i] + actions[i]
                gain = (
                    domain.value + _COMPLETION_VALUE * min(shortfall, completion_gain(i, 1))
                    - _QUEUE_COST * (domain.penalty(before + 1, step) - domain.penalty(before, step))
                )
                whole = math.floor(boundaries[i] - before) if boundaries[i] > before else remaining[i]
                if shortfall and completion_gain(i, 1):
                    whole = min(whole, math.floor(min(domain.completions - before, shortfall)))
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
                shortfall = max(0, shortfall - completion_gain(i, amount))
                actions[i] += amount
                offered += amount
                remaining[i] -= amount
                limit -= amount
                if not remaining[i]:
                    eligible.remove(i)
                if shortfall < 1 and shortfall != previous_shortfall:
                    # A fractional or exhausted target changes every domain's marginal gain.
                    heap = [next_offer(index) for index in eligible]
                    heapq.heapify(heap)
                elif remaining[i]:
                    heapq.heappush(heap, next_offer(i))
            available = [before + amount for before, amount in zip(queued, actions)]
            done = [min(after, domain.completions) for domain, after in zip(self.domains, available)]
            completed_before += sum(done)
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
        baseline = self.forecast([[0] * count] * self.steps)
        baseline_cumulative = 0.0
        for step, unavoidable in enumerate(baseline):
            baseline_cumulative += unavoidable
            target = (step + 1) * self.completion_target
            lower_credit = min(target, baseline_cumulative)
            upper[credited[step]] = target - lower_credit
            costs[credited[step]] = -_DISCOUNT**step * _COMPLETION_VALUE
            constrain([(credited[step], 1)] + [(d, -1) for d in served[:step + 1].ravel()],
                      -lower_credit)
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
                    constrain([(q, 1), (x, -1)], domain.pending, minimum=domain.pending)
                else:
                    constrain([(q, 1), (x, -1), (queues[step - 1, i], -1),
                               (served[step - 1, i], 1)], 0, minimum=0)
                constrain([(q, 1), (slack, -1)], domain.penalty_start(step))

        matrix = coo_matrix((coefficients, (row_ids, col_ids)), shape=(len(limits), size)).tocsc()
        result = milp(c=costs, integrality=integrality, bounds=Bounds(np.zeros(size), upper),
                      constraints=LinearConstraint(matrix, lower, limits),
                      options={"time_limit": solve_seconds, "mip_rel_gap": 0.01})
        if result.x is None:
            return None, result.status, "no_incumbent"
        amounts = result.x[actions]
        if not np.isfinite(amounts).all() or not np.allclose(amounts, np.rint(amounts), rtol=0, atol=1e-5):
            return None, result.status, "invalid_integer_actions"
        return np.rint(amounts).astype(int).tolist(), result.status, None


def allocate_jobs(candidates, pending, performance, *, url_budget, max_active_domains,
                  max_outstanding_urls=None, refill_interval_sec=60, horizon_sec=180,
                  probe_urls=8, method="mip", solve_seconds=15, target_qps=0, previous_offers=0,
                  queue_feedback=None):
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
    for row in rows:
        feedback = performance.get(row.domain_id, {})
        latency = feedback.get("service_latency_sec")
        parallel = feedback.get("observed_parallelism")
        samples = feedback.get("samples")
        valid = all(isinstance(value, (int, float)) and math.isfinite(value) and value > 0
                    for value in (latency, parallel, samples))
        modeled = parallel / latency if valid and samples >= 3 else None
        observed = feedback.get("observed_completion_qps")
        if isinstance(observed, (int, float)) and math.isfinite(observed) and observed >= 0:
            measured_rates[str(row.domain_id)] = round(observed, 2)
            rate = observed
        else:
            rate = modeled or 0
        completions = min(1_000_000, refill_interval_sec * rate)
        # Preserve value ordering while keeping any eligible URL worth starting
        # when the offer rate was zero and the queue still has room.
        normalized = row.allocation_value / scale
        value = _OFFER_CHANGE_COST + (1 - _OFFER_CHANGE_COST) * normalized
        domain_queue = feedback.get("queue", {})
        site_limited = domain_queue.get("site_blocked_urls", 0) > 0 and not any(
            domain_queue.get(key, 0)
            for key in ("ready_urls", "downloader_blocked_urls", "processing_blocked_urls")
        )
        site_limited_domains += site_limited
        reserve_steps = 1 if site_limited else _QUEUE_BUFFER_STEPS
        domains.append(_Domain(
            domain_id=row.domain_id,
            frontier=min(url_budget * steps, row.available_urls) if row.available_urls is not None else url_budget,
            value=value, pending=pending.get(row.domain_id, 0),
            completions=completions, target=max(probe_urls, reserve_steps * completions),
        ))

    # Pending work outside this frontier snapshot occupies capacity throughout the forecast.
    outside = outstanding - sum(domain.pending for domain in domains)
    active = sum(count > 0 for count in pending.values())
    queue = queue_feedback or {}
    shared_blocked = queue.get("downloader_blocked_urls", 0) + queue.get("processing_blocked_urls", 0)
    first_budget = url_budget
    if queue.get("processing_saturated") or shared_blocked:
        observed = [stats["observed_completion_qps"] for stats in performance.values()
                    if isinstance(stats.get("observed_completion_qps"), (int, float))
                    and math.isfinite(stats["observed_completion_qps"])
                    and stats["observed_completion_qps"] >= 0]
        replacement = math.floor(sum(observed) * refill_interval_sec) if observed else previous_offers
        if completion_target:
            replacement = min(replacement, math.floor(completion_target))
        waiting = shared_blocked + queue.get("ready_urls", 0)
        first_budget = min(url_budget, max(0, replacement - waiting))
    problem = _Problem(domains, steps, url_budget, first_budget, max_outstanding_urls - outside,
                       max(0, max_active_domains - active), completion_target, previous_offers)
    schedule = problem.greedy()
    objective = problem.evaluate(schedule)
    used, status, reason = "greedy", None, None
    if method == "mip":
        try:
            proposed, status, reason = problem.solve(solve_seconds)
        except ImportError:
            proposed, reason = None, "solver_unavailable"
        if proposed is not None:
            score = problem.evaluate(proposed)
            if score is None:
                reason = "infeasible_incumbent"
            elif score < objective - 1e-7:
                reason = "worse_than_greedy"
            else:
                schedule, objective, used = proposed, score, "mip"
        if reason:
            log.warning("offer.job_mip_fallback", extra={
                "event": "offer.job_mip_fallback", "solver_status": status, "reason": reason,
            })

    plan = {domain.domain_id: count for domain, count in zip(domains, schedule[0]) if count}
    forecast = list(problem.forecast(schedule))
    return plan, dict(
        method=used, solver_status=status, fallback_reason=reason,
        elapsed_ms=round((time.monotonic() - started) * 1000, 3), objective=objective,
        targets={str(domain.domain_id): round(domain.target, 2) for domain in domains},
        allocated_urls=sum(plan.values()), planning_steps=steps,
        refill_interval_sec=refill_interval_sec, target_qps=target_qps,
        observed_completion_qps=measured_rates, previous_offers=previous_offers,
        crawler_queue=queue, first_refill_budget=first_budget, site_limited_domains=site_limited_domains,
        predicted_qps_by_step=[round(done / refill_interval_sec, 2) for done in forecast],
        planned_urls_by_step=[sum(actions) for actions in schedule],
    )
