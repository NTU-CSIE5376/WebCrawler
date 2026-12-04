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
_SLOPES = (1, 4, 16)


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
    bonus: float
    pending: int
    completions: float
    target: float

    def bands(self, step):
        """Remaining widths of the first two penalty bands after baseline work."""
        queued = max(0, self.pending - step * self.completions)
        excess = max(0, queued - self.target)
        return (
            max(0, self.target - excess),
            max(0, min(self.target, 2 * self.target - excess)),
        )

    def penalty_start(self, step):
        baseline = max(0, self.pending - step * self.completions)
        return max(baseline, self.target)

    def penalty(self, queued, step):
        excess = max(0, queued - self.penalty_start(step))
        first, second = self.bands(step)
        return (
            min(excess, first)
            + 4 * min(max(0, excess - first), second)
            + 16 * max(0, excess - first - second)
        )


@dataclass(frozen=True)
class _Problem:
    domains: list[_Domain]
    steps: int
    refill_budget: int
    candidate_queue_limit: int
    free_domains: int
    overload_penalty: float

    def evaluate(self, schedule):
        """Replay integer actions against the same queue model used by the MIP."""
        if len(schedule) != self.steps or any(len(actions) != len(self.domains) for actions in schedule):
            return None
        queued = [domain.pending for domain in self.domains]
        remaining = [domain.frontier for domain in self.domains]
        seen = set()
        free_domains = self.free_domains
        objective = 0.0
        for step, actions in enumerate(schedule):
            total = sum(actions)
            if total > self.refill_budget or sum(queued) + total > self.candidate_queue_limit + 1e-7:
                return None
            for i, (domain, amount) in enumerate(zip(self.domains, actions)):
                if not 0 <= amount <= remaining[i]:
                    return None
                if amount and i not in seen:
                    seen.add(i)
                    free_domains -= int(domain.pending == 0)
                    objective += domain.bonus
                remaining[i] -= amount
                after = queued[i] + amount
                objective += _DISCOUNT**step * (
                    domain.value * amount - self.overload_penalty * domain.penalty(after, step)
                )
                queued[i] = max(0, after - domain.completions)
            if free_domains < 0:
                return None
        return objective

    def greedy(self):
        """Plan each step by marginal value, advancing the forecast queue between steps."""
        queued = [domain.pending for domain in self.domains]
        remaining = [domain.frontier for domain in self.domains]
        seen = set()
        free_domains = self.free_domains
        schedule = []
        for step in range(self.steps):
            limit = min(self.refill_budget, math.floor(self.candidate_queue_limit - sum(queued) + 1e-7))
            actions = [0] * len(self.domains)
            schedule.append(actions)
            boundaries = []
            for domain in self.domains:
                start = domain.penalty_start(step)
                first, second = domain.bands(step)
                boundaries.append((start, start + first, start + first + second))

            def next_offer(i):
                domain = self.domains[i]
                before = queued[i] + actions[i]
                gain = _DISCOUNT**step * (
                    domain.value - self.overload_penalty
                    * (domain.penalty(before + 1, step) - domain.penalty(before, step))
                )
                if i not in seen:
                    return -gain - domain.bonus, i, 1
                # All whole URLs before the next breakpoint have the same gain.
                whole = next((math.floor(boundary - before) for boundary in boundaries[i]
                              if boundary > before), remaining[i])
                return -gain, i, max(1, whole)

            heap = [next_offer(i) for i, count in enumerate(remaining) if count]
            heapq.heapify(heap)
            while limit > 0 and heap:
                cost, i, block = heapq.heappop(heap)
                if cost >= 0:
                    break
                if i not in seen:
                    if not self.domains[i].pending and free_domains == 0:
                        continue
                    free_domains -= int(self.domains[i].pending == 0)
                    seen.add(i)
                amount = min(block, limit, remaining[i])
                actions[i] += amount
                remaining[i] -= amount
                limit -= amount
                if remaining[i]:
                    heapq.heappush(heap, next_offer(i))
            queued = [max(0, before + amount - domain.completions)
                      for domain, before, amount in zip(self.domains, queued, actions)]
        return schedule

    def solve(self, solve_seconds):
        import numpy as np
        from scipy.optimize import Bounds, LinearConstraint, milp
        from scipy.sparse import coo_matrix

        count = len(self.domains)
        actions = np.arange(self.steps * count).reshape(self.steps, count)
        selected = np.arange(actions.size, actions.size + count)
        queues = np.arange(actions.size + count, 2 * actions.size + count).reshape(actions.shape)
        bands = np.arange(2 * actions.size + count, 5 * actions.size + count).reshape(*actions.shape, 3)
        size = 5 * actions.size + count
        costs = np.zeros(size)
        upper = np.full(size, np.inf)
        integrality = np.zeros(size)
        integrality[actions.ravel()] = 1
        integrality[selected] = 1
        upper[selected] = 1
        row_ids, col_ids, coefficients, limits = [], [], [], []

        def constrain(terms, limit):
            for column, coefficient in terms:
                row_ids.append(len(limits))
                col_ids.append(column)
                coefficients.append(coefficient)
            limits.append(limit)

        constrain(((selected[i], 1) for i, domain in enumerate(self.domains) if not domain.pending),
                  self.free_domains)
        for step in range(self.steps):
            constrain(((x, 1) for x in actions[step]), self.refill_budget)
            constrain(((q, 1) for q in queues[step]), self.candidate_queue_limit)
        for i, domain in enumerate(self.domains):
            domain_actions = [(x, 1) for x in actions[:, i]]
            constrain(domain_actions + [(selected[i], -domain.frontier)], 0)
            constrain([(x, -1) for x in actions[:, i]] + [(selected[i], 1)], 0)
            costs[selected[i]] = -domain.bonus
            upper[actions[:, i]] = min(domain.frontier, self.refill_budget)
            for step in range(self.steps):
                x, q, slack = actions[step, i], queues[step, i], bands[step, i]
                discount = _DISCOUNT**step
                costs[x] = -discount * domain.value
                costs[slack] = [discount * self.overload_penalty * slope for slope in _SLOPES]
                upper[slack[:2]] = domain.bands(step)
                # Post-admission queue is at least this action and whatever did not finish.
                if step == 0:
                    constrain([(x, 1), (q, -1)], -domain.pending)
                else:
                    constrain([(x, 1), (q, -1)], 0)
                    constrain([(queues[step - 1, i], 1), (x, 1), (q, -1)], domain.completions)
                constrain([(q, 1)] + [(band, -1) for band in slack], domain.penalty_start(step))

        matrix = coo_matrix((coefficients, (row_ids, col_ids)), shape=(len(limits), size)).tocsc()
        result = milp(c=costs, integrality=integrality, bounds=Bounds(np.zeros(size), upper),
                      constraints=LinearConstraint(matrix, -np.inf, limits),
                      options={"time_limit": solve_seconds, "mip_rel_gap": 0.01})
        if result.x is None:
            return None, result.status, "no_incumbent"
        amounts = result.x[actions]
        if not np.isfinite(amounts).all() or not np.allclose(amounts, np.rint(amounts), rtol=0, atol=1e-5):
            return None, result.status, "invalid_integer_actions"
        return np.rint(amounts).astype(int).tolist(), result.status, None


def allocate_jobs(candidates, pending, performance, *, url_budget, max_active_domains,
                  max_outstanding_urls=None, refill_interval_sec=60, horizon_sec=180,
                  probe_urls=8, overload_penalty=0.2, method="mip", solve_seconds=15):
    """Forecast several refills and return only the action for the observed snapshot."""
    started = time.monotonic()
    if method not in ("mip", "greedy"):
        raise ValueError("Job allocation must be mip or greedy")
    steps = planning_steps(horizon_sec, refill_interval_sec)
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
    for row in rows:
        feedback = performance.get(row.domain_id, {})
        latency = feedback.get("service_latency_sec")
        parallel = feedback.get("observed_parallelism")
        samples = feedback.get("samples")
        valid = all(isinstance(value, (int, float)) and math.isfinite(value) and value > 0
                    for value in (latency, parallel, samples))
        completions = min(1_000_000, refill_interval_sec * parallel / latency) if valid and samples >= 3 else 0
        value = row.allocation_value / scale
        bonus = value * probe_urls * 0.2 / (math.sqrt(samples + 1) if valid else 1)
        domains.append(_Domain(
            domain_id=row.domain_id,
            frontier=min(url_budget * steps, row.available_urls) if row.available_urls is not None else url_budget,
            value=value, bonus=bonus, pending=pending.get(row.domain_id, 0),
            completions=completions, target=max(probe_urls, _QUEUE_BUFFER_STEPS * completions),
        ))

    # Pending work outside this frontier snapshot occupies capacity throughout the forecast.
    outside = outstanding - sum(domain.pending for domain in domains)
    active = sum(count > 0 for count in pending.values())
    problem = _Problem(domains, steps, url_budget, max_outstanding_urls - outside,
                       max(0, max_active_domains - active), overload_penalty)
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
    return plan, dict(
        method=used, solver_status=status, fallback_reason=reason,
        elapsed_ms=round((time.monotonic() - started) * 1000, 3), objective=objective,
        targets={str(domain.domain_id): round(domain.target, 2) for domain in domains},
        allocated_urls=sum(plan.values()), planning_steps=steps,
        refill_interval_sec=refill_interval_sec,
        planned_urls_by_step=[sum(actions) for actions in schedule],
    )
