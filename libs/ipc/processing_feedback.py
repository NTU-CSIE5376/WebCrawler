"""Bounded measured processing feedback; no site-policy or business-score fields."""
from collections import deque
import math
import statistics
import time


class ProcessingFeedback:
    def __init__(self, window_sec=120, max_domains=2000, max_samples=512, *, response_window_sec=None):
        self.window_sec = window_sec
        self.response_window_sec = window_sec if response_window_sec is None else response_window_sec
        if not math.isfinite(self.response_window_sec) or not 0 < self.response_window_sec <= window_sec:
            raise ValueError("Response window must be positive and within the service history")
        self.max_domains = max_domains
        self.max_samples = max_samples
        self.domains = {}
        self.success_counts = deque(maxlen=math.ceil(self.response_window_sec) + 1)
        self.first_outcome_second = None

    def _entry(self, domain_id, now):
        if domain_id not in self.domains:
            if len(self.domains) >= self.max_domains:
                oldest = min(self.domains, key=lambda key: self.domains[key]['touched'])
                del self.domains[oldest]
            self.domains[domain_id] = dict(samples=deque(maxlen=self.max_samples),
                                          outcomes=deque(maxlen=self.max_samples),
                                          active=deque(maxlen=self.max_samples), touched=now)
        entry = self.domains[domain_id]
        entry['touched'] = now
        return entry

    def admitted(self, domain_id, active, *, now=None):
        now = time.monotonic() if now is None else now
        self._entry(domain_id, now)['active'].append((now, active))

    def completed(self, domain_id, latency_sec, *, http_success=None, now=None):
        if not math.isfinite(latency_sec) or latency_sec <= 0:
            return
        now = time.monotonic() if now is None else now
        self._entry(domain_id, now)['samples'].append((now, latency_sec))
        if http_success is not None:
            self.downloaded(domain_id, latency_sec, http_success=http_success, now=now)

    def downloaded(self, domain_id, latency_sec, *, http_success, now=None):
        if not math.isfinite(latency_sec) or latency_sec <= 0:
            return
        now = time.monotonic() if now is None else now
        self._entry(domain_id, now)['outcomes'].append((now, latency_sec, http_success))
        second = math.floor(now)
        if self.first_outcome_second is None:
            self.first_outcome_second = second
        if http_success:
            if self.success_counts and self.success_counts[-1][0] == second:
                self.success_counts[-1][1] += 1
            else:
                self.success_counts.append([second, 1])

    def crawler_successful_response_qps(self, *, now=None):
        if self.first_outcome_second is None:
            return None
        now = time.monotonic() if now is None else now
        end = math.floor(now)
        start = max(self.first_outcome_second, end - math.ceil(self.response_window_sec))
        if end <= start:
            return None
        # Use complete seconds and count every success, independently of the
        # capped per-domain samples used to estimate latency.
        successful = sum(count for second, count in self.success_counts if start <= second < end)
        return successful / (end - start)

    def snapshot(self, *, now=None, wall_time=None):
        now = time.monotonic() if now is None else now
        result = {}
        response_start = now - self.response_window_sec
        for domain_id, entry in list(self.domains.items()):
            if now - entry['touched'] > self.window_sec:
                del self.domains[domain_id]
                continue
            for key in ('samples', 'active'):
                queue = entry[key]
                while queue and queue[0][0] < now - self.window_sec:
                    queue.popleft()
            while entry['outcomes'] and entry['outcomes'][0][0] < response_start:
                entry['outcomes'].popleft()
            samples = [latency for _, latency in entry['samples']]
            outcomes = entry['outcomes']
            active = max((value for _, value in entry['active']), default=0)
            if active and (samples or outcomes):
                domain = result[str(domain_id)] = dict(samples=len(samples), observed_parallelism=active)
                if samples:
                    latency = statistics.fmean(samples)
                    domain.update(service_latency_sec=latency,
                                  service_latency_p90_sec=sorted(samples)[min(len(samples)-1,int(.9*len(samples)))],
                                  estimated_completion_rate=active/latency)
                if outcomes:
                    domain['successful_response_samples'] = len(outcomes)
                if len(outcomes) >= 3:
                    first_end, first_duration, _ = outcomes[0]
                    elapsed = now - max(response_start, first_end - first_duration)
                    successful = sum(received for _, _, received in outcomes)
                    domain['successful_response_qps'] = successful / max(1.0, elapsed)
                    # Parallel requests share elapsed time. Merge their service
                    # intervals and exclude gaps with no admitted work.
                    intervals = sorted((max(response_start, end - duration), end)
                                       for end, duration, _ in outcomes)
                    active_elapsed = 0.0
                    covered_until = response_start
                    for start, end in intervals:
                        active_elapsed += max(0, end - max(start, covered_until))
                        covered_until = max(covered_until, end)
                    domain['active_successful_response_qps'] = successful / max(1.0, active_elapsed)
        return dict(version=1, generated_at=time.time() if wall_time is None else wall_time,
                    window_sec=self.window_sec, response_window_sec=self.response_window_sec,
                    domains=result)
