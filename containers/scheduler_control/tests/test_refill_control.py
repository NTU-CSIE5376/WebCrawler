from containers.scheduler_control.offerer.refill_control import allocate_urls, should_refill
from containers.scheduler_control.offerer.selection.base import CandidateDomain


def allocate(rates, *, budget=3000, pending=None, slots=20, ranks=None, supply=None):
    candidates = [CandidateDomain(i, 0, score, (supply or {}).get(i, 5000))
                  for i, score in [(1, .95), (2, .95), (3, .9), (4, .8)]]
    return allocate_urls(candidates, pending or {}, rates, ranks or {}, budget=budget,
                         free_slots=slots, interval=60, publication_delay=0,
                         horizon_end=200, probe_urls=8)


def test_gate_accounts_for_delays_and_shared_saturation():
    def refill(queue, domain):
        return should_refill({1: domain}, queue, 10000, 50, now=0)

    assert not refill({"processing_saturated": True}, {})
    assert not refill({"ready_urls": 9999, "active_downloads": 1}, {})
    site = {"queue": {"site_blocked_urls": 5000}, "successful_response_qps": 1}
    assert refill({"ready_urls": 9799}, site)
    assert not refill({"ready_urls": 9800}, site)
    assert refill({"ready_urls": 9800}, dict(site, service_unavailable_until=300,
                                               service_unavailable_urls=5000))


def test_reserve_only_for_measured_domains_then_share_by_domain_score():
    rates = {i: {"successful_response_qps": 1} for i in (1, 2)}
    rates[3] = {"successful_response_qps": 40}
    rates[4] = {"successful_response_qps": 100}
    assert allocate(rates, ranks={1: 20, 2: 21}) == {1: 600, 2: 900, 3: 1500}
    assert allocate(rates, ranks={1: 1, 2: 2}, supply={1: 10}) == {1: 10, 2: 590, 3: 2400}
    assert allocate(rates) == {1: 60, 2: 60, 3: 2400, 4: 480}


def test_reservations_obey_current_work_and_remaining_slots():
    rates = {1: {"successful_response_qps": 0, "active_successful_response_qps": 12},
             2: {"successful_response_qps": 2},
             3: {"successful_response_qps": 1, "queue": {"site_blocked_urls": 1}}}
    assert allocate(rates, ranks={1: 1, 2: 2, 3: 21}, pending={2: 120}) == {3: 60, 4: 8}
    assert allocate(rates, ranks={2: 1}, slots=0, pending={3: 1}) == {3: 59}
    assert allocate(rates, ranks={2: 1}, slots=1, budget=7) == {2: 7}
