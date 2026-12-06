import pytest
from containers.scheduler_control.offerer.latency_allocation import allocate_jobs
from containers.scheduler_control.offerer.selection.base import CandidateDomain


def candidate(key,value,available=1000):
    return CandidateDomain(key,0,value,available_urls=available,url_score=value)


def stats(latency,parallel=1,samples=60):
    return dict(service_latency_sec=latency,observed_parallelism=parallel,samples=samples)


def solve(rows,pending=None,performance=None,**options):
    return allocate_jobs(rows,pending or {},performance or {},url_budget=options.pop('url_budget',200),
        max_active_domains=options.pop('max_active_domains',200),
        horizon_sec=options.pop('horizon_sec', 60), **options)


@pytest.mark.parametrize('method',['mip','greedy'])
def test_valuable_domain_can_exceed_its_observed_capacity(method):
    plan,info=solve([candidate(1,10),candidate(2,1)],performance={1:stats(10),2:stats(1)},method=method)
    assert plan[1] > 6  # Allow a reserve above forecast completions.
    assert sum(plan.values())<=200
    if method=='mip':assert info['method']=='mip'


def test_latency_reduces_slow_domain_work_without_making_it_a_hard_limit():
    plan,info=solve([candidate(1,1),candidate(2,1)],performance={1:stats(1),2:stats(10)},url_budget=1000)
    assert plan[1]>plan[2]
    assert plan[2] > 6


def test_existing_backlog_is_penalized_without_infeasibility():
    plan,info=solve([candidate(1,10),candidate(2,1)],pending={1:500},performance={1:stats(10),2:stats(1)})
    assert plan.get(1,0)==0 and plan[2]>0
    assert info['method']=='mip'


@pytest.mark.parametrize('method', ['mip', 'greedy'])
def test_valuable_domain_can_take_entire_refill(method):
    plan,_=solve([candidate(1,10),candidate(2,0.1)], performance={1:stats(1, parallel=10)},
                 url_budget=400, method=method)
    assert plan == {1: 400}


@pytest.mark.parametrize('method', ['mip', 'greedy'])
def test_refill_can_use_more_than_sixteen_domains_with_limited_frontiers(method):
    rows = [candidate(key, 1, available=3) for key in range(1, 21)]
    plan,_=solve(rows, url_budget=100, method=method)
    assert plan == {key: 3 for key in range(1, 21)}


def test_existing_domains_can_refill_when_no_new_domain_slots_remain():
    plan,_=solve([candidate(1,1),candidate(2,100)],pending={1:1},max_active_domains=1)
    assert set(plan)=={1}


def test_unknown_domains_get_bounded_exploratory_work():
    plan,info=solve([candidate(1,10)],url_budget=2048)
    assert info['targets']['1']==8
    assert plan[1] == 8


def test_mip_is_at_least_as_good_as_marginal_greedy():
    rows=[candidate(1,10,1),candidate(2,9,100)]
    greedy,g=solve(rows,max_active_domains=1,method="greedy")
    mip,m=solve(rows,max_active_domains=1)
    assert m['method']=='mip' and m['objective']>=g['objective']


def test_receding_horizon_preserves_room_for_later_refills():
    rows = [candidate(1, 10), candidate(2, 6)]
    performance = {1: stats(2), 2: stats(10)}
    options = dict(url_budget=100, max_outstanding_urls=100)
    one_step, _ = solve(rows, {2: 50}, performance, **options)
    plan, info = solve(rows, {2: 50}, performance, horizon_sec=180, **options)

    assert info["method"] == "mip"
    assert one_step == {1: 50}
    assert 0 < sum(plan.values()) < sum(one_step.values())
    assert info["planned_urls_by_step"][0] == sum(plan.values())
    assert sum(info["planned_urls_by_step"][1:]) > 0


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_forecast_preserves_frontier_and_outstanding_limits(method):
    plan, info = solve(
        [candidate(1, 10, available=12)], {1: 4, 99: 6}, {1: stats(12)},
        url_budget=20, max_outstanding_urls=15, horizon_sec=180, method=method,
    )

    assert 0 < plan[1] <= 5  # Only live inventory determines the first refill's room.
    assert sum(info["planned_urls_by_step"]) <= 12
    assert info["planned_urls_by_step"][1] <= 5 + (5 - plan[1])


def test_high_value_can_explore_above_forecast_capacity():
    plan, info = solve([candidate(1, 10)], performance={1: stats(10)}, horizon_sec=180)

    assert info["method"] == "mip"
    assert plan[1] > 6  # 60 seconds / 10 seconds per completion.


def test_solver_incumbent_cannot_spend_the_same_frontier_twice(monkeypatch):
    from containers.scheduler_control.offerer import latency_allocation

    monkeypatch.setattr(latency_allocation._Problem, "solve",
                        lambda *_: ([[5], [5], [5]], 0, None))
    plan, info = solve([candidate(1, 10, available=5)], horizon_sec=180)

    assert plan == {1: 5}
    assert info["method"] == "greedy"
    assert info["fallback_reason"] == "infeasible_incumbent"


def test_solver_time_limit_can_keep_a_feasible_incumbent(monkeypatch):
    from containers.scheduler_control.offerer import latency_allocation

    monkeypatch.setattr(latency_allocation._Problem, "solve",
                        lambda *_: ([[5], [0], [0]], 1, None))
    plan, info = solve([candidate(1, 10, available=5)], horizon_sec=180)

    assert plan == {1: 5}
    assert info["method"] == "mip"
    assert info["solver_status"] == 1


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_soft_qps_target_can_shift_work_to_a_domain_that_can_finish_it(method):
    candidates = [candidate(1, 10), candidate(2, 1)]
    performance = {2: stats(1)}
    control, _ = solve(candidates, performance=performance, url_budget=6, method=method)
    plan, info = solve(candidates, performance=performance, url_budget=6, target_qps=0.1, method=method)

    assert control == {1: 6}
    assert plan == {2: 6}
    assert info["predicted_qps_by_step"] == [0.1]


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_soft_qps_target_allows_more_work_and_can_be_missed(method):
    options = dict(performance={1: stats(1)}, target_qps=0.1, method=method)
    above, info = solve([candidate(1, 10)], url_budget=20, **options)
    below, short = solve([candidate(1, 10, available=2)], url_budget=20, **options)

    assert above == {1: 20}
    assert info["predicted_qps_by_step"][0] > info["target_qps"]
    assert below == {1: 2}
    assert short["predicted_qps_by_step"][0] < short["target_qps"]


def test_observed_drain_corrects_rate_estimate_with_backlog():
    performance = {1: {**stats(1, parallel=10), "observed_completion_qps": 2}}
    _, info = solve([candidate(1, 10)], {1: 600}, performance, target_qps=50)

    assert info["observed_completion_qps"] == {"1": 2}
    assert info["predicted_qps_by_step"] == [2.0]


def test_move_penalty_prefers_a_steady_refill_after_an_observed_offer():
    options = dict(performance={1: stats(10)}, url_budget=20, horizon_sec=180)
    _, cold = solve([candidate(1, 10)], **options)
    _, warm = solve([candidate(1, 10)], previous_offers=9, **options)

    assert cold["planned_urls_by_step"][0] == 8
    assert warm["planned_urls_by_step"][:2] == [9, 9]


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_offer_change_penalty_yields_to_hard_inventory_limit(method):
    plan, _ = solve([candidate(1, 10)], {99: 8}, {1: stats(1)},
                    max_outstanding_urls=10, previous_offers=50, method=method)
    assert plan == {1: 2}


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_shared_backlog_does_not_make_the_first_refill_infeasible(method):
    rows = [candidate(1, 10), candidate(2, 9)]
    feedback = {
        1: {"successful_response_qps": .5, "queue": {"processing_blocked_urls": 200}},
        2: {"successful_response_qps": 2},
    }
    queue = {"processing_saturated": True, "processing_blocked_urls": 200}
    plan, info = solve(rows, pending={1: 200}, performance=feedback, queue_feedback=queue,
                       target_qps=2, horizon_sec=180, publication_delay_sec=30, method=method)

    assert plan[2] > 0
    assert info["first_refill_budget"] == 200
    assert info["predicted_qps_by_step"][0] >= 2
    assert info["publication_delay_sec"] == 30


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_site_blocking_shifts_work_without_reducing_crawler_budget(method):
    rows = [candidate(1, 10), candidate(2, 9)]
    rates = {1: stats(2), 2: stats(2)}
    only_site_blocked = {**rates, 1: {**rates[1], "queue": {"site_blocked_urls": 35}}}
    plan, info = solve(rows, {1: 35}, only_site_blocked, url_budget=20,
                       queue_feedback={"site_blocked_urls": 35}, method=method)

    assert plan == {2: 20}
    assert info["first_refill_budget"] == 20
    assert info["site_limited_domains"] == 1
    assert info["targets"]["1"] == 30


@pytest.mark.parametrize("method", ["mip", "greedy"])
def test_confirmed_zero_success_rate_overrides_acknowledged_job_drain(method):
    rows = [candidate(1, 10), candidate(2, 9)]
    performance = {
        1: {**stats(0.005, parallel=64), "observed_completion_qps": 200,
            "successful_response_qps": 0},
        2: {"successful_response_qps": 2},
    }
    plan, info = solve(rows, performance=performance, url_budget=200, target_qps=2,
                       horizon_sec=180, method=method)

    assert info["successful_response_qps"]["1"] == 0
    assert info["targets"]["1"] == 0
    assert 1 not in plan
    assert plan[2] >= 120


def test_ready_and_site_blocked_inventory_have_different_shared_queue_costs():
    from containers.scheduler_control.offerer.latency_allocation import _Domain, _Problem

    def problem(ready):
        return _Problem([_Domain(1, 1000, 1, 160, 30, 1000, ready)], 1, 200, 200, 1000, 1,
                        120, 0, model_readiness=True, service_capacity=120)

    ready = problem(160)
    site_blocked = problem(0)
    assert ready.evaluate([[120]]) < site_blocked.evaluate([[120]])
    assert list(ready.forecast([[120]])) == list(site_blocked.forecast([[120]])) == [30]
