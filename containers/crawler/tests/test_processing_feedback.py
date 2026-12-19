from libs.ipc.processing_feedback import ProcessingFeedback


def test_latency_and_observed_parallelism_are_reported_without_policy_fields():
    stats=ProcessingFeedback(window_sec=120)
    stats.admitted(1944,6,now=10)
    for latency in (1,2,3,4):stats.completed(1944,latency,now=11)
    report=stats.snapshot(now=12,wall_time=100)
    domain=report['domains']['1944']
    assert domain['service_latency_sec']==2.5
    assert domain['observed_parallelism']==6
    assert domain['estimated_completion_rate']==2.4
    assert domain['samples']==4
    assert 'max_qps' not in domain and 'concurrency_limit' not in domain
    assert stats.snapshot(now=200)['domains']=={}


def test_feedback_storage_is_bounded():
    stats=ProcessingFeedback(max_domains=2,max_samples=3)
    for domain in range(5):
        stats.admitted(domain,2,now=domain)
        for _ in range(10):stats.completed(domain,1,now=domain)
    assert len(stats.domains)==2
    assert all(len(entry['samples'])<=3 for entry in stats.domains.values())


def test_successful_response_rate_distinguishes_terminal_job_outcomes():
    feedback = ProcessingFeedback()
    for domain in (1, 2):
        feedback.admitted(domain, 3, now=10)
    for now in (11, 12, 13):
        feedback.completed(1, 1, http_success=False, now=now)
        feedback.completed(2, 1, http_success=now != 12, now=now)
    domains = feedback.snapshot(now=14)["domains"]
    assert domains["1"]["samples"] == 3
    assert domains["1"]["successful_response_qps"] == 0
    assert domains["2"]["successful_response_qps"] == .5
    assert domains["1"]["active_successful_response_qps"] == 0


def test_active_successful_response_rate_merges_parallel_work_and_excludes_idle_gaps():
    feedback = ProcessingFeedback(window_sec=60)
    feedback.admitted(1, 2, now=10)
    # The two successful requests overlap. The failed request still consumes time.
    feedback.completed(1, 2, http_success=True, now=12)
    feedback.completed(1, 2, http_success=True, now=13)
    feedback.admitted(1, 1, now=30)
    feedback.completed(1, 1, http_success=False, now=31)

    domain = feedback.snapshot(now=50)["domains"]["1"]

    assert domain["successful_response_qps"] == 2 / 40
    assert domain["active_successful_response_qps"] == 2 / 4


def test_crawler_rate_counts_all_successes_over_one_window():
    feedback = ProcessingFeedback(window_sec=4, max_domains=1, max_samples=1)
    assert feedback.crawler_successful_response_qps(now=10) is None
    for now in (10, 10.1, 10.2, 11):
        feedback.completed(1, 1, http_success=True, now=now)
    feedback.completed(2, 1, http_success=True, now=12)
    feedback.completed(2, 1, http_success=False, now=13)
    feedback.completed(2, 1, http_success=True, now=14)

    assert feedback.crawler_successful_response_qps(now=14.5) == 5 / 4
    assert feedback.crawler_successful_response_qps(now=15) == 3 / 4
    assert feedback.crawler_successful_response_qps(now=19) == 0
