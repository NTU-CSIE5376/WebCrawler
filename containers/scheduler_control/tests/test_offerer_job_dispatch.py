from dataclasses import replace
import json
from unittest.mock import Mock

import pytest

from containers.scheduler_control.offerer.service import OffererConfig, OffererDerivation, OffererService
from containers.scheduler_control.offerer.selection.base import CandidateDomain
from containers.scheduler_control.offerer.job_client import CrawlJobClient


def service(tmp_path, outstanding):
    cfg = OffererConfig(offerer_id=0, scan_interval_sec=5, max_domain_files=20,
                        low_watermark_domains=10, per_domain_url_cap=100,
                        stats_dir=str(tmp_path / "stats"), job_api_url="http://api:8080",
                        job_planning_horizon_sec=15,
                        max_outstanding_job_urls=10)
    selector = Mock()
    selector.peek_global_candidates.return_value = [CandidateDomain(1944, 0, 1)]
    selector.claim_domain_urls.side_effect = lambda **kw: [f"https://example.com/{i}" for i in range(kw["per_domain_cap"])]
    svc = OffererService(cfg, OffererDerivation(str(tmp_path / "queue_{id:02d}"), 16, 16), selector)
    svc.job_client = Mock()
    svc.job_client.active_inventory.return_value = ({7}, outstanding)
    svc.job_client.inventory_by_domain.return_value = ({7:outstanding}, outstanding)
    svc.job_client.performance.return_value = ({}, {})
    svc.job_client.new_reference.side_effect = lambda domain: f"offerer/0/domain/{domain}/test-reference"
    selector.demand_candidates.return_value = [CandidateDomain(1944,0,1,available_urls=100)]
    return svc, selector


def test_offerer_explicitly_disables_api_url_validation():
    client = CrawlJobClient("http://api:8080", 0)
    client._request = Mock(return_value={"job_id": "accepted"})
    urls = ["https://example.com/a#one"]
    assert client.submit(1944, urls, reference="test") == "accepted"
    assert client._request.call_args.args[1] == dict(
        urls=urls, processing_mode="ingest", validate_urls=False, client_reference="test")


@pytest.mark.parametrize(("outstanding", "request_sizes"), [
    (40000, [10000, 10000, 10000, 10000, 10000]),
    (55000, [10000, 10000, 10000, 10000, 5000]),
])
def test_api_refill_can_allocate_multiple_requests_to_one_domain(tmp_path, outstanding, request_sizes):
    svc, selector = service(tmp_path, outstanding)
    svc.cfg = replace(svc.cfg, max_outstanding_job_urls=100000, job_allocation_method="greedy")
    svc.job_client.performance.return_value = ({
        1944: dict(service_latency_sec=1, observed_parallelism=10000, samples=60),
    }, {})
    selector.demand_candidates.return_value = [CandidateDomain(1944, 0, 1, available_urls=50000)]

    budget = sum(request_sizes)
    assert svc._refill_once_if_needed()["picked_urls"] == budget
    selector.demand_candidates.assert_called_once_with({1944: budget}, 0, 15)
    selector.claim_domain_urls.assert_called_once_with(shard_id=0, domain_id=1944, per_domain_cap=budget)
    submissions = svc.job_client.submit.call_args_list
    assert [len(call.args[1]) for call in submissions] == request_sizes
    assert len({call.kwargs["reference"] for call in submissions}) == len(request_sizes)
    assert not list(tmp_path.glob("queue_00/dispatch_outbox/*.json"))


def test_offerer_submits_ingest_jobs_with_bounded_outstanding_work(tmp_path):
    svc, selector = service(tmp_path, 7)
    svc.job_client.performance.return_value = ({
        1944: dict(service_latency_sec=1, observed_parallelism=1, samples=60),
    }, {})
    result = svc._refill_once_if_needed()
    assert result["picked_urls"] == 3
    assert selector.claim_domain_urls.call_args.kwargs["per_domain_cap"] == 3
    assert selector.peek_global_candidates.call_args.kwargs["exclude_domain_ids"] == set()
    svc.job_client.submit.assert_called_once_with(1944, [f"https://example.com/{i}" for i in range(3)],
        reference="offerer/0/domain/1944/test-reference")
    assert not list(tmp_path.rglob("domain_*.json"))


def test_full_job_inventory_prevents_database_claims(tmp_path):
    svc, selector = service(tmp_path, 10)
    assert svc._refill_once_if_needed()["action"] == "noop"
    selector.claim_domain_urls.assert_not_called()
    selector.peek_global_candidates.assert_not_called()


def test_unavailable_api_prevents_claiming_or_legacy_fallback(tmp_path):
    svc, selector = service(tmp_path, 0)
    svc.job_client.inventory_by_domain.side_effect = TimeoutError("API unavailable")
    with pytest.raises(TimeoutError):
        svc._refill_once_if_needed()
    selector.claim_domain_urls.assert_not_called()
    assert not list(tmp_path.rglob("domain_*.json"))


def test_failed_submission_preserves_claimed_urls_for_retry(tmp_path):
    svc, selector = service(tmp_path, 10)
    svc.job_client.submit.side_effect = TimeoutError("lost reply")
    urls = ["https://example.com/claimed"]
    with pytest.raises(TimeoutError):
        svc._publish_domain(str(tmp_path / "queue_00"), 1944, urls)
    assert (tmp_path / "queue_00/dispatch_outbox/1944.json").exists()
    svc.job_client.submit.side_effect = None
    svc._refill_once_if_needed()
    svc.job_client.submit.assert_called_with(1944, urls, reconcile=True,
        reference="offerer/0/domain/1944/test-reference")
    assert not (tmp_path / "queue_00/dispatch_outbox/1944.json").exists()
    selector.claim_domain_urls.assert_not_called()


def test_retry_resumes_at_first_unacknowledged_chunk(tmp_path):
    svc, selector = service(tmp_path, 10)
    svc.cfg = replace(svc.cfg, job_api_max_urls=2)
    svc.job_client.submit.side_effect = ["first", TimeoutError("lost reply"), "second", "third"]
    urls = [f"https://example.com/{i}" for i in range(5)]
    queue_dir = tmp_path / "queue_00"
    outbox = queue_dir / "dispatch_outbox/1944.json"

    with pytest.raises(TimeoutError):
        svc._publish_domain(str(queue_dir), 1944, urls)

    assert json.loads(outbox.read_text())["sent"] == 2
    svc._refill_once_if_needed()
    submissions = svc.job_client.submit.call_args_list
    reference = "offerer/0/domain/1944/test-reference"
    assert [call.args[1] for call in submissions] == [urls[:2], urls[2:4], urls[2:4], urls[4:]]
    assert [call.kwargs["reference"] for call in submissions] == [
        reference, f"{reference}/2", f"{reference}/2", f"{reference}/4",
    ]
    assert submissions[2].kwargs["reconcile"] is True
    assert not outbox.exists()
    selector.claim_domain_urls.assert_not_called()


def test_api_refill_dispatches_only_first_action_and_replans(tmp_path, caplog):
    svc, selector = service(tmp_path, 0)
    svc.cfg = replace(svc.cfg, job_allocation_method="greedy")
    svc.job_client.inventory_by_domain.side_effect = [({1944: 7}, 7), ({1944: 9}, 9)]
    svc.job_client.performance.return_value = ({
        1944: dict(service_latency_sec=1, observed_parallelism=1, samples=60),
    }, {})

    with caplog.at_level("INFO", logger="offerer"):
        assert svc._refill_once_if_needed()["picked_urls"] == 3
        assert svc._refill_once_if_needed()["picked_urls"] == 1

    plans = [record.planned_urls_by_step for record in caplog.records
             if getattr(record, "event", None) == "offer.job_plan"]
    assert plans[0][0] == 3
    assert sum(plans[0][1:]) > 0
    assert plans[1][0] == 1
    assert [call.kwargs["per_domain_cap"] for call in selector.claim_domain_urls.call_args_list] == [3, 1]
    assert svc.job_client.submit.call_count == 2


def test_completion_observation_counts_newly_offered_urls_and_requires_backlog(tmp_path):
    svc, _ = service(tmp_path, 0)
    svc._observe_job_completions({1944: 70, 42: 80}, now=100)
    svc._offered_since_snapshot[1944] = 30

    svc._observe_job_completions({1944: 80, 42: 0, 43: 1}, now=105)
    assert svc._observed_completion_qps == {1944: 4}

    svc._observe_job_completions({1944: 70}, now=110)
    assert svc._observed_completion_qps == {1944: 3}

    svc._observe_job_completions({1944: 60}, now=200)
    assert svc._observed_completion_qps == {}


def test_job_client_reads_optional_queue_feedback():
    client = CrawlJobClient("http://api:8080", 0)
    client._request = Mock(side_effect=[
        {"available": True, "domains": {"7": {"samples": 3}}},
        {"available": True, "domains": {"7": {"queue": {"ready_urls": 10}}},
         "queue": {"downloader_blocked_urls": 6}},
        {"available": False, "domains": {}},
    ])
    assert client.performance() == ({7: {"samples": 3}}, {})
    assert client.performance() == ({7: {"queue": {"ready_urls": 10}}}, {"downloader_blocked_urls": 6})
    assert client.performance() == ({}, {})


def test_shared_queue_feedback_preserves_hard_inventory_room(tmp_path):
    svc, selector = service(tmp_path, 7)
    svc._offered_since_snapshot[1944] = 3
    svc.job_client.performance.return_value = (
        {1944: {"samples": 8, "service_latency_sec": 1, "observed_parallelism": 2}},
        {"processing_saturated": True, "processing_blocked_urls": 3},
    )

    assert svc._refill_once_if_needed()["picked_urls"] == 3
    assert selector.claim_domain_urls.call_args.kwargs["per_domain_cap"] == 3
    assert svc._publication_delay_sec > 0
    svc.job_client.submit.assert_called_once()
