"""Candidate discovery must not lock discarded rows or strand concurrent workers."""
from collections import deque

from containers.scheduler_control.scorer import service


def ranker(batch_size=3, **kwargs):
    return service.GoldenDiscoveryRankerService(
        service.GoldenDiscoveryRankerConfig(
            total_shards=256, num_workers=16, worker_id=0,
            batch_size=batch_size, scan_interval_sec=60,
            max_batches_per_shard=1, domain_priority_steering_enabled=True,
            **kwargs,
        ), Session=None, scorer=None,
    )


class Cursor:
    def __init__(self, responses):
        self.responses = deque(responses)
        self.executed = []

    def execute(self, query, params):
        self.executed.append((query, params))

    def fetchall(self):
        return self.responses.popleft()


def test_partial_claim_returns_without_searching_again_while_holding_locks():
    a, b = ("a", 1, 0, "anchor-a"), ("b", 2, 1, "anchor-b")
    cur = Cursor([[("locked",), ("a",), ("b",)], [a, b]])
    assert ranker()._claim_steering_batch(cur, 7) == [a, b]
    assert len(cur.executed) == 2
    discovery, claim = cur.executed
    assert "FOR UPDATE" not in discovery[0]
    assert "FOR UPDATE OF u SKIP LOCKED" in claim[0]
    assert discovery[1] == (3, 5, 3, 7, 3)
    assert claim[1] == (3, 5, ["locked", "a", "b"], 7, 3)


def test_fully_locked_page_returns_empty_without_refilling():
    cur = Cursor([[("a",), ("b",)], []])
    assert ranker(2)._claim_steering_batch(cur, 0) == []
    assert len(cur.executed) == 2


def test_empty_candidate_pool_does_not_issue_a_claim():
    cur = Cursor([[]])
    assert ranker()._claim_steering_batch(cur, 0) == []
    assert len(cur.executed) == 1


def test_rechecks_all_eligibility_rules_when_claiming():
    cur = Cursor([[("changed",)], []])
    assert ranker(min_age_days=7, rescore_ttl_days=30)._claim_steering_batch(cur, 5) == []
    query, params = cur.executed[1]
    for rule in ("u.should_crawl = TRUE", "u.first_seen < NOW()", "u.url_score_updated_at IS NULL", "u.url_score_updated_at < NOW()", "url_score <= 1.0", "d.domain_score > 0", "d.shard_id = %s"):
        assert rule in query
    assert params == (7, 30, ["changed"], 5, 3)


def test_write_once_rule_applies_to_claim_as_well_as_discovery():
    cur = Cursor([[("a",)], []])
    ranker(rescore_ttl_days=0, unscored_single_pass_claim=False)._claim_steering_batch(cur, 0)
    query, params = cur.executed[1]
    assert "u.url_score_updated_at IS NULL" in query
    assert "OR u.url_score_updated_at <" not in query
    assert params == (3, ["a"], 0, 3)


def test_sql_timeout_skips_shard_instead_of_restarting_the_same_pass(monkeypatch, caplog):
    svc = ranker()
    monkeypatch.setattr(svc, "_shard_ids", lambda: [7, 8])
    visited = []

    def score(shard):
        visited.append(shard)
        if shard == 7:
            raise service.QueryCanceled("statement timeout")
        return 2

    monkeypatch.setattr(svc, "_score_batch", score)
    assert svc.run_once() == {"scored_urls": 2, "scored_batches": 1}
    assert visited == [7, 8]
    assert "statement_timeout" in caplog.text


def test_empty_claim_advances_to_next_shard(monkeypatch):
    svc = ranker()
    monkeypatch.setattr(svc, "_shard_ids", lambda: [7, 8])
    visited = []

    def score(shard):
        visited.append(shard)
        return 0 if shard == 7 else 2

    monkeypatch.setattr(svc, "_score_batch", score)
    assert svc.run_once() == {"scored_urls": 2, "scored_batches": 1}
    assert visited == [7, 8]


def test_statement_timeout_cannot_be_disabled():
    import pytest

    for value in (0, -1):
        with pytest.raises(ValueError, match="statement_timeout_sec"):
            ranker(statement_timeout_sec=value)


# --- unscored_only single-pass claim -------------------------------------------------

def _queries(svc, shard=4, candidates=(("a",), ("b",))):
    cur = Cursor([list(candidates), []])
    svc._claim_steering_batch(cur, shard)
    return cur.executed


def test_unscored_only_uses_single_pass_over_the_shard():
    discovery, claim = _queries(ranker(rescore_ttl_days=0, min_age_days=0))
    q, params = discovery
    assert "LATERAL" not in q and "domain_state" not in q
    assert "FROM url_state_current_004 u" in q
    assert "ORDER BY u.first_seen ASC" in q
    assert "FOR UPDATE" not in q
    assert params == (0, 3)
    q, params = claim
    assert "domain_state" not in q
    assert "u.url = ANY(%s::text[])" in q
    assert "FOR UPDATE OF u SKIP LOCKED" in q
    assert params == (0, ["a", "b"], 3)
    # Every eligibility gate is applied by both statements.
    for q, _ in (discovery, claim):
        for rule in ("u.should_crawl = TRUE", "u.url_score_updated_at IS NULL",
                     "u.first_seen < NOW() - make_interval(days => %s)", "url_score <= 1.0"):
            assert rule in q


def test_single_pass_keeps_the_min_age_gate():
    discovery, claim = _queries(ranker(rescore_ttl_days=0, min_age_days=3))
    assert discovery[1] == (3, 3)
    assert claim[1] == (3, ["a", "b"], 3)


def test_single_pass_without_candidates_issues_no_claim():
    cur = Cursor([[]])
    assert ranker(rescore_ttl_days=0)._claim_steering_batch(cur, 0) == []
    assert len(cur.executed) == 1


def test_ttl_and_before_modes_keep_the_per_domain_claim_unchanged():
    for kw in ({"rescore_ttl_days": 5}, {"rescore_ttl_days": 0, "rescore_before": "2026-12-01T06:54:00+00:00"}):
        on = _queries(ranker(**kw, unscored_single_pass_claim=True))
        off = _queries(ranker(**kw, unscored_single_pass_claim=False))
        assert on == off
        assert "CROSS JOIN LATERAL" in on[0][0]


def test_kill_switch_restores_the_per_domain_claim_in_unscored_only_mode():
    discovery, claim = _queries(ranker(rescore_ttl_days=0, unscored_single_pass_claim=False))
    assert "CROSS JOIN LATERAL" in discovery[0]
    assert "d.domain_score > 0" in claim[0]


def test_query_variant_reports_the_claim_in_use():
    assert ranker(rescore_ttl_days=0)._query_variant() == "unscored_single_pass_v1"
    assert ranker(rescore_ttl_days=5)._query_variant() == "bounded_claim_once_v2"
    assert ranker(rescore_ttl_days=0, rescore_before="2026-12-01")._query_variant() == "bounded_claim_once_v2"
    assert ranker(rescore_ttl_days=0, unscored_single_pass_claim=False)._query_variant() == "bounded_claim_once_v2"


def test_score_batch_logs_the_single_pass_variant(caplog, monkeypatch):
    import logging
    from contextlib import contextmanager
    from types import SimpleNamespace

    row = ("a", 1, 0, "anchor", 0, None, None, False)
    cur = Cursor([[("a",)], [row]])

    @contextmanager
    def cursor():
        yield cur

    raw = SimpleNamespace(cursor=cursor)
    sess = SimpleNamespace(connection=lambda: SimpleNamespace(connection=raw))

    @contextmanager
    def begin():
        yield sess

    class Scorer:
        def score_many_rows(self, rows): return [0.5] * len(rows)

    writes = []
    monkeypatch.setattr(service, "execute_values", lambda c, q, rows, **kw: writes.append(rows))
    svc = ranker(rescore_ttl_days=0)
    svc.Session = SimpleNamespace(begin=begin)
    svc.scorer = Scorer()
    with caplog.at_level(logging.INFO):
        assert svc._score_batch(0) == 1
    assert writes == [[("a", 0.5)]]
    rec = [r for r in caplog.records if getattr(r, "event", "") == "golden_discovery_ranker_v1.score_batch"][0]
    assert rec.query_variant == "unscored_single_pass_v1"
