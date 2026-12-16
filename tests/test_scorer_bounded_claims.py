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
    ranker(rescore_ttl_days=0)._claim_steering_batch(cur, 0)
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


# --- unscored_only query variants (unscored_query) and timeout fallback ---

def test_unscored_lateral_default_keeps_the_query():
    cur = Cursor([[]])
    r = ranker(rescore_ttl_days=0)
    assert r.cfg.unscored_query == "lateral"
    r._claim_steering_batch(cur, 7)
    query, params = cur.executed[0]
    assert "CROSS JOIN LATERAL" in query and "/*+" not in query
    assert params == (3, 3, 7, 3)


def test_single_scan_reads_the_unscored_rows_once():
    a = ("a", 1, 0, "anchor-a")
    cur = Cursor([[("a",)], [a]])
    assert ranker(rescore_ttl_days=0, unscored_query="single_scan")._claim_steering_batch(cur, 7) == [a]
    discovery, claim = cur.executed
    assert "LATERAL" not in discovery[0] and "FOR UPDATE" not in discovery[0]
    assert "JOIN domain_state d ON d.domain_id = u.domain_id" in discovery[0]
    assert "u.url_score_updated_at IS NULL" in discovery[0]
    assert discovery[1] == (3, 7, 3)
    assert "FOR UPDATE OF u SKIP LOCKED" in claim[0] and claim[1] == (3, ["a"], 7, 3)


def test_hint_pins_the_rescore_index_with_unambiguous_aliases():
    cur = Cursor([[]])
    ranker(rescore_ttl_days=0, unscored_query="hint")._claim_steering_batch(cur, 7)
    query, params = cur.executed[0]
    assert query.lstrip().startswith("/*+ IndexScan(uc idx_url_state_current_007_golden_discovery_v2_rescore) */")
    assert "FROM url_state_current_007 uc" in query and "uc.domain_id = d.domain_id" in query
    assert "uc.url_score_updated_at IS NULL" in query and " u." not in query.split("CROSS JOIN LATERAL")[1]
    assert params == (3, 3, 7, 3)


def test_variants_only_apply_to_unscored_only_mode():
    for q in ("hint", "single_scan"):
        for kwargs in ({"rescore_ttl_days": 5}, {"rescore_before": "2026-12-01T06:54:00+00:00"}):
            cur = Cursor([[]])
            ranker(unscored_query=q, **kwargs)._claim_steering_batch(cur, 7)
            assert "CROSS JOIN LATERAL" in cur.executed[0][0] and "/*+" not in cur.executed[0][0]


def test_unknown_unscored_query_is_rejected():
    import pytest
    with pytest.raises(ValueError):
        ranker(unscored_query="fast")


def test_hint_timeout_falls_back_to_single_scan_per_shard(monkeypatch, caplog):
    from psycopg2.errors import QueryCanceled
    clock = [1000.0]
    monkeypatch.setattr(service.time, "monotonic", lambda: clock[0])
    r = ranker(rescore_ttl_days=0, unscored_query="hint", unscored_fallback_minutes=60)
    calls = []

    def score_batch(shard_id):
        calls.append((shard_id, r._unscored_variant(shard_id)))
        if shard_id == 7 and calls[-1][1] == "hint":
            raise QueryCanceled()
        return 0
    monkeypatch.setattr(r, "_score_batch", score_batch)
    monkeypatch.setattr(r, "_shard_ids", lambda: [7, 8])
    with caplog.at_level("WARNING"):
        r.run_once()
    assert calls == [(7, "hint"), (8, "hint")]
    assert any(getattr(x, "event", "") == "golden_discovery_ranker_v1.unscored_fallback" and x.shard_id == 7
               for x in caplog.records)
    calls.clear(); r.run_once()
    assert calls == [(7, "single_scan"), (8, "hint")]
    clock[0] += 3601
    calls.clear(); r.run_once()
    assert calls[0] == (7, "hint")


def test_fallback_disabled_keeps_hint():
    r = ranker(rescore_ttl_days=0, unscored_query="hint", unscored_fallback_minutes=0)
    r._note_timeout(7)
    assert r._unscored_variant(7) == "hint"


# --- unscored_all_domains: second stage for domain_score = 0 / unregistered domains ---

def test_all_domains_off_by_default_keeps_unscored_only_queries():
    for q in ("lateral", "hint", "single_scan"):
        cur = Cursor([[]])
        r = ranker(rescore_ttl_days=0, unscored_query=q)
        assert r.cfg.unscored_all_domains is False
        assert r._claim_steering_batch(cur, 7) == []
        assert len(cur.executed) == 1
        assert "LEFT JOIN" not in cur.executed[0][0]


def test_all_domains_skips_second_stage_when_first_stage_has_candidates():
    a = ("a", 1, 0, "anchor-a")
    cur = Cursor([[("a",)], [a]])
    r = ranker(rescore_ttl_days=0, unscored_query="hint", unscored_all_domains=True)
    assert r._claim_steering_batch(cur, 7) == [a]
    assert len(cur.executed) == 2
    assert all("LEFT JOIN" not in q for q, _ in cur.executed)
    assert r._last_variant[7] == "hint"


def test_all_domains_second_stage_claims_zero_and_unregistered_domains():
    z = ("z", 1, 0, "anchor-z")
    cur = Cursor([[], [("z",), ("y",)], [z]])
    r = ranker(rescore_ttl_days=0, unscored_query="hint", unscored_all_domains=True)
    assert r._claim_steering_batch(cur, 7) == [z]
    first, discovery, claim = cur.executed
    assert "d.domain_score > 0" in first[0]
    for q in (discovery[0], claim[0]):
        assert "FROM url_state_current_007 u" in q
        assert "LEFT JOIN domain_state d ON d.domain_id = u.domain_id" in q
        assert "COALESCE(d.domain_score, 0) <= 0" in q
        assert "u.url_score_updated_at IS NULL" in q and "url_score <= 1.0" in q
        assert "ORDER BY u.first_seen ASC" in q
        assert "d.domain_score > 0" not in q and "d.shard_id" not in q
    assert "FOR UPDATE" not in discovery[0] and "FOR UPDATE OF u SKIP LOCKED" in claim[0]
    assert discovery[1] == (3, 3)
    assert claim[1] == (3, ["z", "y"], 3)
    assert r._last_variant[7] == "zero_tier"


def test_all_domains_empty_second_stage_does_not_claim():
    cur = Cursor([[], []])
    r = ranker(rescore_ttl_days=0, unscored_all_domains=True)
    assert r._claim_steering_batch(cur, 7) == []
    assert len(cur.executed) == 2


def test_all_domains_only_applies_to_unscored_only_mode():
    for kwargs in ({"rescore_ttl_days": 5}, {"rescore_before": "2026-12-01T06:54:00+00:00"}):
        cur = Cursor([[]])
        assert ranker(unscored_all_domains=True, **kwargs)._claim_steering_batch(cur, 7) == []
        assert len(cur.executed) == 1


def test_second_stage_timeout_does_not_switch_hint_to_single_scan(monkeypatch):
    from psycopg2.errors import QueryCanceled
    r = ranker(rescore_ttl_days=0, unscored_query="hint", unscored_all_domains=True)

    def score_batch(shard_id):
        r._last_variant[shard_id] = "zero_tier"   # first stage done, second stage timed out
        raise QueryCanceled()
    monkeypatch.setattr(r, "_score_batch", score_batch)
    monkeypatch.setattr(r, "_shard_ids", lambda: [7])
    r.run_once()
    assert r._unscored_variant(7) == "hint"


# --- unscored_query="first_seen" and unscored_fallback_query ---

def test_first_seen_reads_the_oldest_unscored_rows_of_any_domain():
    a = ("a", 1, 0, "anchor-a")
    cur = Cursor([[("a",), ("b",)], [a]])
    r = ranker(rescore_ttl_days=0, unscored_query="first_seen")
    assert r._claim_steering_batch(cur, 7) == [a]
    discovery, claim = cur.executed
    for q in (discovery[0], claim[0]):
        assert "FROM url_state_current_007 u" in q
        assert "domain_state" not in q and "LATERAL" not in q and "/*+" not in q
        assert "u.url_score_updated_at IS NULL" in q and "url_score <= 1.0" in q
        assert "u.should_crawl = TRUE" in q and "u.first_seen < NOW()" in q
        assert "ORDER BY u.first_seen ASC" in q
    assert "FOR UPDATE" not in discovery[0] and "FOR UPDATE OF u SKIP LOCKED" in claim[0]
    assert discovery[1] == (3, 3)
    assert claim[1] == (3, ["a", "b"], 3)
    assert r._last_variant[7] == "first_seen"


def test_first_seen_empty_search_does_not_claim_or_run_a_second_stage():
    for all_domains in (False, True):
        cur = Cursor([[]])
        r = ranker(rescore_ttl_days=0, unscored_query="first_seen", unscored_all_domains=all_domains)
        assert r._claim_steering_batch(cur, 7) == []
        assert len(cur.executed) == 1


def test_first_seen_only_applies_to_unscored_only_mode():
    for kwargs in ({"rescore_ttl_days": 5}, {"rescore_before": "2026-12-01T06:54:00+00:00"}):
        cur = Cursor([[]])
        ranker(unscored_query="first_seen", **kwargs)._claim_steering_batch(cur, 7)
        assert "CROSS JOIN LATERAL" in cur.executed[0][0]


def test_fallback_query_defaults_to_single_scan():
    r = ranker(rescore_ttl_days=0, unscored_query="hint")
    assert r.cfg.unscored_fallback_query == "single_scan"
    r._note_timeout(7)
    assert r._unscored_variant(7) == "single_scan"


def test_unknown_fallback_query_is_rejected():
    import pytest
    for bad in ("hint", "lateral", "fast"):
        with pytest.raises(ValueError):
            ranker(unscored_fallback_query=bad)


def test_hint_timeout_falls_back_to_first_seen_then_back_to_hint(monkeypatch, caplog):
    from psycopg2.errors import QueryCanceled
    clock = [1000.0]
    monkeypatch.setattr(service.time, "monotonic", lambda: clock[0])
    r = ranker(rescore_ttl_days=0, unscored_query="hint", unscored_fallback_query="first_seen")
    calls = []

    def score_batch(shard_id):
        calls.append((shard_id, r._unscored_variant(shard_id)))
        if shard_id == 7 and calls[-1][1] == "hint":
            raise QueryCanceled()
        return 0
    monkeypatch.setattr(r, "_score_batch", score_batch)
    monkeypatch.setattr(r, "_shard_ids", lambda: [7, 8])
    with caplog.at_level("WARNING"):
        r.run_once()
    assert any(getattr(x, "event", "") == "golden_discovery_ranker_v1.unscored_fallback"
               and x.shard_id == 7 and x.to_query == "first_seen" for x in caplog.records)
    calls.clear(); r.run_once()
    assert calls == [(7, "first_seen"), (8, "hint")]
    clock[0] += 3601
    calls.clear(); r.run_once()
    assert calls[0] == (7, "hint")


def test_first_seen_timeout_does_not_trigger_a_fallback(monkeypatch):
    from psycopg2.errors import QueryCanceled
    r = ranker(rescore_ttl_days=0, unscored_query="first_seen")

    def score_batch(shard_id):
        raise QueryCanceled()
    monkeypatch.setattr(r, "_score_batch", score_batch)
    monkeypatch.setattr(r, "_shard_ids", lambda: [7])
    r.run_once()
    assert r._fallback_until == {} and r._unscored_variant(7) == "first_seen"
