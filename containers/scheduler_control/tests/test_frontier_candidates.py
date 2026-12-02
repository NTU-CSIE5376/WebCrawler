from containers.scheduler_control.offerer.selection.base import CandidateDomain


def test_demand_candidates_drop_empty_frontiers_with_bounded_shard_probes():
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    from containers.scheduler_control.offerer.selection.golden_discovery_ranker_v1_strategy import GoldenDiscoveryRankerV1Strategy
    session = MagicMock()
    session.__enter__.return_value = session
    session.execute.side_effect = [
        SimpleNamespace(fetchall=lambda: [SimpleNamespace(domain_id=1, shard_id=0, domain_score=2),
                                          SimpleNamespace(domain_id=2, shard_id=0, domain_score=1),
                                          SimpleNamespace(domain_id=3, shard_id=1, domain_score=1)]),
        SimpleNamespace(fetchall=lambda: [SimpleNamespace(domain_id=2, available_urls=3, url_score=1.5)]),
        SimpleNamespace(fetchall=lambda: []),
    ]
    selector = GoldenDiscoveryRankerV1Strategy(Session=lambda: session)
    assert selector.demand_candidates({1: 100, 2: 50, 3: 10}, 0, 1) == [CandidateDomain(2, 0, 1, 3, 1.5)]
    first, second, third = session.execute.call_args_list
    assert first.args[1] == {"domain_ids": [1, 2, 3], "start": 0, "end": 1}
    assert second.args[1]["domain_ids"] == [1, 2]
    assert third.args[1]["domain_ids"] == [3]
    assert second.args[1]["url_caps"] == [100, 50]
    assert third.args[1]["url_caps"] == [10]
    assert "LIMIT requested.url_cap" in str(second.args[0])


def test_parallel_demand_queries_use_independent_sessions_and_keep_candidate_order():
    from contextlib import contextmanager
    from threading import Barrier
    from types import SimpleNamespace

    from containers.scheduler_control.offerer.selection.golden_discovery_ranker_v1_strategy import (
        GoldenDiscoveryRankerV1Strategy,
    )

    domain_ids = [40, 30, 20, 10]
    domain_rows = [SimpleNamespace(domain_id=key, shard_id=key // 10, domain_score=key / 10)
                   for key in domain_ids]
    concurrent_reads = Barrier(4)
    sessions = []

    class Session:
        def execute(self, query, params):
            assert self.active
            if "FROM domain_state" in str(query):
                return SimpleNamespace(fetchall=lambda: domain_rows)
            assert not self.read_started
            self.read_started = True
            concurrent_reads.wait(timeout=5)
            key, = params["domain_ids"]
            return SimpleNamespace(fetchall=lambda: [
                SimpleNamespace(domain_id=key, available_urls=1, url_score=None)
            ])

    @contextmanager
    def open_session():
        session = Session()
        session.active = True
        session.read_started = False
        sessions.append(session)
        try:
            yield session
        finally:
            session.active = False

    selector = GoldenDiscoveryRankerV1Strategy(Session=open_session, demand_query_workers=4)
    result = selector.demand_candidates(dict.fromkeys(domain_ids, 10), 0, 4)
    assert result == [CandidateDomain(key, key // 10, key / 10, 1) for key in domain_ids]
    assert len(sessions) == 5
    assert not any(session.active for session in sessions)
