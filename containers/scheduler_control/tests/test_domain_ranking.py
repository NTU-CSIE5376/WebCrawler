import json
from unittest.mock import Mock

from containers.scheduler_control.domain_ranking import refresh, rank_by_url_count


def test_url_count_tie_and_filter():
    rows = [(str(i), .95, i, i) for i in range(120)]
    rows.extend([("excluded", .80, 9999, 1), ("tied", .95, 119, 150)])
    ranked = rank_by_url_count(rows)
    assert len(ranked) == 100
    assert [r[0] for r in ranked[:3]] == ["119", "tied", "118"]
    assert ranked[19][2] == 101 and ranked[-1][2] == 21


def test_refresh_once_per_period(tmp_path):
    path = tmp_path / "rank.json"
    fetch = Mock(return_value=[[str(i), .95, 100-i, i] for i in range(100)])
    for hour in range(13, 19):
        refresh(path, hour * 3600 + 60, fetch)
    fetch.assert_called_once()
    refresh(path, 19 * 3600, fetch)
    assert fetch.call_count == 2
    assert json.loads(path.read_text())["boundary"] == 19 * 3600


def test_policy_change_refreshes_existing_ranking(tmp_path, monkeypatch):
    from libs.ipc import domain_ranking
    path = tmp_path / "current.json"
    policy = tmp_path / "site.yml"
    policy.write_text("default: {allow: true}")
    monkeypatch.setattr(domain_ranking, "SITE_POLICIES", policy)
    rows = [[f"d{i}.org", .95, 101-i, i] for i in range(101)]
    refresh(path, 3600, lambda: rows[:100])
    policy.write_text("domains: {d0.org: {allow: false}}")
    refresh(path, 3660, lambda: rows[1:])
    assert json.loads(path.read_text())["ranking"] == rows[1:]


def test_keep_latest_and_seven_previous_rankings(tmp_path):
    path = tmp_path / "current.json"
    rows = [[f"d{i}.org", .95, 101-i, i] for i in range(100)]
    for step in range(12):
        refresh(path, (1 + 6 * step) * 3600, lambda: rows)
    assert json.loads(path.read_text())["boundary"] == 67 * 3600
    assert sorted(int(p.stem) for p in (tmp_path / "history").glob("*.json")) == [
        h * 3600 for h in range(25, 67, 6)
    ]
