"""Bulk-rescore and compaction helpers: pure parsing/ordering logic, preflight
decisions (through its reading hooks) and the container run_backfill.sh starts
(through a fake docker on PATH). Nothing here touches a database or Docker."""
from __future__ import annotations

import os
import re
import stat
import subprocess
from pathlib import Path

import pytest

from scripts import yb_compact
from scripts.bulk_rescore import progress

ROOT = Path(__file__).resolve().parents[1]
PREFLIGHT = ROOT / "scripts/bulk_rescore/preflight.sh"
RUN = ROOT / "scripts/bulk_rescore/run_backfill.sh"


# --- yb_compact.py -------------------------------------------------------------------------------

def _list_tables(shards=range(256)):
    lines = ["crawlerdb.url_state_current_000 [ysql_schema=public] [00004002000030008000000000000001] x",
             "otherdb.idx_url_state_current_000_golden_discovery_v1_selection [ysql_schema=public] "
             "[00004002000030008000000000000002] x"]
    for s in shards:
        for k, name in enumerate((f"idx_url_state_current_{s:03d}_golden_discovery_v1_selection",
                                  f"idx_url_event_counter_{s:03d}_acct_date",
                                  f"idx_url_state_current_{s:03d}_golden_discovery_v2_rescore")):
            tid = f"{k:08x}{s:024x}"
            lines.append(f"crawlerdb.{name} [ysql_schema=public] [{tid}] {tid}")
    return "\n".join(lines)


def test_list_tables_parsing_keeps_only_the_families_of_the_database():
    tables = yb_compact.parse_list_tables(_list_tables(), yb_compact.DEFAULT_FAMILIES, "crawlerdb")
    assert [len(t) for t in tables.values()] == [256, 256, 256]
    tid, name = tables[yb_compact.DEFAULT_FAMILIES[0]][7]
    assert name == "idx_url_state_current_007_golden_discovery_v1_selection"
    assert tid == f"{0:08x}{7:024x}"


def test_rotation_visits_every_table_once_and_interleaves_families():
    fams = yb_compact.DEFAULT_FAMILIES
    order = yb_compact.rotation(yb_compact.parse_list_tables(_list_tables(), fams, "crawlerdb"), fams)
    assert len(order) == len(set(order)) == 768
    assert ["v1_selection" in order[0][1], "acct_date" in order[1][1], "v2_rescore" in order[2][1]] == [True] * 3
    shards = [int(re.search(r"_(\d{3})_", name).group(1)) for _, name in order[:6]]
    assert len(set(shards)) == 6  # consecutive tables are on different shards


def test_rotation_skips_missing_shards():
    fams = yb_compact.DEFAULT_FAMILIES
    order = yb_compact.rotation(yb_compact.parse_list_tables(_list_tables(range(10)), fams, "crawlerdb"), fams)
    assert len(order) == 30


STATUS_DONE = """No full compaction taking place
Last full compaction completion time: 2026-12-06 04:31:29.740386
Last admin compaction request time: 2026-12-06 04:31:20.893731"""


def _epoch(s):
    import calendar
    import time
    return calendar.timegm(time.strptime(s, "%Y-%m-%d %H:%M:%S"))


def test_timeout_counts_as_done_only_after_a_new_request_completed():
    t0 = _epoch("2026-12-06 04:31:18")
    assert yb_compact.finished_since(STATUS_DONE, t0)
    # the request/completion seen predate this attempt
    assert not yb_compact.finished_since(STATUS_DONE, _epoch("2026-12-06 05:00:00"))
    # still compacting
    assert not yb_compact.finished_since(STATUS_DONE.replace("No full compaction taking place",
                                                             "Full compaction in progress"), t0)
    # completion older than the request
    assert not yb_compact.finished_since(STATUS_DONE.replace("04:31:29", "04:30:00"), t0)
    assert not yb_compact.finished_since("", t0)


def test_duty_cycle_and_family_validation():
    assert yb_compact.sleep_after(30, 0.5, 15) == 30
    assert yb_compact.sleep_after(5, 0.5, 15) == 15
    a = yb_compact.parse_args(["--masters", "m:7100", "--tservers", "a,b"])
    assert a.family == yb_compact.DEFAULT_FAMILIES and a.tservers == ["a", "b"] and a.loki is None
    with pytest.raises(SystemExit):
        yb_compact.parse_args(["--masters", "m", "--tservers", "a", "--family", "idx_no_shard_group"])


# --- progress.py ---------------------------------------------------------------------------------

def test_progress_dsn_and_tiers():
    assert progress.libpq_dsn("postgresql+psycopg2://u:p@h:5433/db") == "postgresql://u:p@h:5433/db"
    assert progress.libpq_dsn("host=h port=5433") == "host=h port=5433"
    agg = progress.tier_counts([(1, 10, 4), (2, 5, 5), (3, 7, 0)], {1: 0.95, 2: 0.95, 3: None})
    assert agg == {"0.95": [15, 9], "0.0": [7, 0]}  # no domain_state row counts as tier 0


def test_progress_summary_scales_the_sample():
    lines = progress.summarize({0: {"0.95": [1000, 500]}, 1: {"0.0": [1000, 0]}}, "2026-12-01T00:00:00Z")
    assert lines[0].startswith("T=2026-12-01T00:00:00Z  shards=2/256")
    assert "pending 2.0M  scored since T 1.0M (50.0%)" in lines[1]
    assert lines[-2] == "domain_score>0: 1.0M / 2.0M (50.0%)"
    assert lines[-1] == "domain_score=0/none: 0.0M / 2.0M (0.0%)"


# --- preflight.sh --------------------------------------------------------------------------------

OK = {"PREFLIGHT_FDS": "100", "PREFLIGHT_FD_LIMIT": "1000", "PREFLIGHT_WAL": "10", "PREFLIGHT_TTL": "0"}


def _preflight(tmp_path, **env):
    full = {"PATH": os.environ["PATH"], "HOME": str(tmp_path), **OK, **env}
    return subprocess.run(["bash", str(PREFLIGHT)], env=full, capture_output=True, text=True, timeout=30)


def test_preflight_passes_on_healthy_readings(tmp_path):
    p = _preflight(tmp_path)
    assert p.returncode == 0, p.stderr
    assert "preflight ok (fds 10% wal 10 prod ttl 0)" in p.stderr


@pytest.mark.parametrize("env, reason", [
    ({"PREFLIGHT_FDS": "600"}, "tserver fds 60%"),
    ({"PREFLIGHT_WAL": "150000"}, "150000 WAL segments"),
    ({"PREFLIGHT_TTL": "5"}, "rescore_ttl_days=5"),
    ({"PREFLIGHT_TTL": "none"}, "cannot read the production rescore_gate"),
    ({"PREFLIGHT_CONNS": "250", "PREFLIGHT_MAX_CONNS": "300"}, "connections 83%"),
    ({"PREFLIGHT_FDS": "x"}, "cannot read tserver fds"),
])
def test_preflight_refuses_and_force_overrides(tmp_path, env, reason):
    p = _preflight(tmp_path, **env)
    assert p.returncode == 1 and reason in p.stderr, p.stderr
    p = _preflight(tmp_path, FORCE="1", **env)
    assert p.returncode == 0 and "FORCE=1" in p.stderr


def test_preflight_pause_marker_and_unset_loki(tmp_path):
    marker = tmp_path / "PAUSED"
    marker.write_text("guard: fd 70%")
    p = _preflight(tmp_path, PAUSE_MARKER=str(marker))
    assert p.returncode == 1 and "paused: guard: fd 70%" in p.stderr
    env = {k: v for k, v in OK.items() if k != "PREFLIGHT_TTL"}
    p = subprocess.run(["bash", str(PREFLIGHT)], env={"PATH": os.environ["PATH"], "HOME": str(tmp_path), **env},
                       capture_output=True, text=True, timeout=30)
    assert p.returncode == 0 and "LOKI_URL unset" in p.stderr


# --- run_backfill.sh -----------------------------------------------------------------------------

def _fake_repo_and_docker(tmp_path):
    repo = tmp_path / "repo"
    (repo / "artifacts").mkdir(parents=True)
    (repo / "artifacts/mgl_pself_v2.joblib").write_bytes(b"x")
    (repo / "containers/scheduler_control/scorer").mkdir(parents=True)
    (repo / "containers/scheduler_control/scorer/main.py").write_text("")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    docker = bindir / "docker"
    docker.write_text(f'#!/bin/sh\necho "$@" >> {tmp_path}/docker.log\n[ "$1" = inspect ] && exit 1\nexit 0\n')
    docker.chmod(docker.stat().st_mode | stat.S_IEXEC)
    return repo, bindir


def _run(tmp_path, *args, **env):
    repo, bindir = _fake_repo_and_docker(tmp_path)
    full = {"PATH": f"{bindir}:{os.environ['PATH']}", "HOME": str(tmp_path), "REPO": str(repo),
            "DSN": "postgresql+psycopg2://yugabyte:yugabyte@127.0.0.1:5433/crawlerdb", "IMAGE": "img:1",
            "STATE_DIR": str(tmp_path / "state"), **OK, "PREFLIGHT_CONNS": "5", "PREFLIGHT_MAX_CONNS": "300", **env}
    return subprocess.run(["bash", str(RUN), *args], env=full, capture_output=True, text=True, timeout=30)


def test_run_backfill_starts_mgl_only_workers_with_the_cutoff(tmp_path):
    p = _run(tmp_path, "4", "2026-12-01T06:54:00+00:00", FIRST_ID="20")
    assert p.returncode == 0, p.stderr
    run = [l for l in (tmp_path / "docker.log").read_text().splitlines() if l.startswith("run ")][0]
    for want in ("--name bulk-rescore", "GOLDEN_DISCOVERY_RANKER_V1_RESCORE_BEFORE=2026-12-01T06:54:00+00:00",
                 "GOLDEN_DISCOVERY_RANKER_V1_WORKERS=24", "GOLDEN_DISCOVERY_RANKER_V1_MGL_LIVE_ENABLED=true",
                 "GOLDEN_DISCOVERY_RANKER_V1_MGL_SHADOW_ARTIFACT=/app/artifacts/mgl_pself_v2.joblib",
                 "GOLDEN_DISCOVERY_RANKER_V1_ARTIFACT=/app/artifacts/no-legacy-model.joblib",
                 "GOLDEN_DISCOVERY_RANKER_V1_MIN_AGE_DAYS=0", "img:1"):
        assert want in run
    sup = (tmp_path / "state/supervisord.conf").read_text()
    assert "numprocs=4\n" in sup and "numprocs_start=20\n" in sup
    conf = (tmp_path / "state/control.yaml").read_text()
    assert "@127.0.0.1:5433/crawlerdb" in conf and "num_workers: 24" in conf


@pytest.mark.parametrize("args, env, reason", [
    (["4", "2026-12-01T06:54:00"], {}, "explicit zone"),
    (["0", "2026-12-01T06:54:00Z"], {}, "N must be"),
    (["4", "2026-12-01T06:54:00Z"], {"PREFLIGHT_TTL": "5"}, "rescore_ttl_days=5"),
])
def test_run_backfill_refuses_without_starting_a_container(tmp_path, args, env, reason):
    p = _run(tmp_path, *args, **env)
    assert p.returncode != 0 and reason in p.stderr, p.stderr
    log = tmp_path / "docker.log"
    assert not log.exists() or "run " not in log.read_text()
