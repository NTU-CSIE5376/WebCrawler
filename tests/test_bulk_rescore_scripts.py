"""Bulk-rescore and compaction helpers: pure parsing/ordering logic, preflight
decisions (through its reading hooks) and the container run_backfill.sh starts
(through a fake docker on PATH). Nothing here touches a database or Docker."""
from __future__ import annotations

import json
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


def _compact_args(tmp_path, **kw):
    a = yb_compact.parse_args(["--masters", "m:7100", "--tservers", "t1", "--work-dir", str(tmp_path / "work"),
                               "--gap-min", "0", "--duty", "1"])
    for k, v in kw.items():
        setattr(a, k, v)
    return a


def test_three_consecutive_failures_abort_without_deadlock(tmp_path, monkeypatch):
    """Regression: the abort used to call log() while holding the run lock; log() takes the same
    non-reentrant lock, so the worker hung forever and run() never returned."""
    import threading
    import types

    monkeypatch.setattr(yb_compact.time, "sleep", lambda s: None)
    runner = yb_compact.Runner(_compact_args(tmp_path))
    runner.load_order = lambda: [(f"{i:032x}", f"idx_{i:03d}") for i in range(10)]
    runner.blockers = lambda: []
    calls = []

    def yb_admin(*args, timeout=120):
        calls.append(args[0])
        # compact fails, and compaction_status shows nothing new: not verified
        return types.SimpleNamespace(returncode=1, stdout="", stderr="Timed out waiting for FlushTables")

    runner.yb_admin = yb_admin
    t = threading.Thread(target=runner.run, daemon=True)
    t.start()
    t.join(timeout=20)
    assert not t.is_alive(), "worker deadlocked on the abort path"
    assert calls.count("compact_table_by_id") == 3  # stops after the third failure, 7 tables left
    events = [json.loads(l) for l in (tmp_path / "work/compact.log").read_text().splitlines()]
    aborts = [e for e in events if e["event"] == "abort"]
    assert len(aborts) == 1 and aborts[0]["reason"] == "3 consecutive failures" and aborts[0]["worker"] == 0
    assert [e["event"] for e in events].count("compact_failed") == 3
    assert "all_done" not in [e["event"] for e in events]
    assert not (tmp_path / "work/done.txt").exists()


def test_a_success_resets_the_failure_count(tmp_path, monkeypatch):
    import threading
    import types

    monkeypatch.setattr(yb_compact.time, "sleep", lambda s: None)
    runner = yb_compact.Runner(_compact_args(tmp_path))
    runner.load_order = lambda: [(f"{i:032x}", f"idx_{i:03d}") for i in range(5)]
    runner.blockers = lambda: []
    rcs = iter([1, 1, 0, 1, 1])  # never three failures in a row

    def yb_admin(*args, timeout=120):
        rc = next(rcs) if args[0] == "compact_table_by_id" else 0
        return types.SimpleNamespace(returncode=rc, stdout="", stderr="")

    runner.yb_admin = yb_admin
    t = threading.Thread(target=runner.run, daemon=True)
    t.start()
    t.join(timeout=20)
    assert not t.is_alive()
    events = [json.loads(l)["event"] for l in (tmp_path / "work/compact.log").read_text().splitlines()]
    assert "abort" not in events and events[-1] == "all_done"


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


def _fake_bin(tmp_path, name, body):
    bindir = tmp_path / "fakebin"
    bindir.mkdir(exist_ok=True)
    f = bindir / name
    f.write_text("#!/bin/sh\n" + body + "\n")
    f.chmod(f.stat().st_mode | stat.S_IEXEC)
    return bindir


DSN = "postgresql+psycopg2://yugabyte:yugabyte@127.0.0.1:5433/crawlerdb"


@pytest.mark.parametrize("docker_body", [
    "exit 1",                    # docker exec / ysqlsh fails: both readings empty
    "exit 0",                    # succeeds but prints nothing: both readings empty
    "echo 'ERROR: timeout'",     # prints something that is not a number
])
def test_preflight_fails_closed_when_the_configured_connection_check_reads_nothing(tmp_path, docker_body):
    bindir = _fake_bin(tmp_path, "docker", docker_body)
    env = {"PATH": f"{bindir}:{os.environ['PATH']}", "DSN": DSN}
    p = _preflight(tmp_path, **env)
    assert p.returncode == 1 and "cannot read connection counts" in p.stderr, p.stderr
    assert "preflight ok" not in p.stderr
    p = _preflight(tmp_path, FORCE="1", **env)
    assert p.returncode == 0 and "FORCE=1" in p.stderr


def test_preflight_connection_check_reads_the_dsn_endpoint(tmp_path):
    body = 'case "$*" in *max_connections*) echo 300;; *pg_stat_activity*) echo 12;; *) exit 1;; esac'
    bindir = _fake_bin(tmp_path, "docker", body)
    p = _preflight(tmp_path, PATH=f"{bindir}:{os.environ['PATH']}", DSN=DSN)
    assert p.returncode == 0 and "conns 12/300" in p.stderr, p.stderr


@pytest.mark.parametrize("curl_body", [
    "exit 28",                                           # --max-time hit: no output
    "echo '<html>502 Bad Gateway</html>'",              # not JSON
    "echo '{\"data\": {\"result\": [{\"values\": [[\"1\", \"{}\"]]}]}}'",  # no rescore_ttl_days
])
def test_preflight_fails_closed_when_the_configured_loki_check_reads_nothing(tmp_path, curl_body):
    bindir = _fake_bin(tmp_path, "curl", curl_body)
    env = {k: v for k, v in OK.items() if k != "PREFLIGHT_TTL"}
    base = {"PATH": f"{bindir}:{os.environ['PATH']}", "HOME": str(tmp_path), **env,
            "LOKI_URL": "http://loki.invalid:3100"}
    p = subprocess.run(["bash", str(PREFLIGHT)], env=base, capture_output=True, text=True, timeout=30)
    assert p.returncode == 1 and "cannot read the production rescore_gate" in p.stderr, p.stderr
    p = subprocess.run(["bash", str(PREFLIGHT)], env={**base, "FORCE": "1"}, capture_output=True, text=True,
                       timeout=30)
    assert p.returncode == 0 and "FORCE=1" in p.stderr


def test_preflight_reads_ttl_zero_from_loki(tmp_path):
    line = '{"event": "rescore_gate", "rescore_ttl_days": 0}'
    resp = {"data": {"result": [{"values": [["2", line], ["1", '{"rescore_ttl_days": 5}']]}]}}
    bindir = _fake_bin(tmp_path, "curl", f"cat <<'EOF'\n{json.dumps(resp)}\nEOF")
    env = {k: v for k, v in OK.items() if k != "PREFLIGHT_TTL"}
    p = subprocess.run(["bash", str(PREFLIGHT)], capture_output=True, text=True, timeout=30,
                       env={"PATH": f"{bindir}:{os.environ['PATH']}", "HOME": str(tmp_path), **env,
                            "LOKI_URL": "http://loki.invalid:3100"})
    assert p.returncode == 0 and "prod ttl 0" in p.stderr, p.stderr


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
    # FAKE_EXISTS: a container named $NAME exists; FAKE_LABELS: what the label template prints;
    # FAKE_STOP_RC: exit code of docker stop; FAKE_RUNNING: State.Running after the stop.
    docker.write_text(f"""#!/bin/sh
echo "$@" >> {tmp_path}/docker.log
case "$1" in
  inspect)
    [ -n "$FAKE_EXISTS" ] || exit 1
    case "$*" in
      *Labels*) printf '%s\\n' "$FAKE_LABELS" ;;
      *State.Running*) echo "${{FAKE_RUNNING:-false}}" ;;
    esac
    exit 0 ;;
  stop) exit "${{FAKE_STOP_RC:-0}}" ;;
esac
exit 0
""")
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


def _docker_cmds(tmp_path):
    log = tmp_path / "docker.log"
    return [l.split()[0] for l in log.read_text().splitlines()] if log.exists() else []


T = "2026-12-01T06:54:00+00:00"


def test_run_backfill_labels_the_container_it_starts(tmp_path):
    p = _run(tmp_path, "1", T)
    assert p.returncode == 0, p.stderr
    run = [l for l in (tmp_path / "docker.log").read_text().splitlines() if l.startswith("run ")][0]
    assert "--label bulk_rescore.runner=run_backfill.sh" in run
    assert f"--label bulk_rescore.state_dir={tmp_path / 'state'}" in run
    assert "stop" not in _docker_cmds(tmp_path) and "rm" not in _docker_cmds(tmp_path)


def test_run_backfill_replaces_its_own_container_gracefully(tmp_path):
    p = _run(tmp_path, "1", T, FAKE_EXISTS="1", FAKE_LABELS=f"run_backfill.sh|{tmp_path / 'state'}")
    assert p.returncode == 0, p.stderr
    lines = (tmp_path / "docker.log").read_text().splitlines()
    cmds = [l.split()[0] for l in lines]
    assert cmds.index("stop") < cmds.index("rm") < cmds.index("run")
    assert "stop -t 60 bulk-rescore" in lines
    assert "rm bulk-rescore" in lines  # ordinary removal, only after Running=false was read
    assert not any(l.startswith("rm -f") or l.startswith("kill") for l in lines)


@pytest.mark.parametrize("labels", [
    "<no value>|<no value>",                       # someone else's container named bulk-rescore
    "run_backfill.sh|/home/other/bulk-rescore/x",   # this runner, but another STATE_DIR
    "",
])
def test_run_backfill_refuses_a_container_it_does_not_own(tmp_path, labels):
    p = _run(tmp_path, "1", T, FAKE_EXISTS="1", FAKE_LABELS=labels)
    assert p.returncode == 1 and "was not started by run_backfill.sh" in p.stderr, p.stderr
    cmds = _docker_cmds(tmp_path)
    assert set(cmds) <= {"inspect"}, cmds  # no logs/stop/rm/run against the foreign container
    assert not (tmp_path / "state/control.yaml").exists()


@pytest.mark.parametrize("env, reason", [
    ({"FAKE_STOP_RC": "1"}, "docker stop bulk-rescore failed"),
    ({"FAKE_RUNNING": "true"}, "still running after docker stop"),
])
def test_run_backfill_stops_when_the_graceful_stop_does_not_succeed(tmp_path, env, reason):
    p = _run(tmp_path, "1", T, FAKE_EXISTS="1", FAKE_LABELS=f"run_backfill.sh|{tmp_path / 'state'}", **env)
    assert p.returncode == 1 and reason in p.stderr, p.stderr
    cmds = _docker_cmds(tmp_path)
    assert "stop" in cmds and "rm" not in cmds and "run" not in cmds, cmds
