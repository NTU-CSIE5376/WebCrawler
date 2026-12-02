"""Exercise the approved deployment configuration through service loaders."""
from configparser import ConfigParser
from pathlib import Path
from types import SimpleNamespace

import yaml

ROOT = Path(__file__).resolve().parents[3]
CONTROL = ROOT / "containers/scheduler_control/config/control.yaml"
SITEMAP = ROOT / "containers/sitemap_patroller/config/sitemap.yaml"
INGEST = ROOT / "containers/scheduler_ingest/config/ingest.yaml"


def test_supervisor_workers_match_scorer_configuration():
    cfg = yaml.safe_load(CONTROL.read_text())["golden_discovery_ranker_v1"]
    supervisor = ConfigParser(interpolation=None)
    supervisor.read(ROOT / "containers/scheduler_control/supervisord.conf")
    program = supervisor["program:golden_discovery_ranker_v1"]

    # A mismatch starts workers outside main.py's accepted worker-id range.
    assert program.getint("numprocs_start") == 0
    assert program.getint("numprocs") == cfg["num_workers"] == 16


def _run_scorer_with_tracked_config(monkeypatch, extra_env=None):
    from containers.scheduler_control.scorer import main

    for name in list(main.os.environ):
        if name.startswith(main.ENV_PREFIX + "_"):
            monkeypatch.delenv(name)
    # Compose enables the service; model selection comes from the tracked YAML.
    monkeypatch.setenv(main.ENV_PREFIX + "_ENABLED", "true")
    for name, value in (extra_env or {}).items():
        monkeypatch.setenv(main.ENV_PREFIX + "_" + name, value)
    monkeypatch.setattr(main, "configure_logging", lambda **kwargs: None)
    monkeypatch.setattr(main, "create_engine", lambda *args, **kwargs: None)
    monkeypatch.setattr(main, "sessionmaker", lambda **kwargs: None)
    monkeypatch.setattr(main, "Path", lambda value: SimpleNamespace(exists=lambda: True))

    loaded = {}
    v1 = SimpleNamespace(score_many=lambda urls: [])
    v2 = SimpleNamespace(heads=["general"], metadata={})

    def load_v1(path):
        loaded["v1"] = path
        return v1

    def load_v2(path, *, v1_scorer):
        loaded["v2"] = path
        loaded["fallback"] = v1_scorer
        return v2

    mgl = SimpleNamespace(metadata={"model_name": "mgl_pself_v2"}, feature_version="mgl_pself_v2")

    def load_mgl(path):
        loaded["mgl_path"] = path
        return mgl

    monkeypatch.setattr(main.GoldenDiscoveryRuntimeScorer, "load", load_v1)
    monkeypatch.setattr(main.GoldenDiscoveryRuntimeScorerV2, "load", load_v2)
    monkeypatch.setattr(main, "load_mgl_scorer", load_mgl)

    class Service:
        def __init__(self, *, cfg, Session, scorer, shadow_scorer=None, mgl_live=False):
            loaded["config"] = cfg
            loaded["scorer"] = scorer
            loaded["mgl"] = (shadow_scorer, mgl_live)

        def run_once(self):
            loaded["ran"] = True

    monkeypatch.setattr(main, "GoldenDiscoveryRankerService", Service)
    monkeypatch.setattr(
        "sys.argv", ["scorer", "--config", str(CONTROL), "--worker-id", "15", "--once"]
    )
    main.main()
    loaded["mgl_scorer"] = mgl
    return loaded, v1, v2


def test_scorer_starts_approved_model_without_private_model_overrides(monkeypatch):
    loaded, v1, v2 = _run_scorer_with_tracked_config(monkeypatch)

    # The legacy artifacts stay loaded for an explicit MGL rollback.
    assert loaded["v2"] == "/app/artifacts/golden_discovery_ranker_v2.joblib"
    assert loaded["v1"] == "/app/artifacts/golden_discovery_ranker_v1.joblib"
    # Approved production config: MGL P_self v2 live, scoring only rows left unscored.
    assert loaded["mgl_path"] == "/app/artifacts/mgl_pself_v2.joblib"
    assert loaded["mgl"] == (loaded["mgl_scorer"], True)
    assert loaded["config"].rescore_before is None
    assert loaded["config"].rescore_ttl_days == 0
    assert loaded["config"].min_age_days == 0
    assert loaded["config"].score_change_min_dlogit == 0.1
    assert loaded["config"].unscored_query == "hint"
    assert loaded["config"].unscored_fallback_minutes == 60
    assert loaded["config"].unscored_fallback_query == "first_seen"
    assert loaded["config"].unscored_all_domains is True
    assert loaded["fallback"] is v1.score_many
    assert loaded["scorer"] is v2
    assert loaded["config"].num_workers == 16
    assert loaded["config"].statement_timeout_sec == 30
    assert loaded["config"].domain_priority_steering_enabled is True
    assert loaded["ran"] is True


def test_scorer_kill_switches_restore_legacy_scoring(monkeypatch):
    loaded, _, v2 = _run_scorer_with_tracked_config(monkeypatch, {
        "MGL_LIVE_ENABLED": "false", "RESCORE_TTL_DAYS": "5", "MIN_AGE_DAYS": "3", "UNSCORED_QUERY": "lateral",
    })

    assert "mgl_path" not in loaded
    assert loaded["mgl"] == (None, False)
    assert loaded["scorer"] is v2
    assert (loaded["config"].rescore_ttl_days, loaded["config"].min_age_days) == (5, 3)
    assert loaded["config"].unscored_query == "lateral"


def test_scorer_fallback_query_kill_switch_restores_single_scan(monkeypatch):
    loaded, _, _ = _run_scorer_with_tracked_config(monkeypatch, {"UNSCORED_FALLBACK_QUERY": "single_scan"})

    assert loaded["config"].unscored_query == "hint"
    assert loaded["config"].unscored_fallback_query == "single_scan"


def _load_ingest_scorers_from_tracked_config(monkeypatch, extra_env=None):
    from containers.scheduler_ingest.ingestor import main as ingest_main
    from libs.scoring import mgl_pself_v2_runtime

    for name in list(ingest_main.os.environ):
        if name.startswith(ingest_main.RANKER_ENV_PREFIX + "_"):
            monkeypatch.delenv(name)
    for name, value in (extra_env or {}).items():
        monkeypatch.setenv(ingest_main.RANKER_ENV_PREFIX + "_" + name, value)
    loaded = {}
    mgl = SimpleNamespace(metadata={"model_name": "mgl_pself_v2"}, feature_version="mgl_pself_v2")

    def load_mgl(path):
        loaded["mgl_path"] = path
        return mgl

    monkeypatch.setattr(mgl_pself_v2_runtime.MglPselfV2Scorer, "load", staticmethod(load_mgl))
    monkeypatch.setattr(ingest_main, "_load_inline_ranker", lambda raw: None)
    raw = yaml.safe_load(INGEST.read_text())
    return ingest_main._load_inline_scorers(raw), loaded, mgl


def test_ingest_scores_with_approved_mgl_v2_at_write_time(monkeypatch):
    (v1, v2, rescore_existing, min_dlogit), loaded, mgl = _load_ingest_scorers_from_tracked_config(monkeypatch)

    assert loaded["mgl_path"] == "/app/artifacts/mgl_pself_v2.joblib"
    assert v1 is None
    assert v2 is mgl
    assert rescore_existing is True
    assert min_dlogit == 0.1


def test_ingest_kill_switch_turns_mgl_v2_off(monkeypatch):
    (_, v2, rescore_existing, _), loaded, _ = _load_ingest_scorers_from_tracked_config(
        monkeypatch, {"INGEST_MGL_V2_ENABLED": "false"})

    assert "mgl_path" not in loaded
    assert v2 is None
    assert rescore_existing is False


def test_patrol_loads_approved_cadence_without_database_access(monkeypatch):
    from containers.sitemap_patroller.patrol import main

    def load_config(path):
        source = Path(path)
        if str(source).startswith("/app/"):
            source = ROOT / source.relative_to("/app")
        return yaml.safe_load(source.read_text())

    monkeypatch.setattr(main, "load_yaml", load_config)
    monkeypatch.setattr(main.psycopg2, "connect", lambda dsn: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(main, "load_sharding_config", lambda path, conn: ({}, set()))

    cfg, loop_interval = main._load_config(str(SITEMAP))

    assert (cfg.batch_limit, cfg.global_delay_sec, loop_interval) == (1000, 0.5, 60)
    assert cfg.per_domain_cooldown_sec == 60
    assert cfg.due_interval_hours == 24


def test_offerer_sizes_connection_pool_for_parallel_demand_queries(monkeypatch):
    from containers.scheduler_control.offerer import main

    raw = yaml.safe_load(CONTROL.read_text())
    raw["offerer"].update(job_api_url="http://api:8080", job_demand_query_workers=4)
    observed = {}

    def create_engine(*args, pool_size, **kwargs):
        observed["pool_size"] = pool_size
        return None

    class OffererService:
        def __init__(self, cfg, deriv, strategy):
            observed["workers"] = strategy.demand_query_workers

        def run_forever(self):
            pass

    monkeypatch.setenv("OFFERER_STRATEGY", "golden_discovery_ranker_v1")
    monkeypatch.setattr(main, "load_yaml", lambda path: raw)
    monkeypatch.setattr(main, "configure_logging", lambda **kwargs: None)
    monkeypatch.setattr(main, "create_engine", create_engine)
    monkeypatch.setattr(main, "OffererService", OffererService)
    monkeypatch.setattr("sys.argv", ["offerer", "--config", str(CONTROL), "--offerer-id", "0"])

    main.main()

    assert observed == {"pool_size": 4, "workers": 4}
