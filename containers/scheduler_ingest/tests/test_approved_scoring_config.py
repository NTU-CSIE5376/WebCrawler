"""Exercise write-time scoring settings through the split ingestors' shared loader."""
from pathlib import Path
from types import SimpleNamespace

import yaml

INGEST = Path(__file__).resolve().parents[1] / "config/ingest.yaml"


def _load_ingest_scorers_from_tracked_config(monkeypatch, extra_env=None):
    from containers.scheduler_ingest.ingestor.libs import config as ingest_config
    from libs.scoring import mgl_pself_v2_runtime

    for name in list(ingest_config.os.environ):
        if name.startswith(ingest_config.RANKER_ENV_PREFIX + "_"):
            monkeypatch.delenv(name)
    for name, value in (extra_env or {}).items():
        monkeypatch.setenv(ingest_config.RANKER_ENV_PREFIX + "_" + name, value)
    loaded = {}
    mgl = SimpleNamespace(metadata={"model_name": "mgl_pself_v2"}, feature_version="mgl_pself_v2")

    def load_mgl(path):
        loaded["mgl_path"] = path
        return mgl

    monkeypatch.setattr(mgl_pself_v2_runtime.MglPselfV2Scorer, "load", staticmethod(load_mgl))
    monkeypatch.setattr(ingest_config, "_load_inline_ranker", lambda raw: None)
    raw = yaml.safe_load(INGEST.read_text())
    return ingest_config._load_inline_scorers(raw), loaded, mgl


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
