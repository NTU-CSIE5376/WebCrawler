from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from libs.config.loader import load_yaml, require
from libs.obslog import configure as configure_logging
from libs.scoring.golden_discovery_runtime import GoldenDiscoveryRuntimeScorer
from libs.scoring.golden_discovery_runtime_v2 import GoldenDiscoveryRuntimeScorerV2
from libs.scoring.mgl_pself_v2_runtime import load_mgl_scorer

from .service import GoldenDiscoveryRankerConfig, GoldenDiscoveryRankerService


SERVICE_NAME = "golden_discovery_ranker_v1"
ENV_PREFIX = "GOLDEN_DISCOVERY_RANKER_V1"

logger = logging.getLogger(SERVICE_NAME)


def _env_bool(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    return int(value) if value not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    value = os.environ.get(name)
    return float(value) if value not in (None, "") else default


def _env_str(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def load_mgl(scorer_raw: dict[str, Any], worker_id: int):
    """(MGL P_self scorer or None, live flag).

    Shadow only: a bad artifact disables MGL and the ranker keeps running. MGL live: a bad artifact
    fails startup (SystemExit after mgl_live.disabled reason=artifact_load_failed), because running
    on would write legacy scores while MGL is meant to be live. Kill switch: MGL_LIVE_ENABLED=false.

    mgl_shadow_enabled logs how MGL would re-rank each batch; mgl_live_enabled
    writes the MGL score to url_score instead of the legacy score (step R2). Both
    use mgl_shadow_artifact. Startup always logs mgl_shadow.* and mgl_live.*.
    """
    shadow_on = _env_bool(f"{ENV_PREFIX}_MGL_SHADOW_ENABLED", bool(scorer_raw.get("mgl_shadow_enabled", False)))
    live_on = _env_bool(f"{ENV_PREFIX}_MGL_LIVE_ENABLED", bool(scorer_raw.get("mgl_live_enabled", False)))
    path = _env_str(f"{ENV_PREFIX}_MGL_SHADOW_ARTIFACT", str(scorer_raw.get("mgl_shadow_artifact", "")))

    def _log(kind: str, on: bool, **extra) -> None:
        state = "enabled" if on else "disabled"
        log = logger.info if on or extra.get("reason") == "config" else logger.error
        log(f"{SERVICE_NAME}.{kind}.{state}",
            extra={"event": f"{SERVICE_NAME}.{kind}.{state}", "worker_id": worker_id, **extra})

    mgl = None
    failed: dict[str, str] = {}
    if shadow_on or live_on:
        try:
            mgl = load_mgl_scorer(path)
        except Exception as e:
            failed = {"reason": "artifact_load_failed", "artifact_path": path, "error": str(e)}
    loaded = {"artifact_path": path, "model_name": mgl.metadata.get("model_name"),
              "score_version": mgl.metadata.get("score_version"),
              "feature_version": str(getattr(mgl, "feature_version", 1))} if mgl is not None else {}
    for kind, on in (("mgl_shadow", shadow_on), ("mgl_live", live_on)):
        if not on:
            _log(kind, False, reason="config")
        elif mgl is None:
            _log(kind, False, **failed)
        else:
            _log(kind, True, **loaded)
    if live_on and mgl is None:
        raise SystemExit(f"MGL live is enabled but the MGL artifact did not load: {path!r} ({failed.get('error')})")
    return mgl, bool(live_on and mgl is not None)


def load_scorers(scorer_raw: dict[str, Any], worker_id: int):
    """(legacy scorer or None, MGL scorer or None, MGL live flag).

    The legacy ranker artifact is required, as before, unless MGL live is on and loads: then a missing
    legacy artifact only logs legacy_scorer.disabled reason=mgl_only and the service runs MGL-only. With
    MGL live, a batch whose MGL scoring fails is always rolled back, never written with the legacy score;
    a loaded legacy scorer is used only when MGL live is off. A legacy artifact that exists but does not
    load still fails startup.
    """
    artifact_path = _env_str(f"{ENV_PREFIX}_ARTIFACT", str(scorer_raw.get("artifact_path", "")))
    if not artifact_path or not Path(artifact_path).exists():
        mgl_scorer, mgl_live = load_mgl(scorer_raw, worker_id)
        if not mgl_live:
            raise SystemExit(f"Golden Discovery Ranker artifact not found: {artifact_path!r}")
        logger.warning(
            f"{SERVICE_NAME}.legacy_scorer.disabled",
            extra={"event": f"{SERVICE_NAME}.legacy_scorer.disabled", "worker_id": worker_id,
                   "reason": "mgl_only", "artifact_path": artifact_path},
        )
        return None, mgl_scorer, True

    # model_kind selects v1 (default) or the v2 prefetch-hybrid ranker. v2
    # optionally takes a v1 artifact as the fallback scorer for domains it does
    # not cover (unknown / non-top-30); without it the v2 general head scores them.
    model_kind = _env_str(f"{ENV_PREFIX}_MODEL_KIND", str(scorer_raw.get("model_kind", "v1"))).lower()
    if model_kind == "v2":
        v1_fb_path = _env_str(
            f"{ENV_PREFIX}_V1_FALLBACK_ARTIFACT",
            str(scorer_raw.get("v1_fallback_artifact", "")),
        )
        v1_fallback = None
        if v1_fb_path and Path(v1_fb_path).exists():
            v1_fallback = GoldenDiscoveryRuntimeScorer.load(v1_fb_path).score_many
        scorer = GoldenDiscoveryRuntimeScorerV2.load(artifact_path, v1_scorer=v1_fallback)
    else:
        scorer = GoldenDiscoveryRuntimeScorer.load(artifact_path)
    logger.info(
        f"{SERVICE_NAME}.loaded",
        extra={
            "event": f"{SERVICE_NAME}.loaded",
            "worker_id": worker_id,
            "artifact_path": artifact_path,
            "heads": ",".join(scorer.heads),
            "model_name": scorer.metadata.get("model_name"),
            "score_version": scorer.metadata.get("score_version"),
        },
    )
    mgl_scorer, mgl_live = load_mgl(scorer_raw, worker_id)
    return scorer, mgl_scorer, mgl_live


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--worker-id", type=int, required=True)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()

    configure_logging(service=SERVICE_NAME, worker_id=args.worker_id)
    raw = load_yaml(args.config)
    pg = require(raw, "postgres")
    scorer_raw: dict[str, Any] = dict(raw.get(SERVICE_NAME) or {})

    enabled = _env_bool(f"{ENV_PREFIX}_ENABLED", bool(scorer_raw.get("enabled", False)))
    if not enabled:
        logger.info(
            f"{SERVICE_NAME}.disabled",
            extra={"event": f"{SERVICE_NAME}.disabled", "worker_id": args.worker_id},
        )
        return

    num_workers = _env_int(f"{ENV_PREFIX}_WORKERS", int(scorer_raw.get("num_workers", 1)))
    worker_id = int(args.worker_id)
    if not (0 <= worker_id < num_workers):
        raise SystemExit(f"worker-id {worker_id} not in configured range [0, {num_workers - 1}]")

    engine = create_engine(
        str(require(pg, "dsn")),
        pool_pre_ping=True,
        pool_recycle=1800,
        pool_size=1,
        max_overflow=1,
        pool_timeout=30,
        future=True,
        connect_args={
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 5,
            "keepalives_count": 5,
        },
    )
    Session = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)

    scorer, mgl_scorer, mgl_live = load_scorers(scorer_raw, worker_id)

    cfg = GoldenDiscoveryRankerConfig(
        total_shards=_env_int(f"{ENV_PREFIX}_TOTAL_SHARDS", int(scorer_raw.get("total_shards", 256))),
        num_workers=num_workers,
        worker_id=worker_id,
        batch_size=_env_int(f"{ENV_PREFIX}_BATCH_SIZE", int(scorer_raw.get("batch_size", 1000))),
        scan_interval_sec=_env_int(
            f"{ENV_PREFIX}_SCAN_INTERVAL_SEC",
            int(scorer_raw.get("scan_interval_sec", 60)),
        ),
        max_batches_per_shard=_env_int(
            f"{ENV_PREFIX}_MAX_BATCHES_PER_SHARD",
            int(scorer_raw.get("max_batches_per_shard", 4)),
        ),
        domain_priority_steering_enabled=_env_bool(
            f"{ENV_PREFIX}_DOMAIN_PRIORITY_STEERING_ENABLED",
            bool(scorer_raw.get("domain_priority_steering_enabled", False)),
        ),
        rescore_ttl_days=_env_int(
            f"{ENV_PREFIX}_RESCORE_TTL_DAYS",
            int(scorer_raw.get("rescore_ttl_days", 5)),
        ),
        min_age_days=_env_int(
            f"{ENV_PREFIX}_MIN_AGE_DAYS",
            int(scorer_raw.get("min_age_days", 3)),
        ),
        unscored_query=_env_str(f"{ENV_PREFIX}_UNSCORED_QUERY",
                                str(scorer_raw.get("unscored_query") or "lateral")) or "lateral",
        unscored_fallback_minutes=_env_int(
            f"{ENV_PREFIX}_UNSCORED_FALLBACK_MINUTES",
            int(scorer_raw.get("unscored_fallback_minutes", 60)),
        ),
        unscored_fallback_query=_env_str(
            f"{ENV_PREFIX}_UNSCORED_FALLBACK_QUERY",
            str(scorer_raw.get("unscored_fallback_query") or "single_scan")) or "single_scan",
        unscored_all_domains=_env_bool(
            f"{ENV_PREFIX}_UNSCORED_ALL_DOMAINS",
            bool(scorer_raw.get("unscored_all_domains", False)),
        ),
        statement_timeout_sec=_env_int(
            f"{ENV_PREFIX}_STATEMENT_TIMEOUT_SEC",
            int(scorer_raw.get("statement_timeout_sec", 30)),
        ),
        rescore_before=_env_str(f"{ENV_PREFIX}_RESCORE_BEFORE", str(scorer_raw.get("rescore_before") or "")) or None,
        score_change_min_dlogit=_env_float(
            f"{ENV_PREFIX}_SCORE_CHANGE_MIN_DLOGIT",
            float(scorer_raw.get("score_change_min_dlogit", 0.0)),
        ),
    )
    logger.info(
        f"{SERVICE_NAME}.rescore_gate",
        extra={"event": f"{SERVICE_NAME}.rescore_gate", "worker_id": worker_id,
               "mode": ("before" if cfg.rescore_before else "ttl" if cfg.rescore_ttl_days > 0 else "unscored_only"),
               "rescore_before": cfg.rescore_before, "rescore_ttl_days": cfg.rescore_ttl_days,
               "min_age_days": cfg.min_age_days, "score_change_min_dlogit": cfg.score_change_min_dlogit,
               "unscored_query": cfg.unscored_query,
               "unscored_query_active": (cfg.unscored_query if not cfg.rescore_before and cfg.rescore_ttl_days <= 0
                                         else "lateral"),
               "unscored_fallback_minutes": cfg.unscored_fallback_minutes,
               "unscored_fallback_query": cfg.unscored_fallback_query,
               "unscored_all_domains": cfg.unscored_all_domains,
               "unscored_all_domains_active": (cfg.unscored_all_domains and cfg.domain_priority_steering_enabled
                                               and not cfg.rescore_before and cfg.rescore_ttl_days <= 0
                                               and cfg.unscored_query != "first_seen")},
    )

    svc = GoldenDiscoveryRankerService(cfg=cfg, Session=Session, scorer=scorer,
                                       shadow_scorer=mgl_scorer, mgl_live=mgl_live)
    if args.once:
        svc.run_once()
        return
    svc.run_forever()


if __name__ == "__main__":
    main()
