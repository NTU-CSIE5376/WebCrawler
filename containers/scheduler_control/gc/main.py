from __future__ import annotations

import argparse
import logging
import os

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from libs.config.loader import load_yaml, require
from libs.obslog import configure as configure_logging

from .service import FrontierGCConfig, FrontierGCService

logger = logging.getLogger("gc")


def _env_bool(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() not in ("0", "false", "no", "off")


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    return default if value is None or value.strip() == "" else int(value)


def build_config(gc: dict) -> FrontierGCConfig:
    """GC config from the yaml section. The two frozen-eviction keys are optional;
    env GC_FROZEN_EVICT_HASH_SLICED / GC_FROZEN_EVICT_MAX_ROWS_PER_SHARD override them."""
    return FrontierGCConfig(
        total_shards=int(gc.get("total_shards", 256)),
        frontier_cap=int(gc.get("frontier_cap", 1_000_000)),
        yield_floor=float(gc.get("yield_floor", 0.01)),
        sample_percent=float(gc.get("sample_percent", 0.5)),
        stale_pending_days=int(gc.get("stale_pending_days", 60)),
        frozen_pending_days=int(gc.get("frozen_pending_days", 7)),
        batch_size=int(gc.get("batch_size", 5000)),
        run_hour_utc=int(gc.get("run_hour_utc", 4)),
        run_minute_utc=int(gc.get("run_minute_utc", 0)),
        check_interval_sec=int(gc.get("check_interval_sec", 3600)),
        catch_up_on_start=bool(gc.get("catch_up_on_start", True)),
        frozen_evict_hash_sliced=_env_bool(
            "GC_FROZEN_EVICT_HASH_SLICED", bool(gc.get("frozen_evict_hash_sliced", True))),
        frozen_evict_max_rows_per_shard=_env_int(
            "GC_FROZEN_EVICT_MAX_ROWS_PER_SHARD", int(gc.get("frozen_evict_max_rows_per_shard", 0))),
        **freeze_config_from(gc),
    )


def log_frozen_evict_config(cfg: FrontierGCConfig) -> None:
    mode = "hash_sliced" if cfg.frozen_evict_hash_sliced else "ordered"
    logger.info(
        f"gc.frozen_evict.{mode}",
        extra={"event": f"gc.frozen_evict.{mode}",
               "max_rows_per_shard": cfg.frozen_evict_max_rows_per_shard,
               "batch_size": cfg.batch_size,
               "frozen_pending_days": cfg.frozen_pending_days},
    )


def _env(name: str):
    value = os.environ.get(name)
    return None if value is None or value.strip() == "" else value.strip()


def freeze_config_from(gc: dict) -> dict:
    """Freeze-rule keys of the gc section (all optional), each overridable by env."""
    def flag(env: str, key: str, default: bool) -> bool:
        v = _env(env)
        if v is None:
            return bool(gc.get(key, default))
        return v.lower() not in ("0", "false", "no", "off")

    def num(env: str, key: str, default, cast):
        v = _env(env)
        return cast(v) if v is not None else cast(gc.get(key, default))

    return {
        "freeze_by_success_rate": flag("GC_FREEZE_BY_SUCCESS_RATE", "freeze_by_success_rate", True),
        "freeze_window_days": num("GC_FREEZE_WINDOW_DAYS", "freeze_window_days", 7, int),
        "freeze_success_floor": num("GC_FREEZE_SUCCESS_FLOOR", "freeze_success_floor", 0.5, float),
        "unfreeze_success_floor": num("GC_UNFREEZE_SUCCESS_FLOOR", "unfreeze_success_floor", 0.75, float),
        "freeze_min_attempts": num("GC_FREEZE_MIN_ATTEMPTS", "freeze_min_attempts", 200, int),
        "freeze_dry_run": flag("GC_FREEZE_DRY_RUN", "freeze_dry_run", False),
        "unfreeze_under_cap": flag("GC_UNFREEZE_ON_PENDING_UNDER_CAP", "unfreeze_under_cap", False),
    }


def log_freeze_rule(cfg: FrontierGCConfig) -> None:
    rule = "success_rate" if cfg.freeze_by_success_rate else "yield"
    logger.info(
        f"gc.freeze_rule.{rule}",
        extra={"event": f"gc.freeze_rule.{rule}", "dry_run": cfg.freeze_dry_run,
               "window_days": cfg.freeze_window_days,
               "freeze_success_floor": cfg.freeze_success_floor,
               "unfreeze_success_floor": cfg.unfreeze_success_floor,
               "min_attempts": cfg.freeze_min_attempts,
               "frontier_cap": cfg.frontier_cap, "yield_floor": cfg.yield_floor,
               "unfreeze_under_cap": cfg.unfreeze_under_cap},
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()

    configure_logging(service="gc")

    raw = load_yaml(args.config)
    pg = require(raw, "postgres")
    gc = require(raw, "gc")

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
            # Single-threaded scans: the DB host is disk-constrained and
            # parallel workers' shared-memory segments can fail to allocate.
            "options": "-c max_parallel_workers_per_gather=0",
        },
    )
    Session = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)

    cfg = build_config(gc)
    log_frozen_evict_config(cfg)
    log_freeze_rule(cfg)

    svc = FrontierGCService(cfg=cfg, Session=Session)
    if args.once:
        svc.run_once()
        return
    svc.run_forever()


if __name__ == "__main__":
    main()
