from __future__ import annotations

import argparse
import os
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from libs.config.loader import load_yaml, require
from libs.obslog import configure as configure_logging

from .service import OffererDerivation, OffererConfig, OffererService
from .selection.golden_discovery_ranker_v1_strategy import GoldenDiscoveryRankerV1Strategy
from .selection.example_strategy import ExampleStrategy
from .selection.read_only_strategy import ReadOnlyStrategy


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--offerer-id", type=int, required=True)
    args = ap.parse_args()

    configure_logging(service="offerer", worker_id=args.offerer_id)
    raw = load_yaml(args.config)

    offerer = require(raw, "offerer")
    pg = require(raw, "postgres")

    id_start = int(offerer.get("id_start", 0))
    id_end = int(offerer.get("id_end", 0))
    offerer_id = int(args.offerer_id)

    if not (id_start <= offerer_id <= id_end):
        raise SystemExit(f"offerer-id {offerer_id} not in configured range [{id_start}, {id_end}]")

    strategy_name = os.environ.get("OFFERER_STRATEGY", "").lower()
    job_api_url = str(offerer.get("job_api_url", ""))
    demand_query_workers = 1
    if strategy_name == "golden_discovery_ranker_v1" and job_api_url:
        demand_query_workers = int(offerer.get("job_demand_query_workers", 1))
        if demand_query_workers < 1:
            raise ValueError("job_demand_query_workers must be positive")

    engine = create_engine(
        str(require(pg, "dsn")),
        pool_pre_ping=True,
        pool_recycle=1800,
        pool_size=max(2, demand_query_workers),
        max_overflow=1,
        pool_timeout=30,
        future=True,
        connect_args={
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 5,
            "keepalives_count": 5
        },
    )
    Session = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)

    if strategy_name == "read_only":
        selector = ReadOnlyStrategy(Session=Session)
    elif strategy_name == "golden_discovery_ranker_v1":
        selector = GoldenDiscoveryRankerV1Strategy(
            Session=Session, use_url_priority=bool(job_api_url),
            demand_query_workers=demand_query_workers)
    else:
        selector = ExampleStrategy(Session=Session)

    deriv = OffererDerivation(
        queue_dir_template=str(offerer.get("queue_dir_template", "/data/ipc/url_queue/crawler_{id:02d}")),
        total_shards=int(offerer.get("total_shards", 256)),
        shards_per_offerer=int(offerer.get("shards_per_offerer", 16)),
    )

    cfg = OffererConfig(
        offerer_id=offerer_id,
        scan_interval_sec=int(offerer.get("scan_interval_sec", 300)),
        max_domain_files=int(offerer.get("max_domain_files", 32)),
        low_watermark_domains=int(offerer.get("low_watermark_domains", 16)),
        per_domain_url_cap=int(offerer.get("per_domain_url_cap", 100)),
        stats_dir=str(offerer.get("stats_dir", "/data/ipc/stats")),
        job_api_url=job_api_url,
        job_api_max_urls=int(offerer.get("job_api_max_urls", 10000)),
        max_outstanding_job_urls=int(offerer.get("max_outstanding_job_urls", 100000)),
        job_allocation_method=str(offerer.get("job_allocation_method", "mip")),
        job_planning_horizon_sec=float(offerer.get("job_planning_horizon_sec", 60)),
        job_probe_urls=int(offerer.get("job_probe_urls", 8)),
        job_overload_penalty=float(offerer.get("job_overload_penalty", .2)),
        job_mip_time_limit_sec=float(offerer.get("job_mip_time_limit_sec", 1)),
        peek_multiplier=int(offerer.get("peek_multiplier", 3)),
        peek_hard_cap=int(offerer.get("peek_hard_cap", 1000)),
        job_url_budget=int(offerer.get("job_url_budget", 50000)),
    )

    OffererService(cfg, deriv, selector).run_forever()


if __name__ == "__main__":
    main()
