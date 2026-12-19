from ..libs.config import (
    _inline_score_batch_size,
    _inline_score_timeout_sec,
    _load_inline_scorers,
    discovery_batch_concurrency,
)
from ..libs.worker import run
from .database import DiscoveryDatabase
from .service import DiscoveryIngestor


_LOAD_SCORERS = object()


def _database(dsn, config, *, pool_size=None, scorers=_LOAD_SCORERS):
    settings = config["discovery_ingestor"]
    database = settings.get("database", {})
    v1, v2, rescore, min_dlogit = _load_inline_scorers(config) if scorers is _LOAD_SCORERS else scorers
    return DiscoveryDatabase(
        dsn=dsn,
        inline_ranker=v1,
        mgl_v2_ranker=v2,
        rescore_existing=rescore,
        score_change_min_dlogit=min_dlogit,
        inline_score_timeout_sec=_inline_score_timeout_sec(config),
        inline_score_batch_size=_inline_score_batch_size(config),
        yb_bnl_batch_size=database.get("yb_bnl_batch_size", 8192),
        pool_size=discovery_batch_concurrency(settings) if pool_size is None else pool_size,
    )


if __name__ == "__main__":
    run("discovery_ingestor", DiscoveryIngestor, _database)
