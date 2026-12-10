from ..libs.config import _inline_score_batch_size, _inline_score_timeout_sec, _load_inline_scorers
from ..libs.worker import run
from .database import DiscoveryDatabase
from .service import DiscoveryIngestor


def _database(dsn, config):
    v1, v2, rescore, min_dlogit = _load_inline_scorers(config)
    database = config["discovery_ingestor"].get("database", {})
    return DiscoveryDatabase(
        dsn=dsn,
        inline_ranker=v1,
        mgl_v2_ranker=v2,
        rescore_existing=rescore,
        score_change_min_dlogit=min_dlogit,
        inline_score_timeout_sec=_inline_score_timeout_sec(config),
        inline_score_batch_size=_inline_score_batch_size(config),
        yb_bnl_batch_size=database.get("yb_bnl_batch_size", 8192),
    )


if __name__ == "__main__":
    run("discovery_ingestor", DiscoveryIngestor, _database)
