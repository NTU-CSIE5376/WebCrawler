"""Publish one shared stored URL ranking every six hours."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import time

from sqlalchemy import create_engine, text

from libs.config.loader import load_yaml
from libs.ipc.domain_ranking import PERIOD, SNAPSHOT, allowed_domains
from libs.ipc.jsonio import atomic_write_json

SCORE_QUERY = """
SELECT d.domain_id, d.domain, d.shard_id, d.domain_score
FROM generate_series(0,:last_shard) AS shards(id)
CROSS JOIN LATERAL (
    SELECT domain_id, domain, shard_id, domain_score
    FROM domain_state
    WHERE shard_id = shards.id AND domain_score = 0.95
      AND (crawl_paused_until IS NULL OR crawl_paused_until <= NOW())
    OFFSET 0
) d
"""


def rank_by_url_count(rows):
    eligible = [r for r in rows if r[1] == 0.95]
    return sorted(eligible, key=lambda row: (-row[2], row[3]))[:100]


def collect(engine, shards):
    def read(query, **params):
        with engine.connect() as conn:
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            conn.exec_driver_sql("SET LOCAL statement_timeout='420s'")
            return conn.execute(text(query), params).all()

    def count_domain(row):
        domain_id, name, shard, score = row
        table = f"url_state_current_{shard:03d}"
        count, = read(f"SELECT count(*) FROM {table} WHERE domain_id=:id",
                      id=domain_id)[0]
        return [name, score, count, domain_id]

    domains = read(SCORE_QUERY, last_shard=shards - 1)
    allowed = allowed_domains(row[1] for row in domains)
    domains = [row for row in domains if row[1] in allowed]
    with ThreadPoolExecutor(max_workers=3) as pool:
        return rank_by_url_count(pool.map(count_domain, domains))


def refresh(path, now, fetch):
    boundary = now - (now - 3600) % PERIOD
    history = path.parent / "history"
    cutoff = now - 48 * 3600
    for old in history.glob("*.json"):
        if old.stem.isdigit() and int(old.stem) <= cutoff:
            old.unlink(missing_ok=True)
    if path.exists():
        current = json.loads(path.read_text())
        if current["boundary"] <= cutoff:
            path.unlink(missing_ok=True)
        elif current.get("basis") == "url_count" and current["boundary"] < boundary:
            atomic_write_json(str(history / f"{current['boundary']}.json"), current)
        if current.get("basis") == "url_count" and current["boundary"] == boundary and len(allowed_domains(
                row[0] for row in current["ranking"])) == 100:
            return
    ranking = fetch()
    if len(ranking) != 100 or len({r[3] for r in ranking}) != 100:
        raise ValueError("Expected 100 distinct ranked domains")
    atomic_write_json(str(path), {"boundary": boundary, "basis": "url_count", "ranking": ranking})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    config = load_yaml(args.config)
    engine = create_engine(config["postgres"]["dsn"], pool_pre_ping=True)
    path = SNAPSHOT
    while True:
        try:
            refresh(path, int(time.time()), lambda: collect(engine, int(config["offerer"]["total_shards"])))
            if args.once:
                return
        except Exception:
            if args.once:
                raise
            logging.exception("Domain ranking failed, retaining the previous snapshot")
        time.sleep(300)


if __name__ == "__main__":
    main()
