"""Validated six-hour ranking shared by the offerers and the crawler API."""
import json
from pathlib import Path
import time

from libs.config.loader import load_yaml
from libs.urls import normalize_hostname

SITE_POLICIES = Path(__file__).resolve().parents[2] / "containers/crawler/config/site_policies.yml"

SNAPSHOT = Path("/data/ipc/domain-ranking/current.json")
PERIOD = 6 * 3600
RESERVATIONS = ((1, 20, 20), (21, 100, 30))


def _domain(name):
    # Policy keys and stored domain names are already validated by their producers.
    return name.lower().removesuffix(".") if name.isascii() else normalize_hostname(name)


def allowed_domains(names):
    """A host-specific override does not apply to an entire registered domain."""
    config = load_yaml(str(SITE_POLICIES))
    default = config.get("default", {}).get("allow", True)
    rules = {_domain(k): v.get("allow", default)
             for k, v in config.get("domains", {}).items()}
    return {name for name in names if rules.get(_domain(name), default) is True}


def read_ranking():
    snapshot = json.loads(SNAPSHOT.read_text())
    if snapshot.get("basis") != "url_count":
        raise ValueError("Expected total URL counts")
    boundary, rows = snapshot["boundary"], snapshot["ranking"]
    if not 0 <= time.time() - boundary < PERIOD + 3600:
        raise ValueError("Expired or future domain ranking")
    if len(rows) != 100 or len({row[3] for row in rows}) != 100:
        raise ValueError("Expected 100 distinct domains")
    for name, score, url_count, domain_id in rows:
        if (not isinstance(name, str) or score != .95 or type(domain_id) is not int
                or type(url_count) is not int or url_count < 0):
            raise ValueError("Invalid domain ranking")
    if rows != sorted(rows, key=lambda row: (-row[2], row[3])):
        raise ValueError("Invalid stored URL order")
    allowed = allowed_domains(row[0] for row in rows)
    return boundary, [row for row in rows if row[0] in allowed]
