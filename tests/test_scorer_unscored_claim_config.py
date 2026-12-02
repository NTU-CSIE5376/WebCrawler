"""unscored_single_pass_claim: optional config key, env override, startup log."""
import logging

import pytest

from containers.scheduler_control.scorer import main

ENV = "GOLDEN_DISCOVERY_RANKER_V1_UNSCORED_SINGLE_PASS_CLAIM"
PROD_UNSCORED_ONLY = {"domain_priority_steering_enabled": True, "rescore_ttl_days": 0, "min_age_days": 0}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in (ENV, "GOLDEN_DISCOVERY_RANKER_V1_RESCORE_TTL_DAYS", "GOLDEN_DISCOVERY_RANKER_V1_RESCORE_BEFORE",
                 "GOLDEN_DISCOVERY_RANKER_V1_DOMAIN_PRIORITY_STEERING_ENABLED"):
        monkeypatch.delenv(name, raising=False)


def test_missing_key_defaults_to_on():
    # A prod yaml that predates the key must still get the fix.
    cfg = main.build_config(dict(PROD_UNSCORED_ONLY), 16, 0)
    assert cfg.unscored_single_pass_claim is True
    assert main.unscored_single_pass_claim_state(cfg) == (True, "unscored_only")


def test_empty_section_still_loads():
    cfg = main.build_config({}, 1, 0)
    assert cfg.unscored_single_pass_claim is True
    # Defaults: steering off, TTL 5 -> the single pass is not used.
    assert main.unscored_single_pass_claim_state(cfg) == (False, "steering_disabled")


@pytest.mark.parametrize("value", ["false", "0", "no"])
def test_env_kill_switch_overrides_yaml(monkeypatch, value):
    monkeypatch.setenv(ENV, value)
    cfg = main.build_config({**PROD_UNSCORED_ONLY, "unscored_single_pass_claim": True}, 16, 0)
    assert cfg.unscored_single_pass_claim is False
    assert main.unscored_single_pass_claim_state(cfg) == (False, "config")


def test_yaml_can_turn_it_off():
    cfg = main.build_config({**PROD_UNSCORED_ONLY, "unscored_single_pass_claim": False}, 16, 0)
    assert main.unscored_single_pass_claim_state(cfg) == (False, "config")


@pytest.mark.parametrize("extra,reason", [
    ({"rescore_ttl_days": 5}, "mode_ttl"),
    ({"rescore_before": "2026-12-01T06:54:00+00:00"}, "mode_before"),
    ({"domain_priority_steering_enabled": False}, "steering_disabled"),
])
def test_other_modes_report_why_it_is_off(extra, reason):
    cfg = main.build_config({**PROD_UNSCORED_ONLY, **extra}, 16, 0)
    assert main.unscored_single_pass_claim_state(cfg) == (False, reason)


def test_startup_log_names_the_state(caplog):
    with caplog.at_level(logging.INFO):
        main.log_unscored_single_pass_claim(main.build_config(dict(PROD_UNSCORED_ONLY), 16, 3))
        main.log_unscored_single_pass_claim(main.build_config({**PROD_UNSCORED_ONLY, "rescore_ttl_days": 5}, 16, 3))
    events = [(r.event, r.reason, r.worker_id) for r in caplog.records if "unscored_single_pass_claim" in r.event]
    assert events == [
        ("golden_discovery_ranker_v1.unscored_single_pass_claim.enabled", "unscored_only", 3),
        ("golden_discovery_ranker_v1.unscored_single_pass_claim.disabled", "mode_ttl", 3),
    ]
