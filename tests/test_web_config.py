from __future__ import annotations

import tomllib
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.core.config import (
    PydanticConfig,
    RateLimitConfig,
    TomlConfigSettingsSource,
    WebFallbackConfig,
)


def test_web_fallback_defaults_are_bounded_and_serialized_in_examples():
    settings = WebFallbackConfig()
    assert settings.browser_profile == "data/web-fallback-profile"
    assert settings.web_parent_batch_enabled is False
    assert settings.force_exhaustion_custom_plan is False
    assert settings.use_ip_only_index_guard is False
    assert settings.max_pages == 1
    assert settings.max_expansions == 10
    assert settings.timeout_seconds == 90.0
    assert settings.rps == 0.2

    root = Path(__file__).resolve().parents[1]
    for name in ("config.example.toml", "config.docker.example.toml"):
        with (root / name).open("rb") as stream:
            sample = tomllib.load(stream)
        assert sample["web_fallback"] == {
            "browser_profile": "data/web-fallback-profile",
            "web_parent_batch_enabled": False,
            "force_exhaustion_custom_plan": False,
            "use_ip_only_index_guard": False,
            "max_pages": 1,
            "max_expansions": 10,
            "timeout_seconds": 90.0,
            "rps": 0.2,
        }
    env_example = (root / ".env.example").read_text(encoding="utf-8")
    assert "WEB_FALLBACK__FORCE_EXHAUSTION_CUSTOM_PLAN=false" in env_example
    assert "WEB_FALLBACK__USE_IP_ONLY_INDEX_GUARD=false" in env_example


def test_web_lease_environment_flags_override_toml(monkeypatch):
    monkeypatch.setenv("WEB_FALLBACK__FORCE_EXHAUSTION_CUSTOM_PLAN", "true")
    monkeypatch.setenv("WEB_FALLBACK__USE_IP_ONLY_INDEX_GUARD", "true")
    monkeypatch.setattr(
        TomlConfigSettingsSource,
        "__call__",
        lambda _source: {
            "web_fallback": {
                "force_exhaustion_custom_plan": False,
                "use_ip_only_index_guard": False,
            }
        },
    )

    settings = PydanticConfig().web_fallback

    assert settings.force_exhaustion_custom_plan is True
    assert settings.use_ip_only_index_guard is True


def test_api_rate_limit_defaults_are_half_rps_with_five_second_cooldown():
    settings = RateLimitConfig()

    assert settings.global_rps == 0.5
    assert settings.cooldown_seconds_429 == 5.0

    root = Path(__file__).resolve().parents[1]
    for name in ("config.example.toml", "config.docker.example.toml"):
        with (root / name).open("rb") as stream:
            sample = tomllib.load(stream)
        assert sample["rate_limit"]["cooldown_seconds_429"] == 5.0


def test_web_fallback_config_keeps_explicit_lower_search_limits():
    settings = WebFallbackConfig(max_expansions=1, timeout_seconds=30.0)

    assert settings.max_expansions == 1
    assert settings.timeout_seconds == 30.0


@pytest.mark.parametrize(
    ("max_pages", "max_expansions"),
    [(2, 2), (10, 10)],
)
def test_web_fallback_config_accepts_bounded_pagination(max_pages, max_expansions):
    settings = WebFallbackConfig(max_pages=max_pages, max_expansions=max_expansions)

    assert settings.max_pages == max_pages
    assert settings.max_expansions == max_expansions


@pytest.mark.parametrize(
    "values",
    [
        {"max_pages": 0},
        {"max_expansions": -1},
        {"max_pages": 11},
        {"max_expansions": 11},
        {"timeout_seconds": 0},
        {"timeout_seconds": 121},
        {"ip_location_min_date": "2022/04/28"},
        {"ip_location_min_date": "invalid-date"},
    ],
)
def test_web_fallback_config_rejects_out_of_bounds_settings(values):
    with pytest.raises(ValidationError):
        WebFallbackConfig(**values)


def test_web_fallback_ip_location_min_date_defaults_and_normalization():
    default_cfg = WebFallbackConfig()
    assert default_cfg.ip_location_min_date == "2022-04-28"
    assert default_cfg.ip_location_min_time is not None
    assert default_cfg.ip_location_min_time.year == 2022
    assert default_cfg.ip_location_min_time.month == 4
    assert default_cfg.ip_location_min_time.day == 28

    for disabled in ("none", "OFF", "  ", None):
        cfg = WebFallbackConfig(ip_location_min_date=disabled)
        assert cfg.ip_location_min_date is None
        assert cfg.ip_location_min_time is None


def test_web_fallback_cache_blocking_and_priority_defaults_and_bounds():
    default_cfg = WebFallbackConfig()
    assert default_cfg.parent_snapshot_ttl_seconds == 30.0
    assert default_cfg.parent_snapshot_max_targets == 8
    assert default_cfg.block_nonessential_resources is False
    assert default_cfg.prioritize_comments is False
    assert default_cfg.browser_recycle_max_pages == 1000
    assert default_cfg.browser_recycle_max_seconds == 7200.0

    custom = WebFallbackConfig(
        rps=0.4,
        parent_snapshot_ttl_seconds=300.0,
        parent_snapshot_max_targets=200,
        block_nonessential_resources=True,
        prioritize_comments=True,
        browser_recycle_max_pages=0,
        browser_recycle_max_seconds=3600.0,
    )
    assert custom.rps == 0.4
    assert custom.parent_snapshot_ttl_seconds == 300.0
    assert custom.parent_snapshot_max_targets == 200
    assert custom.block_nonessential_resources is True
    assert custom.prioritize_comments is True
    assert custom.browser_recycle_max_pages == 0
    assert custom.browser_recycle_max_seconds == 3600.0

    for invalid in (
        {"parent_snapshot_ttl_seconds": 0},
        {"parent_snapshot_max_targets": 0},
        {"parent_snapshot_max_targets": 501},
        {"browser_recycle_max_pages": -1},
        {"browser_recycle_max_pages": 100001},
        {"browser_recycle_max_seconds": -1.0},
        {"browser_recycle_max_seconds": 86401.0},
    ):
        with pytest.raises(ValidationError):
            WebFallbackConfig(**invalid)
