"""Trusted operator routing configuration parsing, without provider I/O."""

import json
from decimal import Decimal

import pytest

from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.routing.configuration import (
    RoutingConfigurationError,
    load_routing_configuration,
)


def document():
    return {
        "evaluation_policy": {
            "strategy": "cheapest",
            "allowed_providers": ["gemini", "groq"],
        },
        "team_policies": {},
        "profiles": [
            {
                "provider": "gemini",
                "model": "gemini-model",
                "input_inr_per_million_tokens": "0.000000000000000001",
                "output_inr_per_million_tokens": "0",
                "latency_estimate_ms": "12.5",
                "quality_score": "80",
                "metadata_provenance": "synthetic-test",
            }
        ],
    }


def test_operator_file_preserves_exact_decimal_and_explicit_allowlist(tmp_path):
    path = tmp_path / "routing.json"
    path.write_text(json.dumps(document()), encoding="utf-8")
    teams, profiles, evaluation = load_routing_configuration(str(path), enable_eval_hooks=True)
    assert teams == {}
    assert evaluation.allowed_providers == frozenset({"gemini", "groq"})
    assert profiles[
        ResolvedTarget("gemini", "gemini-model")
    ].input_inr_per_million_tokens == Decimal("0.000000000000000001")


@pytest.mark.parametrize(
    "change",
    [
        lambda value: value["evaluation_policy"].update(allowed_providers=[]),
        lambda value: value["evaluation_policy"].update(allowed_providers=["gemini", "gemini"]),
        lambda value: value["evaluation_policy"].pop("allowed_providers"),
        lambda value: value["profiles"][0].update(input_inr_per_million_tokens=1.5),
        lambda value: value["profiles"][0].update(input_inr_per_million_tokens="1000000001"),
        lambda value: value["profiles"][0].update(quality_score="101"),
        lambda value: value["profiles"].append(value["profiles"][0]),
        lambda value: value.update(unexpected="synthetic-sensitive-marker"),
    ],
)
def test_invalid_operator_file_fails_with_fixed_diagnostic(tmp_path, change):
    value = document()
    change(value)
    path = tmp_path / "routing.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    if value["evaluation_policy"].get("allowed_providers") == []:
        # Empty means explicit denial, so it is valid rather than unrestricted.
        assert (
            load_routing_configuration(str(path), enable_eval_hooks=True)[2].allowed_providers
            == frozenset()
        )
        return
    with pytest.raises(RoutingConfigurationError) as caught:
        load_routing_configuration(str(path), enable_eval_hooks=True)
    assert str(caught.value) == "Invalid trusted routing configuration."
    assert "synthetic-sensitive-marker" not in str(caught.value)


@pytest.mark.parametrize(
    "raw",
    [
        '{"evaluation_policy":null,"evaluation_policy":null,"team_policies":{},"profiles":[]}',
        '{"evaluation_policy":null,"team_policies":{},"profiles":[],"extra":NaN}',
        "\ufeff" + json.dumps(document()),
        "x" * 65537,
    ],
    ids=["duplicate", "nonfinite-number", "bom", "oversized"],
)
def test_duplicate_bom_oversized_and_non_json_config_fail_safely(tmp_path, raw):
    path = tmp_path / "routing.json"
    path.write_text(raw, encoding="utf-8")
    with pytest.raises(
        RoutingConfigurationError, match="^Invalid trusted routing configuration\\.$"
    ):
        load_routing_configuration(str(path), enable_eval_hooks=True)


def test_enabled_evaluation_requires_policy_and_disabled_mode_rejects_it(tmp_path):
    path = tmp_path / "routing.json"
    value = document()
    value["evaluation_policy"] = None
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(RoutingConfigurationError):
        load_routing_configuration(str(path), enable_eval_hooks=True)
    assert load_routing_configuration(str(path), enable_eval_hooks=False)[2] is None
    value["evaluation_policy"] = document()["evaluation_policy"]
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(RoutingConfigurationError):
        load_routing_configuration(str(path), enable_eval_hooks=False)
