"""Unit tests for Stage 7.3 strict control plane configuration loader."""

from __future__ import annotations

import copy
import json
from decimal import Decimal
from pathlib import Path

import pytest

from services.control_plane import (
    BUDGET_UNITS_PER_MINOR,
    CONFIG_SCHEMA_VERSION,
    ControlPlaneError,
    ControlPlaneSnapshot,
    RevisionDigest,
    load_control_plane_bytes,
    load_control_plane_document,
    load_control_plane_file,
)
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.pii import PIICategory, PIIProtectionMode


def _caps_doc() -> dict[str, bool]:
    return {
        "text_chat": True,
        "streaming": True,
        "function_tools": True,
        "streamed_tool_calls": True,
        "json_object_output": True,
        "json_schema_output": False,
        "token_usage_reporting": True,
        "streaming_usage_reporting": False,
    }


def _profile_doc() -> dict[str, object]:
    return {
        "input_inr_per_million_tokens": "10.00",
        "output_inr_per_million_tokens": "20.50",
        "latency_estimate_ms": "120",
        "quality_score": "85",
        "metadata_provenance": "synthetic-stage73-test",
    }


def _valid_doc() -> dict[str, object]:
    return {
        "schema_version": CONFIG_SCHEMA_VERSION,
        "version": "rev-1",
        "created_at_utc": "2026-12-27T08:00:00Z",
        "providers": [
            {
                "provider": "gemini",
                "model": "gemini-2.5-flash",
                "capabilities": _caps_doc(),
                "profile": _profile_doc(),
                "enabled": True,
                "accounting_eligible": True,
                "version": "p-v1",
            },
            {
                "provider": "groq",
                "model": "llama-3.3-70b",
                "capabilities": _caps_doc(),
                "profile": None,
                "enabled": False,
                "accounting_eligible": False,
                "version": "p-v1",
            },
        ],
        "teams": [
            {
                "team_id": "team-alpha",
                "name": "Alpha Team",
                "active": True,
                "version": "t-v1",
                "default_target": {"provider": "gemini", "model": "gemini-2.5-flash"},
                "routing_policy": {
                    "strategy": "cheapest",
                    "allowed_providers": ["gemini", "groq"],
                },
                "model_access": {
                    "allowed_providers": ["gemini", "groq"],
                    "allowed_models": [{"provider": "gemini", "model": "gemini-2.5-flash"}],
                    "denied_models": [{"provider": "groq", "model": "llama-3.3-70b"}],
                },
                "budget_policy": {
                    "rpm": 120,
                    "budget_inr": "500.25",
                    "version": "b-v1",
                    "accounting_required": True,
                },
                "guardrail_policy": {
                    "blocked_topics": ["fraud", "secrets"],
                    "source_version": 1,
                },
                "input_pii_policy": {
                    "mode": "MASK",
                    "categories": ["email", "phone"],
                    "source_version": 1,
                },
                "output_pii_policy": {
                    "mode": "REJECT",
                    "categories": ["payment_card", "aadhaar"],
                    "source_version": 1,
                },
                "streaming_requirement": {
                    "output_protection": "mandatory",
                    "authority": "policy-authority-v1",
                    "version": 1,
                    "pii_policy": {
                        "mode": "REJECT",
                        "categories": ["email"],
                        "source_version": 1,
                    },
                },
                "cache_permission": {
                    "enabled": False,
                    "version": "c-v1",
                },
                "prompt_binding": {
                    "prompt_id": "support-reply",
                    "version": "v1",
                    "owner_team_id": "team-alpha",
                },
            }
        ],
    }


def test_load_valid_document_and_file(tmp_path: Path) -> None:
    doc = _valid_doc()
    snap = load_control_plane_document(doc)
    assert isinstance(snap, ControlPlaneSnapshot)
    assert snap.version == "rev-1"
    assert len(snap.providers) == 2
    assert len(snap.teams) == 1

    team = snap.teams["team-alpha"]
    assert team.default_target == ResolvedTarget("gemini", "gemini-2.5-flash")
    assert team.routing_policy is not None and team.routing_policy.strategy == "cheapest"
    assert team.model_access is not None
    assert team.model_access.allows(ResolvedTarget("gemini", "gemini-2.5-flash")) is True
    assert team.model_access.allows(ResolvedTarget("groq", "llama-3.3-70b")) is False
    assert team.budget_policy is not None
    assert team.budget_policy.rpm == 120
    assert team.budget_policy.budget_minor_inr == 50_025
    assert team.budget_policy.initial_budget_units == 50_025 * BUDGET_UNITS_PER_MINOR
    assert team.guardrail_policy is not None
    assert team.guardrail_policy.blocked_topics == ("fraud", "secrets")
    assert team.input_pii_policy is not None
    assert team.input_pii_policy.mode is PIIProtectionMode.MASK
    assert team.input_pii_policy.categories == frozenset({PIICategory.EMAIL, PIICategory.PHONE})
    assert team.output_pii_policy is not None
    assert team.output_pii_policy.mode is PIIProtectionMode.REJECT
    assert team.streaming_requirement is not None
    assert team.streaming_requirement.output_protection == "mandatory"
    assert team.cache_permission is not None
    assert team.cache_permission.enabled is False
    assert team.prompt_binding is not None
    assert team.prompt_binding.owner_team_id == "team-alpha"

    provider = snap.providers[ResolvedTarget("gemini", "gemini-2.5-flash")]
    assert provider.profile is not None
    assert provider.profile.input_inr_per_million_tokens == Decimal("10.00")

    # Round-trip through file with matching external digest.
    doc["digest"] = snap.digest.value
    config_file = tmp_path / "control_plane.json"
    config_file.write_text(json.dumps(doc), encoding="utf-8")
    loaded = load_control_plane_file(config_file)
    assert loaded.digest == snap.digest


def test_rejects_unsupported_schema_version_and_bool_schema_version() -> None:
    for bad_ver in (0, 2, "1", True, None):
        doc = _valid_doc()
        doc["schema_version"] = bad_ver
        with pytest.raises(ControlPlaneError) as caught:
            load_control_plane_document(doc)
        assert caught.value.reason == "unsupported_schema_version"


def test_rejects_unknown_root_nested_and_credential_fields() -> None:
    doc = _valid_doc()
    doc["unexpected_root"] = "x"
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(doc)
    assert caught.value.reason == "unknown_configuration_field"

    nested = _valid_doc()
    nested["teams"][0]["routing_policy"]["extra"] = True  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(nested)
    assert caught.value.reason == "unknown_configuration_field"

    for key in ("api_key", "gemini_api_key", "secret", "password", "api_key_pepper"):
        cred_doc = _valid_doc()
        cred_doc[key] = "sk-SUPER-SECRET-SHOULD-NOT-LEAK"
        with pytest.raises(ControlPlaneError) as caught:
            load_control_plane_document(cred_doc)
        assert caught.value.reason == "invalid_credential_field"
        assert "SUPER-SECRET" not in str(caught.value)
        assert key not in str(caught.value)


def test_rejects_missing_required_and_invalid_types() -> None:
    missing = _valid_doc()
    del missing["version"]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(missing)
    assert caught.value.reason == "missing_required_field"

    missing_cap = _valid_doc()
    del missing_cap["providers"][0]["capabilities"]["streaming"]  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(missing_cap)
    assert caught.value.reason == "missing_required_field"

    bad_type = _valid_doc()
    bad_type["providers"] = "not-a-list"
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(bad_type)
    assert caught.value.reason == "invalid_configuration"


def test_rejects_duplicates_and_invalid_targets() -> None:
    dup_team = _valid_doc()
    dup_team["teams"].append(copy.deepcopy(dup_team["teams"][0]))  # type: ignore[attr-defined]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(dup_team)
    assert caught.value.reason == "duplicate_team"

    dup_provider = _valid_doc()
    dup_provider["providers"].append(copy.deepcopy(dup_provider["providers"][0]))  # type: ignore[attr-defined]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(dup_provider)
    assert caught.value.reason == "duplicate_provider_model"

    bad_target = _valid_doc()
    bad_target["teams"][0]["default_target"] = {"provider": "gemini", "model": "auto"}  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(bad_target)
    assert caught.value.reason == "invalid_team_config"

    missing_default = _valid_doc()
    missing_default["teams"][0]["default_target"] = {"provider": "gemini", "model": "missing"}  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(missing_default)
    assert caught.value.reason == "missing_default_target"


def test_strict_numeric_float_bool_and_underflow_rejection() -> None:
    # Raw JSON float monetary value
    float_budget = _valid_doc()
    float_budget["teams"][0]["budget_policy"]["budget_inr"] = 500.25  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(float_budget)
    assert caught.value.reason == "invalid_configuration"

    # Numeric underflow in raw JSON bytes (1e-999999 -> 0.0 float)
    raw = json.dumps(_valid_doc()).replace('"500.25"', "1e-999999").encode("utf-8")
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_bytes(raw)
    assert caught.value.reason == "invalid_configuration"

    # Bool-as-int in RPM & source_version & budget_minor_inr
    bool_rpm = _valid_doc()
    bool_rpm["teams"][0]["budget_policy"]["rpm"] = True  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(bool_rpm)
    assert caught.value.reason == "invalid_budget_policy"

    both_money = _valid_doc()
    both_money["teams"][0]["budget_policy"]["budget_minor_inr"] = 100  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(both_money)
    assert caught.value.reason == "invalid_budget_policy"

    minor_ok = _valid_doc()
    bp = minor_ok["teams"][0]["budget_policy"]  # type: ignore[index]
    del bp["budget_inr"]
    bp["budget_minor_inr"] = 0
    snap = load_control_plane_document(minor_ok)
    assert snap.teams["team-alpha"].budget_policy.budget_minor_inr == 0  # type: ignore[union-attr]

    # Float in profile pricing JSON rejected
    float_price = _valid_doc()
    float_price["providers"][0]["profile"]["input_inr_per_million_tokens"] = 10.0  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(float_price)
    assert caught.value.reason == "invalid_configuration"


def test_preserves_missing_optional_null_empty_and_zero_semantics() -> None:
    doc = {
        "schema_version": 1,
        "version": "minimal-v1",
        "providers": [
            {
                "provider": "gemini",
                "model": "gemini-2.5-flash",
                "capabilities": _caps_doc(),
            }
        ],
        "teams": [
            {
                "team_id": "team-min",
                "name": "Minimal",
                "active": False,
                "version": "t-v1",
            }
        ],
    }
    snap = load_control_plane_document(doc)
    team = snap.teams["team-min"]
    assert team.active is False
    assert team.default_target is None
    assert team.routing_policy is None
    assert team.model_access is None
    assert team.budget_policy is None
    assert team.guardrail_policy is None
    assert team.input_pii_policy is None
    assert team.output_pii_policy is None
    assert team.streaming_requirement is None
    assert team.cache_permission is None
    assert team.prompt_binding is None

    # Distinguish null (unrestricted) vs empty list (deny-all) in digest
    doc_null = copy.deepcopy(doc)
    doc_null["teams"][0]["model_access"] = {  # type: ignore[index]
        "allowed_providers": None,
        "allowed_models": None,
        "denied_models": [],
    }
    doc_empty = copy.deepcopy(doc)
    doc_empty["teams"][0]["model_access"] = {  # type: ignore[index]
        "allowed_providers": [],
        "allowed_models": [],
        "denied_models": [],
    }
    s_null = load_control_plane_document(doc_null)
    s_empty = load_control_plane_document(doc_empty)
    assert s_null.teams["team-min"].model_access.allowed_providers is None  # type: ignore[union-attr]
    assert s_empty.teams["team-min"].model_access.allowed_providers == frozenset()  # type: ignore[union-attr]
    assert s_null.digest != s_empty.digest


def test_cross_team_nested_policies_and_digest_mismatch_rejected() -> None:
    cross_prompt = _valid_doc()
    cross_prompt["teams"][0]["prompt_binding"]["owner_team_id"] = "team-other"  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(cross_prompt)
    assert caught.value.reason == "cross_team_policy"

    cross_budget = _valid_doc()
    cross_budget["teams"][0]["budget_policy"]["team_id"] = "team-other"  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(cross_budget)
    assert caught.value.reason == "cross_team_policy"

    cross_pii = _valid_doc()
    cross_pii["teams"][0]["input_pii_policy"]["team_id"] = "team-other"  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(cross_pii)
    assert caught.value.reason == "cross_team_policy"

    bad_digest = _valid_doc()
    bad_digest["digest"] = RevisionDigest("sha256:" + "0" * 64).value
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(bad_digest)
    assert caught.value.reason == "digest_mismatch"


def test_size_bounds_and_sanitized_failures(tmp_path: Path) -> None:
    raw = json.dumps(_valid_doc()).encode("utf-8")
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_bytes(raw, max_bytes=64)
    assert caught.value.reason == "configuration_too_large"

    secret = "sk-TOP-SECRET-PATH-MARKER"
    missing = tmp_path / f"{secret}.json"
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_file(missing)
    assert caught.value.reason == "invalid_json_file"
    assert secret not in str(caught.value)


# --- Independent review regressions (F-01 direct-document bounds & extra coverage) ---


def test_direct_document_rejects_cycles_excess_depth_nodes_and_bad_types() -> None:
    import subprocess
    import sys

    # Run cycle check in an isolated short-timeout subprocess so unguarded code cannot hang pytest.
    cycle_probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from services.control_plane import ControlPlaneError, load_control_plane_document;"
                "d={'schema_version':1,'version':'v1','providers':[],'teams':[]};"
                "d['self']=d;"
                "load_control_plane_document(d)"
            ),
        ],
        capture_output=True,
        text=True,
        timeout=3,
    )
    assert cycle_probe.returncode != 0
    assert "ControlPlaneError" in cycle_probe.stderr
    assert "Invalid control plane configuration." in cycle_probe.stderr

    # Excess nesting depth must be rejected with nesting_depth_exceeded (not unknown field).
    deep = {"schema_version": 1, "version": "v1", "providers": [], "teams": []}
    cur: dict[str, object] = deep
    for _ in range(40):
        nxt: dict[str, object] = {}
        cur["x"] = nxt
        cur = nxt
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(deep)
    assert caught.value.reason == "nesting_depth_exceeded"

    # Excess node count must be rejected with configuration_too_large.
    bloated = _valid_doc()
    bloated["extra"] = [0] * 20_000
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(bloated)
    assert caught.value.reason == "configuration_too_large"

    # Unsupported object value & non-string nested key rejected as invalid_configuration.
    bad_obj = _valid_doc()
    bad_obj["extra"] = object()
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(bad_obj)
    assert caught.value.reason == "invalid_configuration"

    # Shared non-cyclic dict (DAG) remains valid when within node/depth bounds.
    shared_caps = _caps_doc()
    dag = {
        "schema_version": 1,
        "version": "dag-v1",
        "providers": [
            {"provider": "gemini", "model": "m1", "capabilities": shared_caps},
            {"provider": "gemini", "model": "m2", "capabilities": shared_caps},
        ],
        "teams": [],
    }
    assert len(load_control_plane_document(dag).providers) == 2


def test_loader_monetary_equivalence_and_missing_budget_and_duplicate_pii() -> None:
    import decimal

    # Missing both budget_inr and budget_minor_inr rejected.
    no_money = _valid_doc()
    del no_money["teams"][0]["budget_policy"]["budget_inr"]  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(no_money)
    assert caught.value.reason == "invalid_budget_policy"

    # Equivalent INR representations produce identical digests even under low ambient precision.
    digests = set()
    with decimal.localcontext(decimal.Context(prec=2, rounding=decimal.ROUND_DOWN)):
        for rep in ("100", "100.0", "100.00", 100):
            d = _valid_doc()
            d["teams"][0]["budget_policy"]["budget_inr"] = rep  # type: ignore[index]
            digests.add(load_control_plane_document(d).digest)
        dm = _valid_doc()
        bp = dm["teams"][0]["budget_policy"]  # type: ignore[index]
        del bp["budget_inr"]
        bp["budget_minor_inr"] = 10_000
        digests.add(load_control_plane_document(dm).digest)
    assert len(digests) == 1

    # Duplicate PII category rejected.
    dup_pii = _valid_doc()
    dup_pii["teams"][0]["input_pii_policy"]["categories"] = ["email", "email"]  # type: ignore[index]
    with pytest.raises(ControlPlaneError) as caught:
        load_control_plane_document(dup_pii)
    assert caught.value.reason == "invalid_team_config"

    # Global prompt binding (owner_team_id omitted or null) accepted.
    global_prompt = _valid_doc()
    global_prompt["teams"][0]["prompt_binding"]["owner_team_id"] = None  # type: ignore[index]
    assert (
        load_control_plane_document(global_prompt).teams["team-alpha"].prompt_binding.owner_team_id
        is None
    )  # type: ignore[union-attr]
    omitted_owner = _valid_doc()
    del omitted_owner["teams"][0]["prompt_binding"]["owner_team_id"]  # type: ignore[index]
    assert (
        load_control_plane_document(omitted_owner).teams["team-alpha"].prompt_binding.owner_team_id
        is None
    )  # type: ignore[union-attr]
