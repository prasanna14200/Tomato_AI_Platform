"""Unit tests for Stage 7.2 isolated control plane configuration contracts."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from services.control_plane import (
    BUDGET_UNITS_PER_MINOR,
    BudgetPolicySpec,
    ControlPlaneError,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    ProviderModelRecord,
    RevisionDigest,
    TeamConfigRecord,
    canonical_decimal_string,
    parse_inr_to_minor,
    parse_strict_json_bytes,
    parse_strict_json_file,
    validate_snapshot,
)
from services.gateway.accounting.rate_limit import RatePolicy
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import CachePermissionPolicy
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.pii import PIICategory, PIIProtectionMode, PIIProtectionPolicy
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.guardrails.streaming_compatibility import StreamingProtectionRequirement
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.models import ModelProfile, RoutingPolicy

GEMINI_TARGET = ResolvedTarget("gemini", "gemini-2.5-flash")
GROQ_TARGET = ResolvedTarget("groq", "llama-3.3-70b")
DISABLED_TARGET = ResolvedTarget("groq", "llama-legacy")


def _caps(**overrides: bool) -> ModelCapabilities:
    defaults = {
        "text_chat": True,
        "streaming": True,
        "function_tools": True,
        "streamed_tool_calls": True,
        "json_object_output": True,
        "json_schema_output": False,
        "token_usage_reporting": True,
        "streaming_usage_reporting": False,
    }
    defaults.update(overrides)
    return ModelCapabilities(**defaults)


def _profile(
    target: ResolvedTarget = GEMINI_TARGET,
    *,
    input_price: Decimal | None = Decimal("10.00"),
    output_price: Decimal | None = Decimal("20.00"),
    provenance: str | None = "synthetic-unit-test",
) -> ModelProfile:
    return ModelProfile(
        target=target,
        input_inr_per_million_tokens=input_price,
        output_inr_per_million_tokens=output_price,
        latency_estimate_ms=Decimal("100"),
        quality_score=Decimal("85"),
        metadata_provenance=provenance,
    )


def _provider_record(
    target: ResolvedTarget = GEMINI_TARGET,
    *,
    enabled: bool = True,
    accounting_eligible: bool = True,
    profile: ModelProfile | None = None,
    use_default_profile: bool = True,
    version: str = "v1",
) -> ProviderModelRecord:
    resolved_profile = (
        profile if profile is not None else (_profile(target) if use_default_profile else None)
    )
    return ProviderModelRecord(
        target=target,
        capabilities=_caps(),
        profile=resolved_profile,
        enabled=enabled,
        accounting_eligible=accounting_eligible,
        version=version,
    )


def _team_record(
    team_id: str = "team-alpha",
    *,
    name: str = "Alpha Team",
    active: bool = True,
    version: str = "v1",
    default_target: ResolvedTarget | None = GEMINI_TARGET,
    routing_policy: RoutingPolicy | None = None,
    model_access: ModelAccessPolicy | None = None,
    budget_policy: BudgetPolicySpec | None = None,
    guardrail_policy: GuardrailPolicySnapshot | None = None,
    input_pii_policy: PIIProtectionPolicy | None = None,
    output_pii_policy: PIIProtectionPolicy | None = None,
    streaming_requirement: StreamingProtectionRequirement | None = None,
    cache_permission: CachePermissionPolicy | None = None,
    prompt_binding: PromptBinding | None = None,
) -> TeamConfigRecord:
    return TeamConfigRecord(
        team_id=team_id,
        name=name,
        active=active,
        version=version,
        default_target=default_target,
        routing_policy=routing_policy,
        model_access=model_access,
        budget_policy=budget_policy,
        guardrail_policy=guardrail_policy,
        input_pii_policy=input_pii_policy,
        output_pii_policy=output_pii_policy,
        streaming_requirement=streaming_requirement,
        cache_permission=cache_permission,
        prompt_binding=prompt_binding,
    )


def _pii_policy(
    team_id: str = "team-alpha",
    *,
    mode: PIIProtectionMode = PIIProtectionMode.MASK,
    categories: tuple[PIICategory, ...] = (PIICategory.EMAIL, PIICategory.PHONE),
) -> PIIProtectionPolicy:
    return PIIProtectionPolicy.create(team_id=team_id, mode=mode, categories=categories)


def _full_team(team_id: str = "team-alpha") -> TeamConfigRecord:
    out_pii = _pii_policy(team_id, mode=PIIProtectionMode.REJECT)
    return _team_record(
        team_id=team_id,
        routing_policy=RoutingPolicy("cheapest", frozenset({"gemini", "groq"})),
        model_access=ModelAccessPolicy(
            allowed_providers=frozenset({"gemini", "groq"}),
            allowed_models=frozenset({GEMINI_TARGET, GROQ_TARGET}),
            denied_models=frozenset(),
        ),
        budget_policy=BudgetPolicySpec.from_inr(
            team_id=team_id,
            rpm=120,
            budget_inr="500.25",
            version="v1",
            accounting_required=True,
        ),
        guardrail_policy=GuardrailPolicySnapshot.create(
            team_id=team_id,
            source_version=1,
            blocked_topics=("fraud", "secrets"),
        ),
        input_pii_policy=_pii_policy(team_id, mode=PIIProtectionMode.MASK),
        output_pii_policy=out_pii,
        streaming_requirement=StreamingProtectionRequirement(
            team_id=team_id,
            output_protection="mandatory",
            authority="policy-authority-v1",
            version=1,
            pii_policy=out_pii,
        ),
        cache_permission=CachePermissionPolicy(team_id=team_id, enabled=False, version="v1"),
        prompt_binding=PromptBinding(
            identity=PromptIdentity("support-reply", "v1"),
            owner_team_id=team_id,
        ),
    )


# --- ModelAccessPolicy (Scenarios 1-10) ---


def test_model_access_valid_and_unrestricted() -> None:
    policy = ModelAccessPolicy()
    assert policy.allowed_providers is None
    assert policy.allowed_models is None
    assert policy.denied_models == frozenset()
    assert policy.allows(GEMINI_TARGET) is True
    assert policy.allows(GROQ_TARGET) is True


def test_model_access_empty_allowlist_denies_all() -> None:
    empty_providers = ModelAccessPolicy(allowed_providers=frozenset())
    assert empty_providers.allows(GEMINI_TARGET) is False
    empty_models = ModelAccessPolicy(allowed_models=frozenset())
    assert empty_models.allows(GEMINI_TARGET) is False


def test_model_access_provider_and_model_restrictions() -> None:
    provider_only = ModelAccessPolicy(allowed_providers=frozenset({"gemini"}))
    assert provider_only.allows(GEMINI_TARGET) is True
    assert provider_only.allows(GROQ_TARGET) is False

    model_only = ModelAccessPolicy(allowed_models=frozenset({GROQ_TARGET}))
    assert model_only.allows(GROQ_TARGET) is True
    assert model_only.allows(GEMINI_TARGET) is False


def test_model_access_deny_precedence_and_combined_composition() -> None:
    policy = ModelAccessPolicy(
        allowed_providers=frozenset({"gemini", "groq"}),
        allowed_models=frozenset({GEMINI_TARGET, GROQ_TARGET}),
        denied_models=frozenset({GROQ_TARGET}),
    )
    assert policy.allows(GEMINI_TARGET) is True
    assert policy.allows(GROQ_TARGET) is False
    assert policy.allows(DISABLED_TARGET) is False


@pytest.mark.parametrize(
    "kwargs",
    [
        {"allowed_providers": "gemini"},
        {"allowed_providers": b"gemini"},
        {"allowed_providers": ["INVALID"]},
        {"allowed_providers": {"gemini": True}},
        {"allowed_models": [ResolvedTarget("UPPER", "model")]},
        {"allowed_models": ["gemini/model"]},
        {"denied_models": None},
        {"denied_models": [object()]},
    ],
)
def test_model_access_rejects_invalid_inputs(kwargs: dict[str, object]) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ModelAccessPolicy(**kwargs)  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_access_policy"


def test_model_access_rejects_invalid_target_on_allows() -> None:
    policy = ModelAccessPolicy()
    with pytest.raises(ControlPlaneError) as caught:
        policy.allows(ResolvedTarget("UPPER", "model"))
    assert caught.value.reason == "invalid_access_policy"


def test_model_access_immutability_and_caller_mutation_isolation() -> None:
    providers = {"gemini"}
    models = [GEMINI_TARGET]
    denied = {GROQ_TARGET}
    policy = ModelAccessPolicy(
        allowed_providers=providers,
        allowed_models=models,
        denied_models=denied,
    )
    providers.add("groq")
    models.append(GROQ_TARGET)
    denied.clear()

    assert policy.allowed_providers == frozenset({"gemini"})
    assert policy.allowed_models == frozenset({GEMINI_TARGET})
    assert policy.denied_models == frozenset({GROQ_TARGET})
    assert isinstance(policy.allowed_providers, frozenset)
    assert isinstance(policy.allowed_models, frozenset)
    assert isinstance(policy.denied_models, frozenset)
    with pytest.raises(dataclasses.FrozenInstanceError):
        policy.allowed_providers = None  # type: ignore[misc]


# --- BudgetPolicySpec (Scenarios 11-17) ---


def test_budget_policy_valid_and_exact_units() -> None:
    spec = BudgetPolicySpec.from_inr(
        team_id="team-alpha",
        rpm=60,
        budget_inr="125.50",
        version="budget-v1",
        accounting_required=True,
    )
    assert spec.rpm == 60
    assert spec.rate_policy == RatePolicy(60)
    assert spec.budget_minor_inr == 12_550
    assert spec.initial_budget_units == 12_550 * BUDGET_UNITS_PER_MINOR
    assert spec.accounting_required is True

    zero_spec = BudgetPolicySpec.from_inr(
        team_id="team-alpha",
        rpm=1,
        budget_inr=0,
        version="budget-v0",
    )
    assert zero_spec.budget_minor_inr == 0
    assert zero_spec.initial_budget_units == 0


@pytest.mark.parametrize("bad_rpm", [0, -1, 10_001, True, False, "60", 60.0])
def test_budget_policy_rejects_invalid_rpm(bad_rpm: object) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        BudgetPolicySpec.from_inr(
            team_id="team-alpha",
            rpm=bad_rpm,  # type: ignore[arg-type]
            budget_inr="10.00",
            version="v1",
        )
    assert caught.value.reason == "invalid_budget_policy"


@pytest.mark.parametrize(
    "bad_budget",
    [
        True,
        False,
        -1,
        "-0.00",
        "-10.00",
        "10.001",
        "1000000.01",
        10.5,
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("-0.00"),
        Decimal("1.234"),
    ],
)
def test_budget_policy_rejects_invalid_monetary_values(bad_budget: object) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        parse_inr_to_minor(bad_budget)  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_budget_policy"


def test_budget_policy_rejects_bool_minor_and_invalid_version() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        BudgetPolicySpec(
            team_id="team-alpha",
            rate_policy=RatePolicy(10),
            budget_minor_inr=True,  # type: ignore[arg-type]
            version="v1",
        )
    assert caught.value.reason == "invalid_budget_policy"

    with pytest.raises(ControlPlaneError) as caught:
        BudgetPolicySpec(
            team_id="team-alpha",
            rate_policy=RatePolicy(10),
            budget_minor_inr=100,
            version="bad version!",
        )
    assert caught.value.reason == "invalid_budget_policy"

    with pytest.raises(ControlPlaneError) as caught:
        BudgetPolicySpec(
            team_id="team-alpha",
            rate_policy=RatePolicy(10),
            budget_minor_inr=100,
            version="v1",
            accounting_required=1,  # type: ignore[arg-type]
        )
    assert caught.value.reason == "invalid_budget_policy"


# --- TeamConfigRecord (Scenarios 18-22) ---


def test_team_config_valid_and_missing_optional_policies_stay_none() -> None:
    minimal = _team_record(team_id="team-min", default_target=None)
    assert minimal.routing_policy is None
    assert minimal.model_access is None
    assert minimal.budget_policy is None
    assert minimal.guardrail_policy is None
    assert minimal.input_pii_policy is None
    assert minimal.output_pii_policy is None
    assert minimal.streaming_requirement is None
    assert minimal.cache_permission is None
    assert minimal.prompt_binding is None

    full = _full_team()
    assert full.cache_permission is not None
    assert full.cache_permission.enabled is False


@pytest.mark.parametrize("bad_team_id", ["", "bad team", "../evil", "a" * 65, 123])
def test_team_config_rejects_invalid_team_id(bad_team_id: object) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        _team_record(team_id=bad_team_id)  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_team_config"


@pytest.mark.parametrize(
    "override",
    [
        lambda: {
            "budget_policy": BudgetPolicySpec.from_inr(
                team_id="team-other", rpm=10, budget_inr="1", version="v1"
            )
        },
        lambda: {
            "guardrail_policy": GuardrailPolicySnapshot.create(
                team_id="team-other", source_version=1, blocked_topics=("x",)
            )
        },
        lambda: {"input_pii_policy": _pii_policy("team-other")},
        lambda: {"output_pii_policy": _pii_policy("team-other")},
        lambda: {
            "streaming_requirement": StreamingProtectionRequirement(
                team_id="team-other",
                output_protection="not_required",
                authority="auth-v1",
                version=1,
                pii_policy=None,
            )
        },
        lambda: {
            "cache_permission": CachePermissionPolicy(
                team_id="team-other", enabled=True, version="v1"
            )
        },
        lambda: {
            "prompt_binding": PromptBinding(
                identity=PromptIdentity("p1", "v1"),
                owner_team_id="team-other",
            )
        },
    ],
)
def test_team_config_rejects_cross_team_nested_policies(override) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        _team_record(team_id="team-alpha", **override())
    assert caught.value.reason == "cross_team_policy"


# --- ProviderModelRecord (Scenarios 23-27) ---


def test_provider_model_valid_and_disabled() -> None:
    active = _provider_record(GEMINI_TARGET, enabled=True, accounting_eligible=True)
    assert active.enabled is True
    assert active.accounting_eligible is True

    disabled = _provider_record(
        DISABLED_TARGET,
        enabled=False,
        accounting_eligible=False,
        use_default_profile=False,
    )
    assert disabled.enabled is False
    assert disabled.profile is None


def test_provider_model_rejects_invalid_capabilities() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(target=GEMINI_TARGET, capabilities="invalid")  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_provider_model"

    bad_caps = _caps()
    object.__setattr__(bad_caps, "streaming", 1)  # type: ignore[misc]
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(target=GEMINI_TARGET, capabilities=bad_caps)
    assert caught.value.reason == "invalid_provider_model"


def test_provider_model_rejects_profile_target_mismatch() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(
            target=GEMINI_TARGET,
            capabilities=_caps(),
            profile=_profile(GROQ_TARGET),
        )
    assert caught.value.reason == "target_mismatch"


def test_provider_model_rejects_ineligible_accounting_pricing() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(
            target=GEMINI_TARGET,
            capabilities=_caps(),
            profile=None,
            accounting_eligible=True,
        )
    assert caught.value.reason == "invalid_accounting_configuration"

    unpriced = ModelProfile(target=GEMINI_TARGET)
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(
            target=GEMINI_TARGET,
            capabilities=_caps(),
            profile=unpriced,
            accounting_eligible=True,
        )
    assert caught.value.reason == "invalid_accounting_configuration"

    overpriced = _profile(
        GEMINI_TARGET,
        input_price=Decimal("1000000001"),
        output_price=Decimal("1"),
    )
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(
            target=GEMINI_TARGET,
            capabilities=_caps(),
            profile=overpriced,
            accounting_eligible=True,
        )
    assert caught.value.reason == "invalid_accounting_configuration"


# --- ControlPlaneSnapshot, cross-domain validation, digest (Scenarios 28-42) ---


def test_snapshot_valid_immutable_and_cross_domain_checks() -> None:
    p_gemini = _provider_record(GEMINI_TARGET)
    p_groq = _provider_record(GROQ_TARGET)
    team_a = _full_team("team-alpha")
    teams_input = {"team-alpha": team_a}
    providers_input = {GEMINI_TARGET: p_gemini, GROQ_TARGET: p_groq}

    snapshot = ControlPlaneSnapshot(
        version="rev-1",
        teams=teams_input,
        providers=providers_input,
    )
    teams_input.clear()
    providers_input.clear()

    assert set(snapshot.teams) == {"team-alpha"}
    assert set(snapshot.providers) == {GEMINI_TARGET, GROQ_TARGET}
    with pytest.raises(TypeError):
        snapshot.teams["team-evil"] = team_a  # type: ignore[index]
    with pytest.raises(TypeError):
        snapshot.providers[DISABLED_TARGET] = p_groq  # type: ignore[index]
    validate_snapshot(snapshot)


def test_snapshot_rejects_duplicate_team_and_provider_records() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[
                _team_record("team-alpha", default_target=None),
                _team_record("team-alpha", default_target=None),
            ],
            providers=[_provider_record(GEMINI_TARGET)],
        )
    assert caught.value.reason == "duplicate_team"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[],
            providers=[_provider_record(GEMINI_TARGET), _provider_record(GEMINI_TARGET)],
        )
    assert caught.value.reason == "duplicate_provider_model"


def test_snapshot_rejects_mapping_key_mismatch() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot(
            version="rev-1",
            teams={"team-wrong": _team_record("team-alpha", default_target=None)},
            providers={},
        )
    assert caught.value.reason == "mapping_key_mismatch"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot(
            version="rev-1",
            teams={},
            providers={GROQ_TARGET: _provider_record(GEMINI_TARGET)},
        )
    assert caught.value.reason == "mapping_key_mismatch"


def test_snapshot_default_target_and_accounting_validation() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[_team_record(default_target=GEMINI_TARGET)],
            providers=[],
        )
    assert caught.value.reason == "missing_default_target"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[_team_record(default_target=GEMINI_TARGET)],
            providers=[_provider_record(GEMINI_TARGET, enabled=False)],
        )
    assert caught.value.reason == "disabled_default_target"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[
                _team_record(
                    default_target=GEMINI_TARGET,
                    model_access=ModelAccessPolicy(denied_models=frozenset({GEMINI_TARGET})),
                )
            ],
            providers=[_provider_record(GEMINI_TARGET)],
        )
    assert caught.value.reason == "disallowed_default_target"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[
                _team_record(
                    default_target=GEMINI_TARGET,
                    budget_policy=BudgetPolicySpec.from_inr(
                        team_id="team-alpha",
                        rpm=10,
                        budget_inr="10",
                        version="v1",
                        accounting_required=True,
                    ),
                )
            ],
            providers=[_provider_record(GEMINI_TARGET, accounting_eligible=False)],
        )
    assert caught.value.reason == "invalid_accounting_configuration"


def test_snapshot_inconsistent_access_and_valid_deny_all() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[
                _team_record(
                    default_target=None,
                    routing_policy=RoutingPolicy("cheapest", frozenset({"groq"})),
                    model_access=ModelAccessPolicy(allowed_providers=frozenset({"gemini"})),
                )
            ],
            providers=[_provider_record(GEMINI_TARGET)],
        )
    assert caught.value.reason == "inconsistent_access_policy"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[
                _team_record(
                    default_target=None,
                    model_access=ModelAccessPolicy(
                        allowed_providers=frozenset({"groq"}),
                        allowed_models=frozenset({GEMINI_TARGET}),
                    ),
                )
            ],
            providers=[_provider_record(GEMINI_TARGET)],
        )
    assert caught.value.reason == "inconsistent_access_policy"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[
                _team_record(
                    default_target=GEMINI_TARGET,
                    routing_policy=RoutingPolicy("cheapest", frozenset({"groq"})),
                )
            ],
            providers=[_provider_record(GEMINI_TARGET)],
        )
    assert caught.value.reason == "disallowed_default_target"

    global_prompt_team = _team_record(
        default_target=None,
        prompt_binding=PromptBinding(identity=PromptIdentity("shared", "v1"), owner_team_id=None),
    )
    assert global_prompt_team.prompt_binding is not None
    assert global_prompt_team.prompt_binding.owner_team_id is None

    deny_all = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=None,
                routing_policy=RoutingPolicy("cheapest", frozenset()),
                model_access=ModelAccessPolicy(allowed_providers=frozenset()),
            )
        ],
        providers=[_provider_record(GEMINI_TARGET)],
    )
    assert deny_all.teams["team-alpha"].model_access.allows(GEMINI_TARGET) is False


def test_snapshot_digest_determinism_order_independence_and_timestamp_exclusion() -> None:
    p_a = _provider_record(GEMINI_TARGET)
    p_b = _provider_record(GROQ_TARGET)
    t_a = _full_team("team-alpha")
    t_b = _full_team("team-beta")

    s1 = ControlPlaneSnapshot(
        version="rev-1",
        teams={"team-alpha": t_a, "team-beta": t_b},
        providers={GEMINI_TARGET: p_a, GROQ_TARGET: p_b},
        created_at_utc=datetime(2026, 12, 27, 8, 0, 0, tzinfo=UTC),
    )
    s2 = ControlPlaneSnapshot(
        version="rev-1",
        teams={"team-beta": t_b, "team-alpha": t_a},
        providers={GROQ_TARGET: p_b, GEMINI_TARGET: p_a},
        created_at_utc=datetime(2026, 12, 28, 9, 30, 0, tzinfo=UTC),
    )
    assert s1.digest == s2.digest
    assert s1.compute_digest() == s1.digest
    assert s1.digest.value.startswith("sha256:")
    assert len(s1.digest.hex_digest) == 64

    # Unordered collection order independence
    m1 = ModelAccessPolicy(
        allowed_providers=("groq", "gemini"),
        allowed_models=(GROQ_TARGET, GEMINI_TARGET),
        denied_models=(DISABLED_TARGET, GROQ_TARGET),
    )
    m2 = ModelAccessPolicy(
        allowed_providers=("gemini", "groq"),
        allowed_models=(GEMINI_TARGET, GROQ_TARGET),
        denied_models=(GROQ_TARGET, DISABLED_TARGET),
    )
    sa = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[_team_record(default_target=None, model_access=m1)],
        providers=[p_a, p_b],
    )
    sb = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[_team_record(default_target=None, model_access=m2)],
        providers=[p_a, p_b],
    )
    assert sa.digest == sb.digest


def test_snapshot_digest_distinguishes_changes_and_none_vs_empty() -> None:
    p_a = _provider_record(GEMINI_TARGET)
    s_none = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=None, model_access=ModelAccessPolicy(allowed_providers=None)
            )
        ],
        providers=[p_a],
    )
    s_empty = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=None,
                model_access=ModelAccessPolicy(allowed_providers=frozenset()),
            )
        ],
        providers=[p_a],
    )
    s_one = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=None,
                model_access=ModelAccessPolicy(allowed_providers=frozenset({"gemini"})),
            )
        ],
        providers=[p_a],
    )
    assert len({s_none.digest, s_empty.digest, s_one.digest}) == 3

    s_ver2 = ControlPlaneSnapshot.from_records(
        version="rev-2",
        teams=[
            _team_record(
                default_target=None, model_access=ModelAccessPolicy(allowed_providers=None)
            )
        ],
        providers=[p_a],
    )
    assert s_ver2.digest != s_none.digest

    # Non-UTC timestamp rejected
    with pytest.raises(ControlPlaneError):
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[],
            providers=[],
            created_at_utc=datetime(2026, 12, 27, 8, 0, 0, tzinfo=timezone(timedelta(hours=5))),
        )


def test_snapshot_rejects_invalid_or_mismatched_digest() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        RevisionDigest("md5:" + "0" * 32)
    assert caught.value.reason == "invalid_digest"

    wrong = RevisionDigest("sha256:" + "0" * 64)
    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[],
            providers=[],
            digest=wrong,
        )
    assert caught.value.reason == "digest_mismatch"


def test_canonical_decimal_string_handles_zero_and_exact_scale() -> None:
    assert canonical_decimal_string(Decimal("-0.00")) == "0"
    assert canonical_decimal_string(Decimal("0")) == "0"
    assert canonical_decimal_string(Decimal("0.000000000000000001")) == "0.000000000000000001"
    with pytest.raises(ControlPlaneError):
        canonical_decimal_string(Decimal("-1"))


# --- Strict JSON parsing (Scenarios 43-49) ---


def test_parse_strict_json_file_valid_preserves_int_fields(tmp_path: Path) -> None:
    config_file = tmp_path / "control_plane.json"
    config_file.write_text('{"version":"v1","rpm":60,"nested":{"enabled":true}}', encoding="utf-8")
    parsed = parse_strict_json_file(config_file)
    assert parsed == {"version": "v1", "rpm": 60, "nested": {"enabled": True}}


def test_parse_strict_json_file_rejects_oversized_and_bad_bounds(tmp_path: Path) -> None:
    config_file = tmp_path / "big.json"
    config_file.write_text('{"a":"' + "x" * 100 + '"}', encoding="utf-8")
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_file(config_file, max_bytes=32)
    assert caught.value.reason == "configuration_too_large"

    with pytest.raises(ControlPlaneError):
        parse_strict_json_file(config_file, max_bytes=0)
    with pytest.raises(ControlPlaneError):
        parse_strict_json_file(config_file, max_bytes=True)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "raw,expected_reason",
    [
        (b"\xef\xbb\xbf{}", "invalid_json_file"),
        (b'{"a":"x\x00y"}', "invalid_json_file"),
        (b"\xff\xfe", "invalid_json_file"),
        (b'{"a":{"k":1,"k":2}}', "duplicate_json_key"),
        (b'{"a":NaN}', "invalid_json_file"),
        (b'{"a":Infinity}', "invalid_json_file"),
        (b'{"a":-Infinity}', "invalid_json_file"),
        (b"[1,2,3]", "invalid_json_file"),
        (b'"hello"', "invalid_json_file"),
        (b'{"s":"\\ud800"}', "invalid_json_file"),
    ],
)
def test_parse_strict_json_bytes_rejects_malformed_inputs(raw: bytes, expected_reason: str) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_bytes(raw)
    assert caught.value.reason == expected_reason


def test_parse_strict_json_bytes_rejects_excess_depth_and_sanitizes_diagnostics(
    tmp_path: Path,
) -> None:
    deep = b'{"a":' * 40 + b"1" + b"}" * 40
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_bytes(deep, max_depth=8)
    assert caught.value.reason == "nesting_depth_exceeded"

    extreme = b'{"a":' * 1200 + b"1" + b"}" * 1200
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_bytes(extreme, max_bytes=16_384, max_depth=64)
    assert caught.value.reason == "nesting_depth_exceeded"

    secret_marker = "sk-SUPER-SECRET-MARKER"
    missing = tmp_path / f"{secret_marker}.json"
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_file(missing)
    assert secret_marker not in str(caught.value)
    assert caught.value.reason == "invalid_json_file"

    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_file("")
    assert caught.value.reason == "invalid_json_file"
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_file("bad\x00path.json")
    assert caught.value.reason == "invalid_json_file"
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_bytes(b'{"a":1,"b":2,"c":3}', max_nodes=2)
    assert caught.value.reason == "configuration_too_large"


# --- Independent review regressions (Defects 1-4 & Section D-K coverage) ---


@pytest.mark.parametrize(
    "raw",
    [
        b'{"x":1e999}',
        b'{"x":-1e999}',
        b'{"x":1e309}',
        b'{"x":1' + b"0" * 5000 + b".0}",
        b'{"x":' + b"9" * 5000 + b"}",
    ],
)
def test_parse_strict_json_bytes_rejects_numeric_overflow_and_long_tokens(raw: bytes) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        parse_strict_json_bytes(raw)
    assert caught.value.reason == "invalid_json_file"


def test_parse_inr_to_minor_is_independent_of_ambient_decimal_context() -> None:
    import decimal

    with decimal.localcontext(decimal.Context(prec=2, rounding=decimal.ROUND_DOWN)):
        assert parse_inr_to_minor(Decimal("123.45")) == 12_345
        assert parse_inr_to_minor("999999.99") == 99_999_999
    with decimal.localcontext(decimal.Context(prec=4, rounding=decimal.ROUND_HALF_UP)):
        assert parse_inr_to_minor(Decimal("1000.01")) == 100_001
        assert parse_inr_to_minor(Decimal("1000000.00")) == 100_000_000
    assert parse_inr_to_minor(Decimal("0E+1000")) == 0
    assert parse_inr_to_minor(Decimal("0E-1000")) == 0
    with pytest.raises(ControlPlaneError) as caught:
        parse_inr_to_minor(Decimal("1E+1000"))
    assert caught.value.reason == "invalid_budget_policy"
    with pytest.raises(ControlPlaneError) as caught:
        parse_inr_to_minor(Decimal("1E-1000"))
    assert caught.value.reason == "invalid_budget_policy"


def test_canonical_decimal_string_bounds_exponents_and_normalizes_equivalents() -> None:
    assert canonical_decimal_string(Decimal("1")) == "1"
    assert canonical_decimal_string(Decimal("1.0")) == "1"
    assert canonical_decimal_string(Decimal("1.00")) == "1"
    assert canonical_decimal_string(Decimal("1E+0")) == "1"
    assert canonical_decimal_string(Decimal("10.50")) == "10.5"
    assert canonical_decimal_string(Decimal("1E+2")) == "100"
    assert canonical_decimal_string(Decimal("0E+1000000")) == "0"
    assert canonical_decimal_string(Decimal("0E-1000000")) == "0"

    for extreme in (Decimal("1e5000"), Decimal("1e-5000")):
        with pytest.raises(ControlPlaneError) as caught:
            canonical_decimal_string(extreme)
        assert caught.value.reason == "invalid_configuration"

    p_v1 = _provider_record(
        GEMINI_TARGET,
        profile=_profile(
            GEMINI_TARGET,
            input_price=Decimal("1"),
            output_price=Decimal("2"),
        ),
    )
    p_v2 = _provider_record(
        GEMINI_TARGET,
        profile=_profile(
            GEMINI_TARGET,
            input_price=Decimal("1.00"),
            output_price=Decimal("2.0"),
        ),
    )
    s1 = ControlPlaneSnapshot.from_records(version="rev-1", teams=[], providers=[p_v1])
    s2 = ControlPlaneSnapshot.from_records(version="rev-1", teams=[], providers=[p_v2])
    assert s1.digest == s2.digest


def test_control_plane_rejects_unbounded_model_names_and_bad_team_names() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ProviderModelRecord(
            target=ResolvedTarget("gemini", "m" * 129),
            capabilities=_caps(),
        )
    assert caught.value.reason == "invalid_provider_model"

    for bad_name in ("Alpha\x00Beta", "Alpha\nBeta", "Alpha\ud800"):
        with pytest.raises(ControlPlaneError) as caught:
            _team_record(name=bad_name, default_target=None)
        assert caught.value.reason == "invalid_team_config"


def test_control_plane_enforces_cardinality_bounds() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ModelAccessPolicy(allowed_providers={f"p{i}" for i in range(65)})
    assert caught.value.reason == "invalid_access_policy"

    with pytest.raises(ControlPlaneError) as caught:
        ModelAccessPolicy(allowed_models=[ResolvedTarget("gemini", f"m{i}") for i in range(257)])
    assert caught.value.reason == "invalid_access_policy"

    with pytest.raises(ControlPlaneError) as caught:
        ModelAccessPolicy(denied_models=[ResolvedTarget("gemini", f"m{i}") for i in range(257)])
    assert caught.value.reason == "invalid_access_policy"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[_team_record(f"team-{i}", default_target=None) for i in range(257)],
            providers=[],
        )
    assert caught.value.reason == "configuration_too_large"

    with pytest.raises(ControlPlaneError) as caught:
        ControlPlaneSnapshot.from_records(
            version="rev-1",
            teams=[],
            providers=[_provider_record(ResolvedTarget("gemini", f"m{i}")) for i in range(257)],
        )
    assert caught.value.reason == "configuration_too_large"


def test_accounting_required_static_scope_characterization() -> None:
    # Stage 7.2 validates default_target accounting eligibility statically;
    # runtime fallback candidate eligibility remains enforced by ResilienceExecutor
    # and deferred to Stages 7.4/7.7.
    priced_gemini = _provider_record(GEMINI_TARGET, enabled=True, accounting_eligible=True)
    unpriced_groq = _provider_record(
        GROQ_TARGET,
        enabled=True,
        accounting_eligible=False,
        profile=ModelProfile(target=GROQ_TARGET),
    )
    disabled_groq = _provider_record(
        DISABLED_TARGET,
        enabled=False,
        accounting_eligible=False,
        use_default_profile=False,
    )
    acct_budget = BudgetPolicySpec.from_inr(
        team_id="team-alpha",
        rpm=60,
        budget_inr="100.00",
        version="v1",
        accounting_required=True,
    )

    # Valid priced default with unpriced enabled alternative is accepted statically.
    snap_with_fallback = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=GEMINI_TARGET,
                routing_policy=RoutingPolicy("cheapest", frozenset({"gemini", "groq"})),
                budget_policy=acct_budget,
            )
        ],
        providers=[priced_gemini, unpriced_groq],
    )
    assert snap_with_fallback.providers[GROQ_TARGET].accounting_eligible is False

    # Accounting-required team with no default target and explicit deny-all is valid.
    snap_deny_all = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=None,
                routing_policy=RoutingPolicy("cheapest", frozenset()),
                model_access=ModelAccessPolicy(allowed_providers=frozenset()),
                budget_policy=acct_budget,
            )
        ],
        providers=[priced_gemini, unpriced_groq],
    )
    assert snap_deny_all.teams["team-alpha"].default_target is None

    # Disabled or explicitly denied unpriced alternative does not block valid default.
    snap_denied_alt = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[
            _team_record(
                default_target=GEMINI_TARGET,
                routing_policy=RoutingPolicy("cheapest", frozenset({"gemini", "groq"})),
                model_access=ModelAccessPolicy(
                    allowed_providers=frozenset({"gemini", "groq"}),
                    denied_models=frozenset({GROQ_TARGET, DISABLED_TARGET}),
                ),
                budget_policy=acct_budget,
            )
        ],
        providers=[priced_gemini, unpriced_groq, disabled_groq],
    )
    assert snap_denied_alt.teams["team-alpha"].model_access.allows(GROQ_TARGET) is False
    assert snap_denied_alt.teams["team-alpha"].model_access.allows(GEMINI_TARGET) is True


def test_canonical_dict_mutation_does_not_mutate_snapshot_or_digest() -> None:
    snap = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[_full_team("team-alpha")],
        providers=[_provider_record(GEMINI_TARGET), _provider_record(GROQ_TARGET)],
    )
    before = snap.digest
    team_dict = snap.teams["team-alpha"].canonical_dict()
    team_dict["name"] = "TAMPERED"
    team_dict["model_access"]["allowed_providers"].append("evil")  # type: ignore[index]
    assert snap.teams["team-alpha"].name == "Alpha Team"
    assert snap.compute_digest() == before
