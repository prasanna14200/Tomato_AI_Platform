"""Stage 7.4 standalone provider/model eligibility policy tests."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from services.control_plane import (
    ControlPlaneError,
    ControlPlaneRepository,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    ProviderModelRecord,
    ProviderPolicyResolver,
    ResolvedProviderPolicy,
    TeamConfigRecord,
)
from services.control_plane.contracts import BudgetPolicySpec
from services.control_plane.team_resolver import TeamConfigResolver
from services.gateway.accounting.rate_limit import RatePolicy
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.models import ModelProfile, RoutingPolicy

CAPS = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=True,
    streamed_tool_calls=True,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)

_DEFAULT_TARGET = object()


def _snapshot(
    *,
    active: bool = True,
    allowed_providers: frozenset[str] | None = None,
    allowed_models: frozenset[ResolvedTarget] | None = None,
    denied_models: frozenset[ResolvedTarget] = frozenset(),
    default_target: object = _DEFAULT_TARGET,
) -> ControlPlaneSnapshot:
    gemini = ResolvedTarget("gemini", "model-a")
    if default_target is _DEFAULT_TARGET:
        default_target = gemini
    groq = ResolvedTarget("groq", "model-b")
    team = TeamConfigRecord(
        team_id="team-alpha",
        name="Alpha",
        active=active,
        version="t-v1",
        routing_policy=RoutingPolicy(
            "cheapest",
            allowed_providers=allowed_providers,
        ),
        model_access=ModelAccessPolicy(
            allowed_providers=allowed_providers,
            allowed_models=allowed_models,
            denied_models=denied_models,
        ),
        default_target=default_target,
    )
    providers = [
        ProviderModelRecord(
            gemini,
            CAPS,
            profile=ModelProfile(
                gemini,
                input_inr_per_million_tokens=Decimal("10"),
                output_inr_per_million_tokens=Decimal("20"),
                metadata_provenance="test",
            ),
            enabled=True,
            accounting_eligible=True,
        ),
        ProviderModelRecord(
            groq,
            CAPS,
            profile=ModelProfile(
                groq,
                input_inr_per_million_tokens=Decimal("5"),
                output_inr_per_million_tokens=Decimal("10"),
                metadata_provenance="test",
            ),
            enabled=True,
            accounting_eligible=False,
        ),
    ]
    return ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[team],
        providers=providers,
    )


def _resolved(snapshot: ControlPlaneSnapshot) -> object:
    repo = ControlPlaneRepository(snapshot)
    resolver = TeamConfigResolver(repo)
    team = AuthenticatedTeam("team-alpha", "Alpha", "key-1")
    return resolver.resolve(team)


def test_valid_active_provider_and_team_provider_allowlist() -> None:
    snapshot = _snapshot(allowed_providers=frozenset({"gemini"}))
    resolved = _resolved(snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, snapshot)
    assert tuple(target.provider for target in policy.candidates) == ("gemini",)


def test_global_disabled_provider_is_excluded() -> None:
    snapshot = _snapshot()
    disabled = snapshot.providers[ResolvedTarget("groq", "model-b")]
    from dataclasses import replace

    disabled_snapshot = ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=list(snapshot.teams.values()),
        providers=[
            replace(disabled, enabled=False),
            snapshot.providers[ResolvedTarget("gemini", "model-a")],
        ],
    )
    resolved = _resolved(disabled_snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, disabled_snapshot)
    assert all(target.provider != "groq" for target in policy.candidates)


def test_empty_allowlist_and_team_model_allowlist() -> None:
    snapshot = _snapshot(
        allowed_providers=frozenset(),
        allowed_models=frozenset(),
        default_target=None,
    )
    resolved = _resolved(snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, snapshot)
    assert policy.candidates == ()


def test_explicit_deny_precedence_and_unknown_target() -> None:
    gemini = ResolvedTarget("gemini", "model-a")
    snapshot = _snapshot(
        denied_models=frozenset({gemini}),
        default_target=None,
    )
    resolved = _resolved(snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, snapshot)
    assert gemini not in policy.candidates
    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(
            resolved,
            snapshot,
            explicit_target=ResolvedTarget("unknown", "model"),
        )


def test_accounting_required_excludes_noneligible_targets() -> None:
    snapshot = _snapshot()
    resolved = _resolved(snapshot)
    policy = ProviderPolicyResolver().resolve(
        resolved,
        snapshot,
        accounting_required=True,
    )
    assert tuple(policy.candidates) == (ResolvedTarget("gemini", "model-a"),)


def test_request_capabilities_streaming_tools_and_structured_output() -> None:
    snapshot = _snapshot()
    resolved = _resolved(snapshot)
    request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": True,
            "tools": [
                {"type": "function", "function": {"name": "x", "parameters": {"type": "object"}}}
            ],
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": "x", "schema": {"type": "object"}},
            },
        }
    )
    policy = ProviderPolicyResolver().resolve(resolved, snapshot, request=request)
    assert isinstance(policy.candidates, tuple)


def test_disabled_and_missing_profile_targets_are_handled() -> None:
    snapshot = _snapshot()
    gemini = ResolvedTarget("gemini", "model-a")
    groq = ResolvedTarget("groq", "model-b")
    disabled = snapshot.providers[groq]
    from dataclasses import replace

    disabled_snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=list(snapshot.teams.values()),
        providers=[
            snapshot.providers[gemini],
            replace(disabled, enabled=False),
        ],
    )
    resolved = _resolved(disabled_snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, disabled_snapshot)
    assert groq not in policy.candidates

    missing_profile = ProviderModelRecord(
        groq,
        CAPS,
        profile=None,
        enabled=True,
        accounting_eligible=False,
    )
    profile_snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=list(snapshot.teams.values()),
        providers=[snapshot.providers[gemini], missing_profile],
    )
    resolved = _resolved(profile_snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, profile_snapshot)
    assert groq in policy.candidates


def test_missing_team_and_cross_team_policy_fail_closed() -> None:
    snapshot = _snapshot()
    resolved = _resolved(snapshot)
    from dataclasses import replace

    wrong_team = replace(resolved, team=replace(resolved.team, team_id="team-other"))
    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(wrong_team, snapshot)


def test_mandatory_accounting_cannot_be_weakened_by_caller() -> None:
    snapshot = _snapshot()
    team = snapshot.teams["team-alpha"]
    mandatory_team = TeamConfigRecord(
        team_id=team.team_id,
        name=team.name,
        active=team.active,
        version=team.version,
        routing_policy=team.routing_policy,
        model_access=team.model_access,
        default_target=team.default_target,
        budget_policy=BudgetPolicySpec(
            team_id="team-alpha",
            rate_policy=RatePolicy(10),
            budget_minor_inr=100,
            version="v1",
            accounting_required=True,
        ),
    )
    mandatory_snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=[mandatory_team],
        providers=list(snapshot.providers.values()),
    )
    resolved = _resolved(mandatory_snapshot)

    policy = ProviderPolicyResolver().resolve(
        resolved,
        mandatory_snapshot,
        accounting_required=False,
    )
    assert policy.accounting_required is True
    assert tuple(policy.candidates) == (ResolvedTarget("gemini", "model-a"),)
    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(
            resolved,
            mandatory_snapshot,
            explicit_target=ResolvedTarget("groq", "model-b"),
            accounting_required=True,
        )


def test_explicit_target_can_differ_from_configured_default() -> None:
    gemini = ResolvedTarget("gemini", "model-a")
    groq = ResolvedTarget("groq", "model-b")
    snapshot = _snapshot(default_target=gemini)
    resolved = _resolved(snapshot)

    policy = ProviderPolicyResolver().resolve(
        resolved,
        snapshot,
        explicit_target=groq,
    )
    assert policy.candidates == (groq,)
    assert policy.explicit_target == groq


def test_explicit_target_rejects_disabled_capability_and_accounting_targets() -> None:
    gemini = ResolvedTarget("gemini", "model-a")
    groq = ResolvedTarget("groq", "model-b")
    snapshot = _snapshot(default_target=gemini)

    disabled = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=list(snapshot.teams.values()),
        providers=[
            snapshot.providers[gemini],
            replace(snapshot.providers[groq], enabled=False),
        ],
    )
    disabled_resolved = _resolved(disabled)
    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(
            disabled_resolved,
            disabled,
            explicit_target=groq,
        )

    incompatible_caps = replace(
        snapshot.providers[groq],
        capabilities=replace(CAPS, streaming=False),
    )
    incompatible_snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=list(snapshot.teams.values()),
        providers=[snapshot.providers[gemini], incompatible_caps],
    )
    incompatible_resolved = _resolved(incompatible_snapshot)
    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(
            incompatible_resolved,
            incompatible_snapshot,
            explicit_target=groq,
            request=ChatCompletionRequest.model_validate(
                {"model": "auto", "messages": [{"role": "user", "content": "hi"}], "stream": True}
            ),
        )


def test_manual_provider_decision_rejects_inconsistent_memberships() -> None:
    snapshot = _snapshot(default_target=None)
    resolved = _resolved(snapshot)
    policy = ProviderPolicyResolver().resolve(resolved, snapshot)
    gemini = ResolvedTarget("gemini", "model-a")

    with pytest.raises(ControlPlaneError):
        ResolvedProviderPolicy(
            team_id="team-alpha",
            snapshot_version=snapshot.version,
            snapshot_digest=snapshot.digest,
            candidates=(gemini,),
            explicit_target=ResolvedTarget("groq", "model-b"),
            accounting_required=False,
            profiles=policy.profiles,
            capabilities=policy.capabilities,
            snapshot=snapshot,
        )


def test_accounting_override_true_strengthens_optional_policy_and_rejects_invalid_type() -> None:
    snapshot = _snapshot()
    resolved = _resolved(snapshot)

    optional = ProviderPolicyResolver().resolve(
        resolved,
        snapshot,
        accounting_required=None,
    )
    assert ResolvedTarget("groq", "model-b") in optional.candidates

    strengthened = ProviderPolicyResolver().resolve(
        resolved,
        snapshot,
        accounting_required=True,
    )
    assert strengthened.accounting_required is True
    assert tuple(strengthened.candidates) == (ResolvedTarget("gemini", "model-a"),)

    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(
            resolved,
            snapshot,
            accounting_required=1,  # type: ignore[arg-type]
        )


def test_missing_allowlist_is_unrestricted_while_empty_allowlist_denies_all() -> None:
    missing = _snapshot(allowed_providers=None)
    missing_resolved = _resolved(missing)
    missing_policy = ProviderPolicyResolver().resolve(missing_resolved, missing)
    assert len(missing_policy.candidates) == 2

    empty = _snapshot(allowed_providers=frozenset(), default_target=None)
    empty_resolved = _resolved(empty)
    empty_policy = ProviderPolicyResolver().resolve(empty_resolved, empty)
    assert empty_policy.candidates == ()


def test_result_is_immutable_and_snapshot_update_isolated() -> None:
    snapshot = _snapshot()
    gemini = ResolvedTarget("gemini", "model-a")
    repo = ControlPlaneRepository(snapshot)
    resolved = TeamConfigResolver(repo).resolve(AuthenticatedTeam("team-alpha", "Alpha", "key-1"))
    policy = ProviderPolicyResolver().resolve(resolved, snapshot)

    with pytest.raises((AttributeError, TypeError)):
        policy.candidates = ()  # type: ignore[misc]
    with pytest.raises(TypeError):
        policy.profiles[ResolvedTarget("gemini", "model-a")] = ModelProfile(
            ResolvedTarget("gemini", "model-a")
        )

    updated_team = replace(
        snapshot.teams["team-alpha"],
        default_target=ResolvedTarget("groq", "model-b"),
    )
    updated = ControlPlaneSnapshot.from_records(
        version="rev-2",
        teams=[updated_team],
        providers=list(snapshot.providers.values()),
    )
    repo.activate_snapshot(updated)
    assert resolved.snapshot_digest == snapshot.digest
    assert policy.snapshot is snapshot

    with pytest.raises(ControlPlaneError):
        ResolvedProviderPolicy(
            team_id="team-alpha",
            snapshot_version=snapshot.version,
            snapshot_digest=snapshot.digest,
            candidates=(gemini,),
            explicit_target=None,
            accounting_required=False,
            profiles={ResolvedTarget("foreign", "model"): ModelProfile(gemini)},
            capabilities=policy.capabilities,
            snapshot=snapshot,
        )
