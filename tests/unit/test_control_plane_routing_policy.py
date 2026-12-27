"""Stage 7.4 standalone routing preference policy tests."""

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
    ResolvedRoutingPolicy,
    RoutingPolicyResolver,
    TeamConfigRecord,
)
from services.control_plane.team_resolver import TeamConfigResolver
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.estimator import TokenEstimate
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


def _snapshot(strategy: str = "cheapest") -> ControlPlaneSnapshot:
    gemini = ResolvedTarget("gemini", "model-a")
    groq = ResolvedTarget("groq", "model-b")
    team = TeamConfigRecord(
        team_id="team-alpha",
        name="Alpha",
        active=True,
        version="t-v1",
        routing_policy=RoutingPolicy(strategy),
        model_access=ModelAccessPolicy(
            allowed_providers=frozenset({"gemini", "groq"}),
            allowed_models=None,
            denied_models=frozenset(),
        ),
    )
    providers = [
        ProviderModelRecord(
            gemini,
            CAPS,
            profile=ModelProfile(
                gemini,
                input_inr_per_million_tokens=Decimal("10"),
                output_inr_per_million_tokens=Decimal("20"),
                latency_estimate_ms=Decimal("100"),
                quality_score=Decimal("90"),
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
                latency_estimate_ms=Decimal("50"),
                quality_score=Decimal("80"),
                metadata_provenance="test",
            ),
            enabled=True,
            accounting_eligible=True,
        ),
    ]
    return ControlPlaneSnapshot.from_records(
        version="rev-1",
        teams=[team],
        providers=providers,
    )


def _resolve(snapshot: ControlPlaneSnapshot):
    repo = ControlPlaneRepository(snapshot)
    resolver = TeamConfigResolver(repo)
    team = AuthenticatedTeam("team-alpha", "Alpha", "key-1")
    resolved = resolver.resolve(team)
    provider = ProviderPolicyResolver().resolve(resolved, snapshot)
    return resolved, provider


def test_cheapest_routing_order_is_stable() -> None:
    snapshot = _snapshot("cheapest")
    resolved, provider = _resolve(snapshot)
    decision = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=100, output_token_limit=100),
    )
    assert decision.candidates == (
        ResolvedTarget("groq", "model-b"),
        ResolvedTarget("gemini", "model-a"),
    )


def test_fastest_and_quality_routing_order() -> None:
    fastest_snapshot = _snapshot("fastest")
    resolved, provider = _resolve(fastest_snapshot)
    fastest = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=100, output_token_limit=100),
    )
    assert fastest.candidates[0] == ResolvedTarget("groq", "model-b")

    quality_snapshot = _snapshot("quality")
    resolved, provider = _resolve(quality_snapshot)
    quality = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=100, output_token_limit=100),
    )
    assert quality.candidates[0] == ResolvedTarget("gemini", "model-a")


def test_explicit_target_must_remain_in_provider_policy() -> None:
    snapshot = _snapshot("cheapest")
    resolved, provider = _resolve(snapshot)
    decision = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=100, output_token_limit=100),
        explicit_target=ResolvedTarget("gemini", "model-a"),
    )
    assert decision.candidates == (ResolvedTarget("gemini", "model-a"),)
    with pytest.raises(ControlPlaneError):
        RoutingPolicyResolver().resolve(
            resolved,
            provider,
            TokenEstimate(input_tokens=100, output_token_limit=100),
            explicit_target=ResolvedTarget("unknown", "model"),
        )


def test_empty_provider_policy_returns_empty_routing_decision() -> None:
    snapshot = _snapshot("cheapest")
    snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=list(snapshot.teams.values()),
        providers=[],
    )
    resolved = TeamConfigResolver(ControlPlaneRepository(snapshot)).resolve(
        AuthenticatedTeam("team-alpha", "Alpha", "key-1")
    )
    provider = ProviderPolicyResolver().resolve(resolved, snapshot)
    decision = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=1, output_token_limit=1),
    )
    assert decision.candidates == ()


def test_missing_team_routing_policy_returns_empty_decision() -> None:
    snapshot = _snapshot("cheapest")
    snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=[
            TeamConfigRecord(
                team_id="team-alpha",
                name="Alpha",
                active=True,
                version="t-v1",
                routing_policy=None,
            )
        ],
        providers=list(snapshot.providers.values()),
    )
    resolved, provider = _resolve(snapshot)
    decision = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=1, output_token_limit=1),
    )
    assert decision.strategy is None
    assert decision.candidates == ()


def test_snapshot_and_team_mismatch_fail_closed() -> None:
    snapshot = _snapshot("cheapest")
    resolved, provider = _resolve(snapshot)
    other = ControlPlaneSnapshot.from_records(
        version="rev-2",
        teams=list(snapshot.teams.values()),
        providers=list(snapshot.providers.values()),
    )
    with pytest.raises(ControlPlaneError):
        ProviderPolicyResolver().resolve(resolved, other)


def test_manual_routing_decision_rejects_foreign_targets_and_scores() -> None:
    snapshot = _snapshot("cheapest")
    resolved, provider = _resolve(snapshot)
    RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=100, output_token_limit=100),
    )

    with pytest.raises(ControlPlaneError):
        ResolvedRoutingPolicy(
            team_id="team-alpha",
            snapshot_version=snapshot.version,
            snapshot_digest=snapshot.digest,
            strategy="cheapest",
            candidates=(ResolvedTarget("unknown", "model"),),
            scores=((ResolvedTarget("unknown", "model"), Decimal("1")),),
            provider_policy=provider,
            snapshot=snapshot,
        )


def test_unknown_price_is_not_treated_as_free_or_zero_cost() -> None:
    snapshot = _snapshot("cheapest")
    gemini = ResolvedTarget("gemini", "model-a")
    groq = ResolvedTarget("groq", "model-b")
    unknown_gemini = replace(
        snapshot.providers[gemini],
        profile=ModelProfile(gemini),
        accounting_eligible=False,
    )
    unknown_snapshot = ControlPlaneSnapshot.from_records(
        version=snapshot.version,
        teams=list(snapshot.teams.values()),
        providers=[unknown_gemini, snapshot.providers[groq]],
    )
    resolved, provider = _resolve(unknown_snapshot)
    decision = RoutingPolicyResolver().resolve(
        resolved,
        provider,
        TokenEstimate(input_tokens=100, output_token_limit=100),
    )
    assert gemini not in decision.candidates
    assert groq in decision.candidates
    assert all(value > 0 for _, value in decision.scores)

    with pytest.raises(ControlPlaneError):
        ResolvedRoutingPolicy(
            team_id="team-alpha",
            snapshot_version=snapshot.version,
            snapshot_digest=snapshot.digest,
            strategy="cheapest",
            candidates=(groq, gemini),
            scores=((gemini, Decimal("1")),),
            provider_policy=provider,
            snapshot=snapshot,
        )
