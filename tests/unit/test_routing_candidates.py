"""Candidate discovery is deterministic, capability-aware, and offline."""

from decimal import Decimal

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing import (
    CandidateDiscovery,
    InMemoryRoutingPolicyRepository,
    ModelProfile,
    RoutingPolicy,
    TokenEstimate,
    rank_fastest,
    rank_quality,
)


class OfflineAdapter(ProviderAdapter):
    def __init__(self, name, models):
        self._name = name
        self._models = models
        self.calls = 0

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return self._models

    async def complete(self, request, *, model):
        self.calls += 1
        raise AssertionError("candidate discovery must not call providers")

    async def stream(self, request, *, model):
        self.calls += 1
        raise AssertionError("candidate discovery must not stream providers")
        yield


def caps(*, streaming=True, tools=True):
    return ModelCapabilities(True, streaming, tools, tools, False, False, False, False)


def request(**changes):
    data = {"model": "auto", "messages": [{"role": "user", "content": "private request"}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


TEAM = AuthenticatedTeam("team_a", "Team A", "key_a")


def discovery():
    registry = ProviderRegistry()
    groq = OfflineAdapter("groq", {"groq-b": caps(), "groq-a": caps(streaming=False)})
    gemini = OfflineAdapter("gemini", {"gemini-z": caps(tools=False)})
    registry.register(groq)
    registry.register(gemini)
    policies = InMemoryRoutingPolicyRepository()
    return CandidateDiscovery(registry, policies), policies, gemini, groq


@pytest.mark.asyncio
async def test_missing_policy_and_explicit_empty_restriction_have_empty_plans():
    router, policies, _, _ = discovery()
    missing = await router.plan_for(request(), team=TEAM)
    assert missing.policy is None and missing.candidates == ()
    await policies.set(TEAM.team_id, RoutingPolicy("cheapest", set()))
    excluded = await router.plan_for(request(), team=TEAM)
    assert excluded.policy.strategy == "cheapest" and excluded.candidates == ()


@pytest.mark.asyncio
async def test_registered_candidates_are_lexical_and_missing_metrics_are_preserved():
    router, policies, gemini, groq = discovery()
    await policies.set(TEAM.team_id, RoutingPolicy("fastest"))
    plan = await router.plan_for(request(), team=TEAM)
    assert [(item.target.provider, item.target.model) for item in plan.candidates] == [
        ("gemini", "gemini-z"),
        ("groq", "groq-a"),
        ("groq", "groq-b"),
    ]
    assert all(item.profile.latency_estimate_ms is None for item in plan.candidates)
    assert gemini.calls == groq.calls == 0
    assert "private request" not in repr(plan)


@pytest.mark.asyncio
async def test_fastest_ranks_discovered_candidates_without_provider_calls():
    registry = ProviderRegistry()
    adapter = OfflineAdapter("gemini", {"model-a": caps(), "model-b": caps()})
    registry.register(adapter)
    policies = InMemoryRoutingPolicyRepository()
    await policies.set(TEAM.team_id, RoutingPolicy("fastest"))
    target_a = ResolvedTarget("gemini", "model-a")
    target_b = ResolvedTarget("gemini", "model-b")
    router = CandidateDiscovery(
        registry,
        policies,
        {
            target_a: ModelProfile(
                target_a, latency_estimate_ms=Decimal(8), metadata_provenance="synthetic-test"
            ),
            target_b: ModelProfile(
                target_b, latency_estimate_ms=Decimal(3), metadata_provenance="synthetic-test"
            ),
        },
    )
    discovery_plan = await router.plan_for(request(), team=TEAM)
    ranked = rank_fastest(discovery_plan, TokenEstimate(10, 10))
    assert [item.target for item in ranked.candidates] == [target_b, target_a]
    assert adapter.calls == 0


@pytest.mark.asyncio
async def test_unsupported_candidate_is_excluded_without_losing_others():
    router, policies, _, _ = discovery()
    await policies.set(TEAM.team_id, RoutingPolicy("quality"))
    stream = await router.plan_for(request(stream=True), team=TEAM)
    assert [(item.target.provider, item.target.model) for item in stream.candidates] == [
        ("gemini", "gemini-z"),
        ("groq", "groq-b"),
    ]
    tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
    tool_plan = await router.plan_for(request(tools=tools), team=TEAM)
    assert [(item.target.provider, item.target.model) for item in tool_plan.candidates] == [
        ("groq", "groq-a"),
        ("groq", "groq-b"),
    ]


@pytest.mark.asyncio
async def test_no_capability_eligible_candidate_returns_empty_plan():
    router, policies, gemini, groq = discovery()
    await policies.set(TEAM.team_id, RoutingPolicy("cheapest"))
    plan = await router.plan_for(request(response_format={"type": "json_object"}), team=TEAM)
    assert plan.policy.strategy == "cheapest" and plan.candidates == ()
    assert gemini.calls == groq.calls == 0


@pytest.mark.asyncio
async def test_trusted_provider_restriction_filters_candidates():
    router, policies, _, _ = discovery()
    await policies.set(TEAM.team_id, RoutingPolicy("cheapest", {"gemini"}))
    plan = await router.plan_for(request(), team=TEAM)
    assert [item.target.provider for item in plan.candidates] == ["gemini"]


@pytest.mark.asyncio
async def test_unknown_allowed_provider_cannot_expand_candidate_access():
    router, policies, _, _ = discovery()
    await policies.set(TEAM.team_id, RoutingPolicy("cheapest", {"unregistered"}))
    plan = await router.plan_for(request(), team=TEAM)
    assert plan.policy.allowed_providers == frozenset({"unregistered"})
    assert plan.candidates == ()
    other = AuthenticatedTeam("team_b", "Team B", "key_b")
    assert (await router.plan_for(request(), team=other)).candidates == ()


@pytest.mark.asyncio
async def test_profiles_are_snapshotted_and_unregistered_profiles_rejected():
    registry = ProviderRegistry()
    adapter = OfflineAdapter("gemini", {"model-a": caps()})
    registry.register(adapter)
    policies = InMemoryRoutingPolicyRepository()
    target = ResolvedTarget("gemini", "model-a")
    profiles = {
        target: ModelProfile(
            target,
            quality_score=Decimal("92.5"),
            metadata_provenance="synthetic-test",
        )
    }
    router = CandidateDiscovery(registry, policies, profiles)
    profiles.clear()
    await policies.set(TEAM.team_id, RoutingPolicy("quality"))
    plan = await router.plan_for(request(), team=TEAM)
    assert plan.candidates[0].profile.quality_score == Decimal("92.5")
    ranked = rank_quality(plan, TokenEstimate(1, 1))
    assert ranked.candidates[0].candidate is plan.candidates[0]
    assert ranked.candidates[0].score == Decimal("92.5")
    assert adapter.calls == 0
    with pytest.raises(ValueError):
        CandidateDiscovery(
            registry,
            policies,
            {ResolvedTarget("other", "model-a"): ModelProfile(ResolvedTarget("other", "model-a"))},
        )


@pytest.mark.asyncio
async def test_profile_metadata_and_capabilities_follow_exact_model_identity():
    registry = ProviderRegistry()
    registry.register(
        OfflineAdapter("gemini", {"model-a": caps(streaming=False), "model-b": caps()})
    )
    policies = InMemoryRoutingPolicyRepository()
    first = ResolvedTarget("gemini", "model-a")
    second = ResolvedTarget("gemini", "model-b")
    profiles = {
        first: ModelProfile(
            first,
            input_inr_per_million_tokens=Decimal("1.25"),
            metadata_provenance="synthetic-test",
        ),
        second: ModelProfile(
            second,
            input_inr_per_million_tokens=Decimal("0.75"),
            metadata_provenance="synthetic-test",
        ),
    }
    with pytest.raises(ValueError, match="does not match"):
        CandidateDiscovery(registry, policies, {first: profiles[second]})
    router = CandidateDiscovery(registry, policies, profiles)
    await policies.set(TEAM.team_id, RoutingPolicy("cheapest"))
    plan = await router.plan_for(request(stream=True), team=TEAM)
    assert len(plan.candidates) == 1
    assert plan.candidates[0].target == second
    assert plan.candidates[0].profile.input_inr_per_million_tokens == Decimal("0.75")
    assert plan.candidates[0].capabilities.streaming is True


@pytest.mark.asyncio
async def test_unexpected_capability_validator_failure_propagates():
    class BrokenAdapter(OfflineAdapter):
        def validate_capabilities(self, request, *, model):
            raise RuntimeError("internal configuration failure")

    registry = ProviderRegistry()
    registry.register(BrokenAdapter("gemini", {"model-a": caps()}))
    policies = InMemoryRoutingPolicyRepository()
    await policies.set(TEAM.team_id, RoutingPolicy("quality"))
    router = CandidateDiscovery(registry, policies)
    with pytest.raises(RuntimeError, match="internal configuration failure"):
        await router.plan_for(request(), team=TEAM)
