import asyncio

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_eligibility import (
    CacheBypassDecision,
    CacheReuseAssessment,
    evaluate_cache_bypass,
)
from services.gateway.guardrails.cache_identity import (
    MAX_CACHE_IDENTITY_BYTES,
    _canonical_json_bytes,
)
from services.gateway.guardrails.pii import PIIProtectionMode, PIIProtectionPolicy
from services.gateway.guardrails.streaming_compatibility import (
    StaticStreamingProtectionRequirementResolver,
    StreamingCompatibilityDecision,
    StreamingCompatibilityError,
    StreamingProtectionRequirement,
    evaluate_streaming_compatibility,
)

TEAM = AuthenticatedTeam("team_a", "Synthetic team", "key_a")
OTHER_TEAM = AuthenticatedTeam("team_b", "Other synthetic team", "key_b")


def request(*, stream=False):
    return ChatCompletionRequest.model_validate(
        {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": stream,
        }
    )


def requirement(*, required, team_id=TEAM.team_id):
    return StreamingProtectionRequirement(
        team_id=team_id,
        output_protection="mandatory" if required else "not_required",
        authority="trusted-test-context",
        version=1,
        pii_policy=(
            PIIProtectionPolicy.create(team_id=team_id, mode=PIIProtectionMode.MASK)
            if required
            else None
        ),
    )


def resolver(value):
    return StaticStreamingProtectionRequirementResolver({TEAM.team_id: value})


@pytest.mark.asyncio
async def test_non_streaming_request_remains_compatible_with_mandatory_output_protection():
    decision = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(),
        resolver=resolver(requirement(required=True)),
    )

    assert decision.status == "compatible"
    assert decision.reason == "complete_response_supported"
    assert decision.is_compatible_for(TEAM, request())


@pytest.mark.asyncio
async def test_streaming_requires_explicit_trusted_not_required_context():
    allowed = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=resolver(requirement(required=False)),
    )
    denied = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=resolver(requirement(required=True)),
    )

    assert (allowed.status, allowed.reason) == ("compatible", "output_protection_not_required")
    assert (denied.status, denied.reason) == (
        "incompatible",
        "streaming_output_protection_unsupported",
    )
    assert not denied.is_compatible_for(TEAM, request(stream=True))


@pytest.mark.asyncio
async def test_missing_and_invalid_streaming_context_fail_closed():
    missing = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=StaticStreamingProtectionRequirementResolver({}),
    )

    class InvalidResolver:
        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            return object()

    invalid = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=InvalidResolver(),
    )

    assert (missing.status, missing.reason) == (
        "required_failure",
        "missing_protection_context",
    )
    assert (invalid.status, invalid.reason) == (
        "required_failure",
        "invalid_protection_context",
    )


@pytest.mark.asyncio
async def test_unavailable_cross_team_and_cancelled_resolvers():
    class UnavailableResolver:
        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            raise RuntimeError("sensitive resolver detail")

    class CancelledResolver:
        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            raise asyncio.CancelledError

    class CrossTeamResolver:
        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            return requirement(required=False, team_id=OTHER_TEAM.team_id)

    unavailable = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=UnavailableResolver(),
    )
    cross_team = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=CrossTeamResolver(),
    )

    assert (unavailable.status, unavailable.reason) == (
        "required_failure",
        "protection_context_unavailable",
    )
    assert (cross_team.status, cross_team.reason) == (
        "required_failure",
        "cross_team_protection_context",
    )
    assert "sensitive resolver detail" not in repr(unavailable)
    with pytest.raises(asyncio.CancelledError):
        await evaluate_streaming_compatibility(
            team=TEAM,
            request=request(stream=True),
            resolver=CancelledResolver(),
        )


def test_requirement_and_decision_direct_construction_are_validated():
    with pytest.raises(StreamingCompatibilityError) as error:
        StreamingProtectionRequirement(
            team_id=TEAM.team_id,
            output_protection="not_required",
            authority="trusted-test-context",
            version=2,
            pii_policy=None,
        )
    assert error.value.reason == "unsupported_policy_version"

    with pytest.raises(TypeError):
        StreamingCompatibilityDecision(
            status="compatible",
            reason="streaming_output_protection_unsupported",
        )


@pytest.mark.asyncio
async def test_compatibility_decision_is_bound_to_team_and_request_snapshot():
    value = request()
    decision = await evaluate_streaming_compatibility(
        team=TEAM,
        request=value,
        resolver=resolver(requirement(required=False)),
    )

    assert decision.is_compatible_for(TEAM, value)
    assert not decision.is_compatible_for(OTHER_TEAM, value)
    value.messages[0].content = "changed after evaluation"
    assert not decision.is_compatible_for(TEAM, value)


@pytest.mark.asyncio
async def test_request_mutation_during_resolver_cannot_rebind_compatibility_evidence():
    value = request()

    class MutatingResolver:
        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            value.messages[0].content = "mutated during resolver suspension"
            object.__setattr__(value, "stream", True)
            return requirement(required=True)

    decision = await evaluate_streaming_compatibility(
        team=TEAM,
        request=value,
        resolver=MutatingResolver(),
    )

    assert (decision.status, decision.reason, decision.request_stream) == (
        "compatible",
        "complete_response_supported",
        False,
    )
    assert not decision.is_compatible_for(TEAM, value)


@pytest.mark.asyncio
async def test_stream_mode_comes_from_the_validated_serialized_request(monkeypatch):
    value = request(stream=True)
    original_model_dump = ChatCompletionRequest.model_dump

    def dump_then_mutate(instance, *args, **kwargs):
        payload = original_model_dump(instance, *args, **kwargs)
        if instance is value:
            object.__setattr__(instance, "stream", False)
        return payload

    monkeypatch.setattr(ChatCompletionRequest, "model_dump", dump_then_mutate)
    decision = await evaluate_streaming_compatibility(
        team=TEAM,
        request=value,
        resolver=resolver(requirement(required=True)),
    )

    assert decision.status == "incompatible"
    assert decision.request_stream is True


def test_cache_bypass_stream_mode_comes_from_validated_request_snapshot(monkeypatch):
    value = request(stream=True)
    original_model_dump = ChatCompletionRequest.model_dump

    def dump_then_mutate(instance, *args, **kwargs):
        payload = original_model_dump(instance, *args, **kwargs)
        if instance is value:
            object.__setattr__(instance, "stream", False)
        return payload

    monkeypatch.setattr(ChatCompletionRequest, "model_dump", dump_then_mutate)
    decision = evaluate_cache_bypass(
        team=TEAM,
        request=value,
        reuse=CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1"),
    )

    assert decision.reason == "streaming_request"
    assert decision.bypass_lookup and decision.bypass_population


def test_cache_bypass_denies_streaming_evaluation_and_unknown_workloads():
    reusable = CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1")
    evaluation = CacheReuseAssessment(TEAM.team_id, "evaluation", "server", "v1")
    unknown = CacheReuseAssessment(TEAM.team_id, "unknown", "server", "v1")

    streaming = evaluate_cache_bypass(team=TEAM, request=request(stream=True), reuse=reusable)
    eval_workload = evaluate_cache_bypass(team=TEAM, request=request(), reuse=evaluation)
    unclassified = evaluate_cache_bypass(team=TEAM, request=request(), reuse=None)
    unknown_workload = evaluate_cache_bypass(team=TEAM, request=request(), reuse=unknown)
    ordinary = evaluate_cache_bypass(team=TEAM, request=request(), reuse=reusable)

    for decision in (streaming, eval_workload, unclassified, unknown_workload):
        assert decision.bypass_lookup
        assert decision.bypass_population
    assert streaming.reason == "streaming_request"
    assert eval_workload.reason == "evaluation_workload"
    assert unclassified.reason == "missing_reuse_classification"
    assert unknown_workload.reason == "non_reusable_workload"
    assert not ordinary.bypass_lookup
    assert not ordinary.bypass_population


def test_cache_bypass_is_fail_closed_for_invalid_or_cross_team_context():
    reusable = CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1")
    cross_team = CacheReuseAssessment(OTHER_TEAM.team_id, "reusable", "server", "v1")
    malformed_request = request()
    object.__setattr__(malformed_request, "messages", [])

    invalid = evaluate_cache_bypass(team=TEAM, request=malformed_request, reuse=reusable)
    mismatched = evaluate_cache_bypass(team=TEAM, request=request(), reuse=cross_team)

    assert invalid.bypass_lookup and invalid.bypass_population
    assert invalid.reason == "invalid_request"
    assert mismatched.bypass_lookup and mismatched.bypass_population
    assert mismatched.reason == "cross_team_reuse_classification"


@pytest.mark.asyncio
async def test_cache_bypass_rejects_missing_streaming_compatibility_context():
    reusable = CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1")
    missing = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(),
        resolver=StaticStreamingProtectionRequirementResolver({}),
    )
    decision = evaluate_cache_bypass(
        team=TEAM,
        request=request(),
        reuse=reusable,
        streaming_compatibility=missing,
    )

    assert decision.bypass_lookup and decision.bypass_population
    assert decision.reason == "streaming_incompatible"


def test_cache_bypass_decision_cannot_be_forged_and_is_request_bound():
    reusable = CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1")
    value = request()
    decision = evaluate_cache_bypass(team=TEAM, request=value, reuse=reusable)

    assert decision.matches(TEAM, value, reusable)
    value.messages[0].content = "changed"
    assert not decision.matches(TEAM, value, reusable)
    with pytest.raises(TypeError):
        CacheBypassDecision()
    with pytest.raises(TypeError):
        CacheBypassDecision(
            bypass_lookup=False,
            bypass_population=True,
        )


@pytest.mark.asyncio
async def test_invalid_or_cross_team_compatibility_evidence_bypasses_cache():
    reusable = CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1")
    other_request = request()
    other_decision = await evaluate_streaming_compatibility(
        team=OTHER_TEAM,
        request=other_request,
        resolver=StaticStreamingProtectionRequirementResolver(
            {OTHER_TEAM.team_id: requirement(required=False, team_id=OTHER_TEAM.team_id)}
        ),
    )
    cross_team = evaluate_cache_bypass(
        team=TEAM,
        request=request(),
        reuse=reusable,
        streaming_compatibility=other_decision,
    )
    malformed = evaluate_cache_bypass(
        team=TEAM,
        request=request(),
        reuse=reusable,
        streaming_compatibility=object(),
    )

    assert cross_team.bypass_lookup and cross_team.bypass_population
    assert malformed.bypass_lookup and malformed.bypass_population
    assert cross_team.reason == "streaming_incompatible"
    assert malformed.reason == "streaming_incompatible"


def test_bypass_decision_is_request_bound_but_reuse_classification_is_not():
    reuse = CacheReuseAssessment(TEAM.team_id, "reusable", "server", "v1")
    first = request()
    second = request()
    second.messages[0].content = "different workload"

    decision = evaluate_cache_bypass(team=TEAM, request=second, reuse=reuse)

    assert decision.reason == "no_bypass_required"
    assert decision.matches(TEAM, second, reuse)
    assert not decision.matches(TEAM, first, reuse)


@pytest.mark.asyncio
async def test_static_requirement_resolver_snapshots_caller_mapping():
    requirements = {TEAM.team_id: requirement(required=False)}
    trusted = StaticStreamingProtectionRequirementResolver(requirements)
    requirements.clear()

    decision = await evaluate_streaming_compatibility(
        team=TEAM,
        request=request(stream=True),
        resolver=trusted,
    )

    assert (decision.status, decision.reason) == (
        "compatible",
        "output_protection_not_required",
    )


@pytest.mark.asyncio
async def test_request_snapshot_honors_canonical_json_exact_byte_limit():
    payload = request().model_dump(mode="json", by_alias=True)
    payload["messages"][0]["content"] = ""
    overhead = len(_canonical_json_bytes(payload))
    payload["messages"][0]["content"] = "x" * (MAX_CACHE_IDENTITY_BYTES - overhead)
    exact = ChatCompletionRequest.model_validate(payload)
    assert len(_canonical_json_bytes(exact.model_dump(mode="json", by_alias=True))) == (
        MAX_CACHE_IDENTITY_BYTES
    )

    accepted = await evaluate_streaming_compatibility(
        team=TEAM,
        request=exact,
        resolver=resolver(requirement(required=False)),
    )
    payload["messages"][0]["content"] += "x"
    oversized = ChatCompletionRequest.model_validate(payload)
    rejected = await evaluate_streaming_compatibility(
        team=TEAM,
        request=oversized,
        resolver=resolver(requirement(required=False)),
    )

    assert accepted.status == "compatible"
    assert (rejected.status, rejected.reason) == ("required_failure", "invalid_request")
