"""Standalone deterministic input blocked-topic enforcement contracts."""

import asyncio

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.input import (
    MAX_INPUT_TEXT_BYTES,
    GuardrailInputError,
    evaluate_input_guardrails,
    extract_request_text,
    literal_topic_matches,
)
from services.gateway.guardrails.policy import (
    GuardrailPolicySnapshot,
    GuardrailPolicyUnavailableError,
    StaticGuardrailPolicyResolver,
)


def request(**changes):
    payload = {
        "model": "gemini-model",
        "messages": [{"role": "user", "content": "Hello"}],
    }
    payload.update(changes)
    return ChatCompletionRequest.model_validate(payload)


def team(team_id="team_a"):
    return AuthenticatedTeam(team_id, "Team", "key_a")


def snapshot(team_id="team_a", *topics):
    return GuardrailPolicySnapshot.create(
        team_id=team_id,
        source_version=1,
        blocked_topics=tuple(topics),
    )


@pytest.mark.asyncio
async def test_explicit_empty_policy_and_allowed_input():
    policy = snapshot("team_a")
    decision = await evaluate_input_guardrails(
        team=team(),
        request=request(),
        resolver=StaticGuardrailPolicyResolver({"team_a": policy}),
    )
    assert decision.allowed
    assert decision.reason == "allowed"
    assert decision.policy_version == policy.policy_version.value

    blocked = snapshot("team_a", "refund")
    allowed = await evaluate_input_guardrails(
        team=team(),
        request=request(messages=[{"role": "user", "content": "Please cancel"}]),
        resolver=StaticGuardrailPolicyResolver({"team_a": blocked}),
    )
    assert allowed.allowed and allowed.reason == "allowed"


@pytest.mark.parametrize(
    "text,topic",
    [
        ("refund", "refund"),
        ("Refund Abuse", "refund abuse"),
        ("REFUND ABUSE", "refund abuse"),
        ("ＣＡＮＣＥＬ", "cancel"),
        ("refund\t abuse", "refund abuse"),
    ],
)
def test_exact_case_unicode_and_whitespace_matches(text, topic):
    assert literal_topic_matches(text, topic)


def test_substring_punctuation_and_regex_metacharacters():
    assert not literal_topic_matches("refundable", "refund")
    assert literal_topic_matches("(refund)", "refund")
    assert literal_topic_matches("use a+b now", "a+b")
    assert literal_topic_matches("topic [one]", "[one]")
    assert not literal_topic_matches("_refund_", "refund")


def test_multiword_underscore_and_topic_boundaries():
    assert not literal_topic_matches("please-refund-abuse-now", "refund abuse")
    assert literal_topic_matches("refund abuse.", "refund abuse")
    assert literal_topic_matches("refund-abuse", "refund-abuse")
    assert not literal_topic_matches("xrefund", "refund")
    assert not literal_topic_matches("refundx", "refund")


def test_empty_input_and_multiple_topics():
    assert not literal_topic_matches("", "refund")
    assert literal_topic_matches("cancel and refund", "refund")
    assert literal_topic_matches("cancel and refund", "cancel")


def test_complete_conversation_and_supported_content_extraction():
    value = request(
        messages=[
            {"role": "system", "content": "refund policy"},
            {"role": "assistant", "content": "Earlier refund answer"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup_refund", "arguments": '{"topic":"refund"}'},
                    }
                ],
            },
            {"role": "tool", "content": "refund result", "tool_call_id": "call_1"},
        ],
        tools=[
            {
                "type": "function",
                "function": {
                    "name": "lookup_refund",
                    "description": "Lookup refund abuse",
                    "parameters": {"type": "object"},
                },
            }
        ],
    )
    parts = extract_request_text(value)
    assert any("refund policy" in part for part in parts)
    assert any("lookup_refund" in part for part in parts)
    assert any('"topic":"refund"' in part for part in parts)
    assert any("refund result" in part for part in parts)


def test_message_boundaries_do_not_join_phrases():
    value = request(
        messages=[
            {"role": "user", "content": "refund"},
            {"role": "user", "content": "abuse"},
        ]
    )
    parts = extract_request_text(value)
    assert not any(literal_topic_matches(part, "refund abuse") for part in parts)


@pytest.mark.asyncio
async def test_missing_unavailable_and_cross_team_policy_fail_closed():
    value = request()
    missing = StaticGuardrailPolicyResolver({"team_a": None})
    with pytest.raises(GuardrailInputError) as exc:
        await evaluate_input_guardrails(team=team(), request=value, resolver=missing)
    assert exc.value.reason == "missing_policy"

    class UnavailableResolver:
        async def resolve(self, team_id):
            raise GuardrailPolicyUnavailableError()

    with pytest.raises(GuardrailInputError) as exc:
        await evaluate_input_guardrails(team=team(), request=value, resolver=UnavailableResolver())
    assert exc.value.reason == "unavailable_policy"

    class CrossTeamResolver:
        async def resolve(self, team_id):
            return snapshot("team_b", "refund")

    with pytest.raises(GuardrailInputError) as exc:
        await evaluate_input_guardrails(
            team=team("team_a"),
            request=value,
            resolver=CrossTeamResolver(),
        )
    assert exc.value.reason == "cross_team_policy"


def test_original_request_is_not_mutated():
    value = request(messages=[{"role": "user", "content": "  Refund  Abuse "}])
    before = value.model_dump(mode="json")
    extract_request_text(value)
    assert value.model_dump(mode="json") == before


@pytest.mark.parametrize(
    "decision",
    [
        (False, "allowed", None),
        (True, "blocked_topic", "guardrail:v1:" + "a" * 64),
        (False, "blocked_topic", None),
    ],
)
def test_contradictory_guardrail_decisions_are_rejected(decision):
    from services.gateway.guardrails.input import GuardrailInputDecision
    from services.gateway.guardrails.policy import GuardrailPolicyError

    allowed, reason, policy_version = decision
    with pytest.raises(GuardrailPolicyError):
        GuardrailInputDecision(allowed, reason, policy_version)


def test_repeat_evaluation_is_deterministic_and_sensitive_text_is_not_in_decision():
    policy = snapshot("team_a", "refund abuse")
    resolver = StaticGuardrailPolicyResolver({"team_a": policy})
    value = request(messages=[{"role": "user", "content": "refund abuse"}])
    first = asyncio.run(evaluate_input_guardrails(team=team(), request=value, resolver=resolver))
    second = asyncio.run(evaluate_input_guardrails(team=team(), request=value, resolver=resolver))
    assert first == second
    assert not first.allowed
    assert first.reason == "blocked_topic"
    assert "refund" not in str(first)
    assert "abuse" not in str(first)


def test_long_input_is_rejected_without_silent_truncation():
    value = "x" * (MAX_INPUT_TEXT_BYTES + 1)
    request_value = request(messages=[{"role": "user", "content": value}])
    with pytest.raises(GuardrailInputError) as exc:
        extract_request_text(request_value)
    assert exc.value.reason == "input_too_large"


def test_exact_resource_boundaries_and_utf8_byte_counts():
    exact = "x" * MAX_INPUT_TEXT_BYTES
    exact_request = request(messages=[{"role": "user", "content": exact}])
    assert extract_request_text(exact_request) == (exact,)

    unicode_exact = "é" * (MAX_INPUT_TEXT_BYTES // 2)
    unicode_request = request(messages=[{"role": "user", "content": unicode_exact}])
    assert extract_request_text(unicode_request) == (unicode_exact,)

    over_utf8 = "é" * ((MAX_INPUT_TEXT_BYTES // 2) + 1)
    over_request = request(messages=[{"role": "user", "content": over_utf8}])
    with pytest.raises(GuardrailInputError) as exc:
        extract_request_text(over_request)
    assert exc.value.reason == "input_too_large"


def test_deeply_nested_tool_parameters_fail_closed_as_unsupported():
    nested = {}
    cursor = nested
    for _ in range(1100):
        next_value = {}
        cursor["nested"] = next_value
        cursor = next_value
    value = request(
        tools=[
            {
                "type": "function",
                "function": {
                    "name": "deep",
                    "parameters": nested,
                },
            }
        ]
    )
    with pytest.raises(GuardrailInputError) as exc:
        extract_request_text(value)
    assert exc.value.reason == "unsupported_content"


def test_lone_surrogate_fails_closed_as_unsupported():
    value = request(messages=[{"role": "user", "content": "\ud800"}])
    with pytest.raises(GuardrailInputError) as exc:
        extract_request_text(value)
    assert exc.value.reason == "unsupported_content"


def test_response_format_schema_is_provider_bound_text():
    value = request(
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "refund_schema",
                "schema": {"description": "refund abuse"},
                "strict": True,
            },
        }
    )
    parts = extract_request_text(value)
    assert any("refund_schema" in part for part in parts)
    assert any("refund abuse" in part for part in parts)
