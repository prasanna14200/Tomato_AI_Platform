import asyncio
import json

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import (
    MAX_CACHE_IDENTITY_BYTES,
    MAX_CACHE_IDENTITY_DEPTH,
    MAX_CACHE_IDENTITY_NODES,
    CacheIdentity,
    CacheIdentityError,
    PromptIdentity,
    _canonical_json_bytes,
)
from services.gateway.guardrails.input import (
    GuardrailInputDecision,
    evaluate_input_guardrails,
)
from services.gateway.guardrails.pii import (
    MAX_REQUEST_TEXT_BYTES,
    PIICategory,
    PIIFinding,
    PIIProtectionError,
    PIIProtectionMode,
    PIIProtectionPolicy,
    PIIProtectionResult,
)
from services.gateway.guardrails.policy import (
    GuardrailPolicySnapshot,
    StaticGuardrailPolicyResolver,
)
from services.gateway.providers.transport import build_payload
from services.gateway.routing.models import RoutingPolicy

TEAM = AuthenticatedTeam("team_a", "Team A", "key_a")
TARGET = ResolvedTarget("gemini", "gemini-2.0-flash")
ROUTING_POLICY = RoutingPolicy("cheapest", frozenset({"gemini", "groq"}))
PROMPT = PromptIdentity("assistant-system", "rev-4")
_UNSET = object()


def request(**changes):
    values = {
        "model": "auto",
        "messages": [{"role": "user", "content": "Synthetic cache prompt."}],
    }
    values.update(changes)
    return ChatCompletionRequest.model_validate(values)


def guardrail_policy(team_id="team_a", topics=("unsafe request",)):
    return GuardrailPolicySnapshot.create(
        team_id=team_id,
        source_version=1,
        blocked_topics=topics,
    )


def pii_policy(
    team_id="team_a",
    mode=PIIProtectionMode.MASK,
    categories=frozenset(PIICategory),
):
    return PIIProtectionPolicy.create(
        team_id=team_id,
        mode=mode,
        categories=categories,
    )


def pii_result(value, policy=_UNSET):
    selected_policy = pii_policy() if policy is _UNSET else policy
    return PIIProtectionResult("clean", "clean", (), value, selected_policy)


def identity(
    *,
    team=TEAM,
    target=TARGET,
    routing_policy=ROUTING_POLICY,
    prompt_identity=PROMPT,
    guardrail_policy_value=_UNSET,
    guardrail_decision=_UNSET,
    protected_request=_UNSET,
    input_policy=_UNSET,
    input_pii_result_value=_UNSET,
    output_policy=_UNSET,
):
    snapshot = guardrail_policy() if guardrail_policy_value is _UNSET else guardrail_policy_value
    if guardrail_decision is _UNSET:
        version = (
            snapshot.policy_version.value
            if type(snapshot) is GuardrailPolicySnapshot
            else "guardrail:v1:" + "0" * 64
        )
        decision = GuardrailInputDecision(True, "allowed", version)
    else:
        decision = guardrail_decision
    if input_pii_result_value is not _UNSET:
        protected_pii_result = input_pii_result_value
    elif type(protected_request) is PIIProtectionResult:
        protected_pii_result = protected_request
    else:
        selected_request = request() if protected_request is _UNSET else protected_request
        selected_policy = pii_policy(team.team_id) if input_policy is _UNSET else input_policy
        protected_pii_result = pii_result(selected_request, selected_policy)
    return CacheIdentity.derive(
        team=team,
        target=target,
        routing_policy=routing_policy,
        prompt_identity=prompt_identity,
        input_guardrail_policy=snapshot,
        input_guardrail_decision=decision,
        input_pii_result=protected_pii_result,
        output_pii_policy=(pii_policy(team.team_id) if output_policy is _UNSET else output_policy),
    )


def test_identical_trusted_contexts_produce_identical_identity():
    assert identity() == identity()


def test_identity_and_key_are_tenant_bound():
    other_team = AuthenticatedTeam("team_b", "Team B", "key_b")
    other_identity = identity(
        team=other_team,
        guardrail_policy_value=guardrail_policy("team_b"),
    )

    assert identity() != other_identity
    assert "team_a" in identity().key_for_namespace("tomato:m3:v1")
    assert "team_b" in other_identity.key_for_namespace("tomato:m3:v1")
    assert identity() == identity(
        team=AuthenticatedTeam("team_a", "Renamed display name", "different_key_id")
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("target", ResolvedTarget("groq", "llama-3.3-70b-versatile")),
        ("target", ResolvedTarget("gemini", "gemini-2.5-pro")),
        ("prompt_identity", PromptIdentity("assistant-system", "rev-5")),
        ("prompt_identity", PromptIdentity("different-prompt", "rev-4")),
        (
            "routing_policy",
            RoutingPolicy("quality", frozenset({"gemini", "groq"})),
        ),
        (
            "routing_policy",
            RoutingPolicy("cheapest", frozenset({"gemini"})),
        ),
        (
            "guardrail_policy_value",
            guardrail_policy(topics=("different restriction",)),
        ),
        (
            "input_policy",
            pii_policy(categories=frozenset({PIICategory.EMAIL})),
        ),
        (
            "output_policy",
            pii_policy(mode=PIIProtectionMode.REJECT),
        ),
        ("protected_request", request(temperature=0.75)),
    ],
)
def test_effective_context_changes_change_identity(field, value):
    assert identity() != identity(**{field: value})


def test_provider_and_model_are_overridden_from_request_by_trusted_target():
    first = identity()
    second = identity(target=ResolvedTarget("groq", "llama-3.3-70b-versatile"))
    explicitly_pinned = identity(
        protected_request=request(model=TARGET.model),
    )

    assert first != second
    assert first != explicitly_pinned
    assert "gemini-2.0-flash" not in first.key_for_namespace("tomato:m3:v1")


def test_explicit_requested_model_cannot_be_paired_with_another_target():
    with pytest.raises(CacheIdentityError) as error:
        identity(
            protected_request=request(model="gemini-2.0-flash"),
            target=ResolvedTarget("gemini", "gemini-2.5-pro"),
        )
    assert error.value.reason == "ineligible_context"


def test_allowed_input_decision_cannot_authorize_different_blocked_request():
    snapshot = guardrail_policy(topics=("blocked marker",))
    resolver = StaticGuardrailPolicyResolver({"team_a": snapshot})
    allowed_request = request(messages=[{"role": "user", "content": "ordinary text"}])
    blocked_request = request(messages=[{"role": "user", "content": "contains blocked marker"}])
    decision = asyncio.run(
        evaluate_input_guardrails(
            team=TEAM,
            request=allowed_request,
            resolver=resolver,
        )
    )
    clean_pii_result = pii_result(blocked_request, pii_policy())

    with pytest.raises(CacheIdentityError) as error:
        identity(
            guardrail_policy_value=snapshot,
            guardrail_decision=decision,
            input_pii_result_value=clean_pii_result,
        )
    assert error.value.reason == "ineligible_context"


def test_guardrail_policy_is_rechecked_against_response_format_content():
    snapshot = guardrail_policy(topics=("blocked marker",))
    schema_request = request(
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "result",
                "schema": {
                    "type": "object",
                    "description": "blocked marker",
                },
            },
        }
    )
    decision = GuardrailInputDecision(True, "allowed", snapshot.policy_version.value)

    with pytest.raises(CacheIdentityError) as error:
        identity(
            guardrail_policy_value=snapshot,
            guardrail_decision=decision,
            protected_request=schema_request,
        )
    assert error.value.reason == "ineligible_context"


def test_protected_request_not_an_unrelated_original_request_is_used():
    clean = request(messages=[{"role": "user", "content": "one"}])
    different = request(messages=[{"role": "user", "content": "two"}])

    assert identity(protected_request=clean) != identity(protected_request=different)


def test_message_order_whitespace_case_and_unicode_are_preserved():
    first = request(
        messages=[
            {"role": "system", "content": "Prompt A"},
            {"role": "user", "content": "café"},
        ]
    )
    reordered = request(
        messages=[
            {"role": "user", "content": "café"},
            {"role": "system", "content": "Prompt A"},
        ]
    )
    changed_text = request(
        messages=[
            {"role": "system", "content": "Prompt A"},
            {"role": "user", "content": "cafe\u0301"},
        ]
    )

    assert identity(protected_request=first) != identity(protected_request=reordered)
    assert identity(protected_request=first) != identity(protected_request=changed_text)
    assert identity(protected_request=request()) != identity(
        protected_request=request(messages=[{"role": "user", "content": "synthetic cache prompt."}])
    )


def test_json_mapping_insertion_order_does_not_change_effective_identity():
    first_schema = {
        "type": "object",
        "properties": {
            "alpha": {"type": "string"},
            "beta": {"type": "integer"},
        },
    }
    second_schema = {
        "properties": {
            "beta": {"type": "integer"},
            "alpha": {"type": "string"},
        },
        "type": "object",
    }
    first = request(
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "result", "schema": first_schema},
        }
    )
    second = request(
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "result", "schema": second_schema},
        }
    )

    assert identity(protected_request=first) == identity(protected_request=second)


def test_json_schema_response_format_details_change_identity():
    base = {
        "type": "json_schema",
        "json_schema": {
            "name": "result",
            "schema": {"type": "object", "properties": {"ok": {"type": "boolean"}}},
            "strict": False,
        },
    }
    changed_name = {
        **base,
        "json_schema": {**base["json_schema"], "name": "other"},
    }
    changed_schema = {
        **base,
        "json_schema": {
            **base["json_schema"],
            "schema": {"type": "object", "properties": {"value": {"type": "string"}}},
        },
    }
    changed_strict = {
        **base,
        "json_schema": {**base["json_schema"], "strict": True},
    }

    baseline_identity = identity(protected_request=request(response_format=base))
    for changed in (changed_name, changed_schema, changed_strict):
        assert baseline_identity != identity(protected_request=request(response_format=changed))


def test_omitted_and_explicit_null_values_follow_transport_semantics():
    omitted = request()
    explicit_null = request(temperature=None, top_p=None, response_format=None)
    explicit_nonstreaming = request(stream=False)

    assert identity(protected_request=omitted) == identity(protected_request=explicit_null)
    assert identity(protected_request=omitted) == identity(protected_request=explicit_nonstreaming)


def test_pii_snapshot_and_original_request_produce_same_effective_provider_payload():
    original = request(
        messages=[
            {"role": "system", "content": "synthetic policy"},
            {"role": "user", "content": "synthetic prompt"},
        ],
        temperature=0.4,
        response_format={"type": "json_object"},
    )
    protected_snapshot = pii_result(original).protected_request

    assert build_payload(original, model=TARGET.model, streaming=False) == build_payload(
        protected_snapshot,
        model=TARGET.model,
        streaming=False,
    )


def test_empty_tool_fields_are_distinguished_as_serialized_request_values():
    omitted = identity()
    empty_tools = identity(protected_request=request(tools=[]))
    empty_tool_calls = identity(
        protected_request=request(
            messages=[
                {
                    "role": "assistant",
                    "content": "synthetic response context",
                    "tool_calls": [],
                }
            ]
        )
    )

    assert omitted != empty_tools
    assert omitted != empty_tool_calls


@pytest.mark.parametrize(
    "changes",
    [
        {"temperature": 0.2},
        {"top_p": 0.7},
        {"max_tokens": 22},
        {"max_completion_tokens": 23},
        {"response_format": {"type": "json_object"}},
    ],
)
def test_supported_generation_parameters_are_bound(changes):
    assert identity() != identity(protected_request=request(**changes))


def test_negative_zero_is_not_rounded_or_collapsed():
    negative_zero = identity(protected_request=request(temperature=-0.0))
    positive_zero = identity(protected_request=request(temperature=0.0))

    assert negative_zero != positive_zero
    assert _canonical_json_bytes({"temperature": -0.0}) != _canonical_json_bytes(
        {"temperature": 0.0}
    )


@pytest.mark.parametrize(
    "extra",
    [
        {"n": 2},
        {"stop": ["END"]},
        {"seed": 12},
        {"frequency_penalty": 0.1},
        {"presence_penalty": 0.1},
    ],
)
def test_generation_fields_absent_from_schema_are_not_invented(extra):
    with pytest.raises(ValueError):
        request(**extra)


def test_streaming_and_tool_bearing_requests_are_not_reusable():
    tool_request = request(
        tools=[
            {
                "type": "function",
                "function": {
                    "name": "lookup",
                    "parameters": {"type": "object"},
                },
            }
        ],
        tool_choice="auto",
    )

    with pytest.raises(CacheIdentityError) as stream_error:
        identity(protected_request=request(stream=True))
    assert stream_error.value.reason == "ineligible_context"

    with pytest.raises(CacheIdentityError) as tool_error:
        identity(protected_request=tool_request)
    assert tool_error.value.reason == "ineligible_context"


def test_tool_messages_and_assistant_tool_calls_are_not_reusable():
    tool_message = request(
        messages=[
            {"role": "user", "content": "synthetic"},
            {"role": "tool", "tool_call_id": "call_1", "content": "result"},
        ]
    )

    with pytest.raises(CacheIdentityError):
        identity(protected_request=tool_message)


def test_input_with_detected_pii_is_not_reusable():
    original = "alice@example.com"
    finding = PIIFinding(
        PIICategory.EMAIL,
        0,
        len(original),
        "messages[0].content",
        len(original),
    )
    protected = request(messages=[{"role": "user", "content": "[EMAIL_REDACTED]"}])
    result = PIIProtectionResult(
        "masked",
        "masked",
        (finding,),
        protected,
        pii_policy(),
    )
    snapshot = guardrail_policy()
    decision = GuardrailInputDecision(True, "allowed", snapshot.policy_version.value)

    with pytest.raises(CacheIdentityError) as error:
        CacheIdentity.derive(
            team=TEAM,
            target=TARGET,
            routing_policy=ROUTING_POLICY,
            prompt_identity=PROMPT,
            input_guardrail_policy=snapshot,
            input_guardrail_decision=decision,
            input_pii_result=result,
            output_pii_policy=pii_policy(),
        )
    assert error.value.reason == "ineligible_context"


def test_blocked_or_mismatched_guardrail_decision_fails_closed():
    snapshot = guardrail_policy()
    blocked = GuardrailInputDecision(False, "blocked_topic", snapshot.policy_version.value)
    mismatched = GuardrailInputDecision(True, "allowed", "guardrail:v1:" + "0" * 64)

    for decision in (blocked, mismatched):
        with pytest.raises(CacheIdentityError):
            identity(
                guardrail_policy_value=snapshot,
                guardrail_decision=decision,
            )


@pytest.mark.parametrize("missing", ["prompt", "guardrail", "pii", "output", "routing"])
def test_missing_required_trusted_context_fails_closed(missing):
    values = {
        "prompt_identity": PROMPT,
        "guardrail_policy_value": guardrail_policy(),
        "output_policy": pii_policy(),
        "routing_policy": ROUTING_POLICY,
    }
    field = {
        "prompt": "prompt_identity",
        "guardrail": "guardrail_policy_value",
        "pii": "input_pii_result_value",
        "output": "output_policy",
        "routing": "routing_policy",
    }[missing]
    values[field] = (
        PIIProtectionResult("required_failure", "missing_policy", (), None, None)
        if missing == "pii"
        else None
    )

    with pytest.raises(CacheIdentityError):
        identity(**values)


def test_all_duplicate_team_identifiers_are_cross_checked():
    with pytest.raises(CacheIdentityError) as error:
        identity(
            guardrail_policy_value=guardrail_policy("team_b"),
        )
    assert error.value.reason == "cross_team_context"

    with pytest.raises(CacheIdentityError) as error:
        identity(output_policy=pii_policy("team_b"))
    assert error.value.reason == "cross_team_context"

    with pytest.raises(CacheIdentityError) as error:
        identity(input_policy=pii_policy("team_b"))
    assert error.value.reason == "cross_team_context"


def test_explicitly_empty_input_restrictions_change_identity():
    unrestricted = guardrail_policy(topics=())

    assert unrestricted.explicitly_empty
    assert identity(guardrail_policy_value=unrestricted) != identity()


@pytest.mark.parametrize(
    "target",
    [
        ResolvedTarget("Gemini", "gemini-2.0-flash"),
        ResolvedTarget("gemini\n", "gemini-2.0-flash"),
        ResolvedTarget("gemini", " auto "),
        ResolvedTarget("gemini", "model\ninjected"),
    ],
)
def test_invalid_or_nonconcrete_resolved_targets_fail_closed(target):
    with pytest.raises(CacheIdentityError):
        identity(target=target)


def test_target_identifier_larger_than_canonical_budget_fails_closed():
    target = ResolvedTarget("gemini", "x" * (MAX_CACHE_IDENTITY_BYTES + 1))

    with pytest.raises(CacheIdentityError) as error:
        identity(target=target)
    assert error.value.reason == "identity_too_large"


def test_stage_54_request_text_boundary_is_revalidated_without_truncation():
    exact_request = request(
        messages=[
            {
                "role": "user",
                "content": "x" * (MAX_REQUEST_TEXT_BYTES - len("auto")),
            }
        ]
    )
    exact_result = pii_result(exact_request)

    assert type(identity(input_pii_result_value=exact_result)) is CacheIdentity

    over_request = request(
        messages=[
            {
                "role": "user",
                "content": "x" * (MAX_REQUEST_TEXT_BYTES - len("auto") + 1),
            }
        ]
    )
    with pytest.raises(PIIProtectionError):
        pii_result(over_request)


def test_prompt_identity_is_required_and_validated():
    with pytest.raises(CacheIdentityError) as missing:
        identity(prompt_identity=None)
    assert missing.value.reason == "missing_prompt_identity"

    for args in (
        ("", "v1"),
        ("prompt", ""),
        ("prompt\n", "v1"),
        ("prompt\ud800", "v1"),
        ("prompt", "v" * 129),
        (object(), "v1"),
    ):
        with pytest.raises(ValueError):
            PromptIdentity(*args)


def test_canonical_json_sorts_mappings_but_preserves_arrays_and_text():
    assert _canonical_json_bytes({"b": 2, "a": 1}) == _canonical_json_bytes({"a": 1, "b": 2})
    assert _canonical_json_bytes(["first", "second"]) != _canonical_json_bytes(["second", "first"])
    assert _canonical_json_bytes(" Hello ") != _canonical_json_bytes("hello")
    assert _canonical_json_bytes("é") != _canonical_json_bytes("e\u0301")


@pytest.mark.parametrize(
    "value",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
        "lone surrogate \ud800",
        object(),
        {1: "non-string object key"},
        (1, 2),
    ],
)
def test_canonical_json_rejects_nonfinite_malformed_or_unsupported_values(value):
    with pytest.raises(CacheIdentityError):
        _canonical_json_bytes({"value": value})


def test_canonical_json_rejects_deep_or_cyclic_values():
    exact_depth = "leaf"
    for _ in range(MAX_CACHE_IDENTITY_DEPTH):
        exact_depth = [exact_depth]
    assert _canonical_json_bytes(exact_depth)

    over_depth = [exact_depth]
    with pytest.raises(CacheIdentityError) as depth_error:
        _canonical_json_bytes(over_depth)
    assert depth_error.value.reason == "identity_too_large"

    cyclic = []
    cyclic.append(cyclic)
    with pytest.raises(CacheIdentityError):
        _canonical_json_bytes(cyclic)


def test_canonical_json_node_limit_accepts_exact_and_rejects_one_over():
    exact = [0] * (MAX_CACHE_IDENTITY_NODES - 1)
    over = [0] * MAX_CACHE_IDENTITY_NODES

    assert _canonical_json_bytes(exact)
    with pytest.raises(CacheIdentityError) as error:
        _canonical_json_bytes(over)
    assert error.value.reason == "identity_too_large"


def test_canonical_byte_limit_accepts_exact_and_rejects_one_over():
    base = len(
        json.dumps(
            {"value": ""},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    )
    exact = "x" * (MAX_CACHE_IDENTITY_BYTES - base)
    over = exact + "x"

    assert len(_canonical_json_bytes({"value": exact})) == MAX_CACHE_IDENTITY_BYTES
    with pytest.raises(CacheIdentityError) as error:
        _canonical_json_bytes({"value": over})
    assert error.value.reason == "identity_too_large"

    escaped = '"' * (MAX_CACHE_IDENTITY_BYTES // 2)
    with pytest.raises(CacheIdentityError) as escaped_error:
        _canonical_json_bytes({"value": escaped})
    assert escaped_error.value.reason == "identity_too_large"


def test_canonical_json_keeps_integer_and_float_representations_distinct():
    assert _canonical_json_bytes({"value": 1}) != _canonical_json_bytes({"value": 1.0})


def test_cache_key_namespace_is_fixed_and_namespace_input_is_validated():
    value = identity()
    key = value.key_for_namespace("tomato:m3:v1")

    assert key.startswith("tomato:m3:v1:cache:{team:team_a}:completion:")
    assert value.value not in repr(value)
    for namespace in ("", "cache", "tomato:bad namespace:v1", "tomato:{team:x}:v1"):
        with pytest.raises(CacheIdentityError):
            value.key_for_namespace(namespace)


def test_direct_cache_identity_construction_validates_version_team_and_digest():
    for args in (
        ("team_a", "cache:v2:" + "a" * 64, 1),
        ("team_a", "cache:v1:" + "A" * 64, 1),
        ("bad:team", "cache:v1:" + "a" * 64, 1),
        ("team_a", "cache:v1:" + "a" * 64, 2),
        ("team_a", "cache:v1:" + "a" * 64, True),
    ):
        with pytest.raises(CacheIdentityError):
            CacheIdentity(*args)


def test_cache_identity_revalidates_its_owned_fields_when_used():
    value = identity()
    object.__setattr__(value, "digest", "x" * 64)

    with pytest.raises(CacheIdentityError):
        _ = value.value
    with pytest.raises(CacheIdentityError):
        value.key_for_namespace("tomato:m3:v1")


def test_identity_key_repr_and_errors_do_not_expose_prompt_or_credentials():
    raw_prompt = "raw confidential prompt sample"
    secret = "synthetic-secret-credential"
    result = identity(
        team=AuthenticatedTeam("team_a", "Team A", secret),
        protected_request=request(messages=[{"role": "user", "content": raw_prompt}]),
    )

    assert raw_prompt not in repr(result)
    assert secret not in repr(result)
    assert raw_prompt not in result.key_for_namespace("tomato:m3:v1")
    assert secret not in result.key_for_namespace("tomato:m3:v1")
    with pytest.raises(CacheIdentityError) as error:
        identity(prompt_identity=None)
    assert raw_prompt not in str(error.value)
    assert secret not in str(error.value)


def test_identity_derivation_does_not_mutate_original_request():
    original = request()
    result = pii_result(original)
    before = original.model_dump(mode="json", by_alias=True)

    first = CacheIdentity.derive(
        team=TEAM,
        target=TARGET,
        routing_policy=ROUTING_POLICY,
        prompt_identity=PROMPT,
        input_guardrail_policy=guardrail_policy(),
        input_guardrail_decision=GuardrailInputDecision(
            True,
            "allowed",
            guardrail_policy().policy_version.value,
        ),
        input_pii_result=result,
        output_pii_policy=pii_policy(),
    )
    original.messages[0].content = "mutated by caller"
    second = CacheIdentity.derive(
        team=TEAM,
        target=TARGET,
        routing_policy=ROUTING_POLICY,
        prompt_identity=PROMPT,
        input_guardrail_policy=guardrail_policy(),
        input_guardrail_decision=GuardrailInputDecision(
            True,
            "allowed",
            guardrail_policy().policy_version.value,
        ),
        input_pii_result=result,
        output_pii_policy=pii_policy(),
    )

    assert original.model_dump(mode="json", by_alias=True) != before
    assert first == second


def test_mutated_authenticated_identifiers_fail_closed():
    bad_team_id = AuthenticatedTeam("team_a", "Team A", "key_a")
    object.__setattr__(bad_team_id, "team_id", "team\n")
    bad_key_id = AuthenticatedTeam("team_a", "Team A", "key_a")
    object.__setattr__(bad_key_id, "key_id", "key\n")
    context = {
        "input_pii_result_value": pii_result(request()),
        "output_policy": pii_policy(),
    }

    for team in (bad_team_id, bad_key_id):
        with pytest.raises(CacheIdentityError):
            identity(team=team, **context)


def test_mutated_policy_and_routing_snapshots_fail_closed():
    changed_guardrail = guardrail_policy()
    object.__setattr__(changed_guardrail, "blocked_topics", ("changed topic",))

    pii_input_policy = pii_policy()
    result = pii_result(request(), pii_input_policy)
    object.__setattr__(
        pii_input_policy,
        "categories",
        frozenset({PIICategory.EMAIL}),
    )

    output_policy = pii_policy()
    object.__setattr__(
        output_policy,
        "categories",
        frozenset({PIICategory.EMAIL}),
    )

    invalid_routing_policy = RoutingPolicy("cheapest", frozenset({"gemini"}))
    object.__setattr__(invalid_routing_policy, "allowed_providers", ["gemini"])

    cases = (
        {"guardrail_policy_value": changed_guardrail},
        {"input_pii_result_value": result},
        {"output_policy": output_policy},
        {"routing_policy": invalid_routing_policy},
    )
    for overrides in cases:
        with pytest.raises(CacheIdentityError):
            identity(**overrides)


def test_empty_enabled_pii_category_policy_is_not_accepted_as_clean():
    with pytest.raises(ValueError):
        pii_policy(categories=frozenset())


def test_fallback_target_identity_differs_from_primary_target():
    primary = identity(target=ResolvedTarget("gemini", "gemini-2.0-flash"))
    fallback = identity(target=ResolvedTarget("groq", "llama-3.3-70b-versatile"))

    assert primary != fallback


def test_successful_identity_has_no_cache_eligibility_authority():
    value = identity()

    assert type(value) is CacheIdentity
    assert not hasattr(value, "eligible")
    assert not hasattr(value, "lookup")
    assert not hasattr(value, "populate")
