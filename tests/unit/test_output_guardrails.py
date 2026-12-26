import json

import pytest

from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.output import (
    OutputProtectionError,
    OutputProtectionIdentity,
    OutputProtectionResult,
    _OutputRequestContext,
    protect_response,
)
from services.gateway.guardrails.pii import (
    PIICategory,
    PIIFinding,
    PIIProtectionMode,
    PIIProtectionPolicy,
    StaticPIIProtectionPolicyResolver,
)

TEAM = AuthenticatedTeam("team_a", "Team A", "key_a")


def policy(mode=PIIProtectionMode.MASK, categories=None):
    return PIIProtectionPolicy.create(
        team_id="team_a",
        mode=mode,
        categories=categories
        or frozenset(
            {
                PIICategory.EMAIL,
                PIICategory.PHONE,
                PIICategory.PAYMENT_CARD,
                PIICategory.AADHAAR,
            }
        ),
    )


def request(**changes):
    values = {
        "model": "gemini-model",
        "messages": [{"role": "user", "content": "synthetic prompt"}],
    }
    values.update(changes)
    return ChatCompletionRequest.model_validate(values)


def response(*contents, usage=None):
    return ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "gemini-model",
            "choices": [
                {
                    "index": index,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }
                for index, content in enumerate(contents)
            ],
            "usage": usage,
        }
    )


def tool_response(arguments):
    return ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "gemini-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": "lookup", "arguments": arguments},
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                }
            ],
        }
    )


def resolver(value=None):
    return StaticPIIProtectionPolicyResolver({"team_a": policy() if value is None else value})


@pytest.mark.asyncio
async def test_clean_response_preserves_metadata_and_usage():
    original = response(
        "A clean answer",
        usage={"prompt_tokens": 3, "completion_tokens": 4, "total_tokens": 7},
    )
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "clean"
    assert result.reason == "clean"
    assert result.protected_response == original
    assert result.protected_response.usage.total_tokens == 7


@pytest.mark.asyncio
async def test_masked_output_has_all_choices_protected_and_original_unchanged():
    original = response("Email alice@example.com", "Phone +1-2025550123")
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "masked"
    assert [choice.message.content for choice in result.protected_response.choices] == [
        "Email [EMAIL_REDACTED]",
        "Phone [PHONE_REDACTED]",
    ]
    assert original.choices[0].message.content == "Email alice@example.com"
    assert original.choices[1].message.content == "Phone +1-2025550123"


@pytest.mark.parametrize(
    ("text", "placeholder"),
    [
        ("synthetic card 4111111111111111", "[PAYMENT_CARD_REDACTED]"),
        ("synthetic ID 676921876376", "[AADHAAR_REDACTED]"),
    ],
)
@pytest.mark.asyncio
async def test_output_reuses_supported_card_and_aadhaar_detection(text, placeholder):
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response(text),
        resolver=resolver(),
    )

    assert result.status == "masked"
    assert placeholder in result.protected_response.choices[0].message.content


@pytest.mark.asyncio
async def test_detects_pii_in_a_later_choice_without_joining_choice_text():
    original = response("alice@", "example.com")
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "clean"
    assert result.findings == ()


@pytest.mark.asyncio
async def test_reject_mode_exposes_no_deliverable_response():
    original = response("alice@example.com")
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(policy(PIIProtectionMode.REJECT)),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_only_policy_enabled_categories_are_applied_to_output():
    email_only = PIIProtectionPolicy.create(
        team_id="team_a",
        mode=PIIProtectionMode.MASK,
        categories=frozenset({PIICategory.EMAIL}),
    )
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("Synthetic card 4111111111111111"),
        resolver=resolver(email_only),
    )

    assert result.status == "clean"
    assert result.protected_response.choices[0].message.content.endswith("4111111111111111")


@pytest.mark.asyncio
async def test_tool_call_arguments_with_pii_are_rejected_not_masked():
    original = ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "gemini-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "lookup",
                                    "arguments": '{"email":"alice@example.com"}',
                                },
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                }
            ],
        }
    )
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"
    assert result.protected_response is None
    assert (
        original.choices[0].message.tool_calls[0].function.arguments.endswith('alice@example.com"}')
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("id", "alice@example.com"),
        ("name", "alice@example.com"),
    ],
)
async def test_tool_call_names_and_identifiers_are_never_masked(field, value):
    call = {
        "id": "call_1",
        "type": "function",
        "function": {"name": "lookup", "arguments": '{"ok":true}'},
    }
    if field == "id":
        call["id"] = value
    elif field == "name":
        call["function"]["name"] = value
    else:
        call["function"]["name"] = value
    original = ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "gemini-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [call],
                    },
                }
            ],
        }
    )
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_escaped_pii_in_json_arguments_is_detected():
    original = ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "gemini-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "lookup",
                                    "arguments": r'{"email":"alice\u0040example.com"}',
                                },
                            }
                        ],
                    },
                }
            ],
        }
    )
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.findings


@pytest.mark.asyncio
async def test_duplicate_json_tool_argument_keys_fail_closed():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=tool_response(r'{"email":"alice\u0040example.com","email":"safe"}'),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response_format",
    [
        {"type": "json_object"},
        {
            "type": "json_schema",
            "json_schema": {"name": "payload", "schema": {"type": "object"}},
        },
    ],
)
async def test_schema_constrained_pii_is_rejected_not_masked(response_format):
    original = response('{"email":"alice@example.com"}')
    result = await protect_response(
        team=TEAM,
        request=request(response_format=response_format),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_json_content_without_schema_is_conservatively_not_masked():
    original = response('{"email":"alice@example.com"}')
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    [
        r'["alice\u0040example.com"]',
        r'{"nested":{"emails":["alice\u0040example.com"]}}',
        r'"alice\u0040example.com"',
    ],
)
async def test_pii_in_json_arrays_nested_objects_and_string_values_is_rejected(text):
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response(text),
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_json_escaped_pii_is_rejected_as_structured_output():
    original = response(r'{"email":"alice\u0040example.com"}')
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"


@pytest.mark.asyncio
async def test_sensitive_json_object_keys_are_scanned_after_unicode_decoding():
    original = response(r'{"alice\u0040example.com":"synthetic"}')
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.reason == "pii_found"


@pytest.mark.asyncio
async def test_duplicate_json_keys_with_escaped_pii_fail_closed():
    original = response(r'{"email":"alice\u0040example.com","email":"safe"}')
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    ['{"value":NaN}', '{"value":Infinity}', '{"value":-Infinity}', '{"value":1e10000}'],
)
async def test_nonstandard_json_constants_fail_closed(text):
    result = await protect_response(
        team=TEAM,
        request=request(response_format={"type": "json_object"}),
        response=response(text),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_malformed_structured_looking_text_fails_closed_without_json_mode():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response('{"email":"alice@example.com"'),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    [
        "[EMAIL_REDACTED]",
        "Before [EMAIL_REDACTED] after",
        "[EMAIL_REDACTED] [PHONE_REDACTED]",
    ],
)
async def test_supported_placeholders_remain_free_text(text):
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response(text),
        resolver=resolver(),
    )

    assert result.status == "clean"
    assert result.protected_response.choices[0].message.content == text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    [
        "[EMAIL_REDACTED]junk[1,2]",
        '[EMAIL_REDACTED],{"broken":',
        "[PHONE_REDACTED][",
    ],
)
async def test_placeholder_prefix_does_not_exempt_malformed_structured_text(text):
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response(text),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_malformed_required_json_fails_without_deliverable_response():
    original = response('{"email":')
    result = await protect_response(
        team=TEAM,
        request=request(response_format={"type": "json_object"}),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_json_object_response_format_requires_an_object():
    result = await protect_response(
        team=TEAM,
        request=request(response_format={"type": "json_object"}),
        response=response('["synthetic"]'),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_malformed_tool_arguments_fail_closed():
    original = ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "gemini-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": "lookup", "arguments": "{not-json"},
                            }
                        ],
                    },
                }
            ],
        }
    )
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "location",
    ["id", "model", "finish_reason"],
)
async def test_generated_client_visible_metadata_with_pii_is_rejected(location):
    original = response("clean")
    if location == "id":
        original.id = "alice@example.com"
    elif location == "model":
        original.model = "alice@example.com"
    else:
        original.choices[0].finish_reason = "alice@example.com"

    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "rejected"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_missing_policy_fails_closed():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("clean"),
        resolver=StaticPIIProtectionPolicyResolver({}),
    )

    assert result.status == "required_failure"
    assert result.reason == "missing_policy"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_unexpected_resolver_error_is_sanitized():
    class BrokenResolver:
        async def resolve(self, team_id):
            raise RuntimeError("alice@example.com")

    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("clean"),
        resolver=BrokenResolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unavailable_policy"
    assert "alice@example.com" not in repr(result)


@pytest.mark.asyncio
async def test_invalid_and_cross_team_resolver_snapshots_fail_closed():
    class Resolver:
        def __init__(self, value):
            self.value = value

        async def resolve(self, team_id):
            return self.value

    for snapshot, reason in (
        (object(), "invalid_policy"),
        (
            PIIProtectionPolicy.create(team_id="team_b", mode=PIIProtectionMode.MASK),
            "cross_team_policy",
        ),
    ):
        result = await protect_response(
            team=TEAM,
            request=request(),
            response=response("clean"),
            resolver=Resolver(snapshot),
        )
        assert result.status == "required_failure"
        assert result.reason == reason


@pytest.mark.asyncio
async def test_policy_snapshot_is_revalidated_after_resolver_returns():
    value = policy()
    object.__setattr__(value, "protection_identity", object())

    class Resolver:
        async def resolve(self, team_id):
            return value

    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("clean"),
        resolver=Resolver(),
    )
    assert result.status == "required_failure"
    assert result.reason == "invalid_policy"


@pytest.mark.asyncio
async def test_request_and_response_are_snapshotted_before_async_policy_resolution():
    original_request = request(
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "payload", "schema": {"type": "object"}},
        }
    )
    original_response = response('{"email":"alice@example.com"}')

    class MutatingResolver:
        async def resolve(self, team_id):
            original_request.response_format = {"type": "text"}
            original_response.choices[0].message.content = "clean"
            return policy()

    result = await protect_response(
        team=TEAM,
        request=original_request,
        response=original_response,
        resolver=MutatingResolver(),
    )
    assert result.status == "rejected"
    assert result.reason == "pii_found"


@pytest.mark.asyncio
async def test_mutating_original_response_does_not_change_returned_snapshot():
    original = response("Clean response")
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )
    original.choices[0].message.content = "alice@example.com"

    assert result.protected_response.choices[0].message.content == "Clean response"


@pytest.mark.asyncio
async def test_mutating_returned_response_does_not_change_result_snapshot():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("Clean response"),
        resolver=resolver(),
    )
    exposed = result.protected_response
    exposed.choices[0].message.content = "alice@example.com"

    assert result.protected_response.choices[0].message.content == "Clean response"


@pytest.mark.asyncio
async def test_nested_tool_response_mutation_does_not_change_result_snapshot():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=tool_response('{"ok":true}'),
        resolver=resolver(),
    )
    exposed = result.protected_response
    exposed.choices[0].message.tool_calls[0].function.arguments = '{"changed":true}'

    assert (
        result.protected_response.choices[0].message.tool_calls[0].function.arguments
        == '{"ok":true}'
    )


@pytest.mark.asyncio
async def test_mutated_invalid_request_context_fails_before_policy_resolution():
    original_request = request()
    original_request.temperature = float("nan")

    class UnusedResolver:
        async def resolve(self, team_id):
            raise AssertionError("invalid request context reached policy resolution")

    result = await protect_response(
        team=TEAM,
        request=original_request,
        response=response("clean"),
        resolver=UnusedResolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"
    assert result.protected_response is None


def test_direct_clean_result_rejects_sensitive_response():
    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "clean",
            "clean",
            (),
            response("alice@example.com"),
            policy(),
            request=request(),
        )


def test_direct_rejected_result_cannot_expose_response():
    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "rejected",
            "pii_found",
            (),
            response("clean"),
            policy(),
            request=request(),
        )


def test_direct_masked_result_rechecks_every_enabled_category():
    finding = PIIFinding(
        PIICategory.EMAIL,
        0,
        len("alice@example.com"),
        "choices[0].message.content",
        len("alice@example.com"),
    )
    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "masked",
            "masked",
            (finding,),
            response("alice@example.com"),
            policy(),
            request=request(),
        )


def test_direct_masked_result_rescans_categories_not_in_findings():
    finding = PIIFinding(
        PIICategory.EMAIL,
        0,
        len("alice@example.com"),
        "choices[0].message.content",
        len("alice@example.com"),
    )
    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "masked",
            "masked",
            (finding,),
            response("[EMAIL_REDACTED] 4111111111111111"),
            policy(),
            request=request(),
        )


def test_direct_masked_result_rejects_conflicting_request_and_context():
    finding = PIIFinding(
        PIICategory.EMAIL,
        0,
        len("alice@example.com"),
        "choices[0].message.content",
        len("alice@example.com"),
    )
    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "masked",
            "masked",
            (finding,),
            response("[EMAIL_REDACTED]"),
            policy(),
            request=request(response_format={"type": "json_object"}),
            _request_context=_OutputRequestContext(None),
        )


def test_direct_rejected_result_rejects_input_finding_location():
    finding = PIIFinding(PIICategory.EMAIL, 0, 17, "messages[0].content", 17)
    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "rejected",
            "pii_found",
            (finding,),
            None,
            policy(PIIProtectionMode.REJECT),
        )


@pytest.mark.asyncio
async def test_unicode_text_offsets_and_malformed_unicode_handling():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("🙂 alice@example.com"),
        resolver=resolver(),
    )
    assert result.status == "masked"
    assert result.findings[0].start == len("🙂 ")
    assert result.findings[0].end == len("🙂 alice@example.com")
    assert result.protected_response.choices[0].message.content == "🙂 [EMAIL_REDACTED]"

    malformed = response("bad \ud800 text")
    failed = await protect_response(
        team=TEAM,
        request=request(),
        response=malformed,
        resolver=resolver(),
    )
    assert failed.status == "required_failure"
    assert failed.reason == "unsupported_content"


@pytest.mark.asyncio
async def test_choice_count_and_aggregate_output_limits_are_bounded():
    exact_choices = response(*(["clean"] * 64))
    exact_result = await protect_response(
        team=TEAM,
        request=request(),
        response=exact_choices,
        resolver=resolver(),
    )
    assert exact_result.status == "clean"

    too_many = response(*(["clean"] * 65))
    count_result = await protect_response(
        team=TEAM,
        request=request(),
        response=too_many,
        resolver=resolver(),
    )
    assert count_result.status == "required_failure"
    assert count_result.reason == "output_too_large"

    large = response("x" * (64 * 1024 + 1))
    size_result = await protect_response(
        team=TEAM,
        request=request(),
        response=large,
        resolver=resolver(),
    )
    assert size_result.status == "required_failure"
    assert size_result.reason == "output_too_large"


@pytest.mark.asyncio
async def test_tool_call_count_has_its_own_standalone_bound():
    for count, expected in ((256, "clean"), (257, "required_failure")):
        calls = [
            {
                "id": f"call_{index}",
                "type": "function",
                "function": {"name": "lookup", "arguments": "{}"},
            }
            for index in range(count)
        ]
        value = ChatCompletionResponse.model_validate(
            {
                "id": "completion_1",
                "object": "chat.completion",
                "created": 1,
                "model": "gemini-model",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "tool_calls": calls},
                    }
                ],
            }
        )
        result = await protect_response(
            team=TEAM,
            request=request(),
            response=value,
            resolver=resolver(),
        )
        assert result.status == expected

    assert result.reason == "output_too_large"


@pytest.mark.asyncio
async def test_tool_text_exact_limit_and_one_over():
    fixed_bytes = len("call_1") + len("lookup")
    argument_bytes = 32 * 1024 - fixed_bytes
    exact = tool_response('"' + ("x" * (argument_bytes - 2)) + '"')
    exact_result = await protect_response(
        team=TEAM,
        request=request(),
        response=exact,
        resolver=resolver(),
    )
    assert exact_result.status == "clean"

    over = tool_response('"' + ("x" * (argument_bytes - 1)) + '"')
    over_result = await protect_response(
        team=TEAM,
        request=request(),
        response=over,
        resolver=resolver(),
    )
    assert over_result.status == "required_failure"
    assert over_result.reason == "output_too_large"


@pytest.mark.asyncio
async def test_exact_aggregate_text_limit_is_accepted():
    metadata_bytes = len("completion_1") + len("gemini-model") + len("stop")
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("x" * (64 * 1024 - metadata_bytes)),
        resolver=resolver(),
    )
    assert result.status == "clean"


@pytest.mark.asyncio
async def test_aggregate_text_limit_is_combined_across_choices():
    exact = response("x" * 32752, "x" * 32752)
    exact_result = await protect_response(
        team=TEAM,
        request=request(),
        response=exact,
        resolver=resolver(),
    )
    assert exact_result.status == "clean"

    over = response("x" * 32752, "x" * 32753)
    over_result = await protect_response(
        team=TEAM,
        request=request(),
        response=over,
        resolver=resolver(),
    )
    assert over_result.status == "required_failure"
    assert over_result.reason == "output_too_large"


@pytest.mark.asyncio
async def test_aggregate_utf8_limit_counts_encoded_bytes():
    metadata_bytes = len("completion_1") + len("gemini-model") + len("stop")
    exact_emoji_count = (64 * 1024 - metadata_bytes) // 4
    exact = await protect_response(
        team=TEAM,
        request=request(),
        response=response("🙂" * exact_emoji_count),
        resolver=resolver(),
    )
    assert exact.status == "clean"

    over = await protect_response(
        team=TEAM,
        request=request(),
        response=response("🙂" * (exact_emoji_count + 1)),
        resolver=resolver(),
    )
    assert over.status == "required_failure"
    assert over.reason == "output_too_large"


@pytest.mark.asyncio
async def test_serialized_response_limit_exact_and_one_over():
    def encoded_size(content):
        payload = response(content).model_dump(mode="json", by_alias=True)
        return len(
            json.dumps(
                payload,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        )

    target_bytes = 128 * 1024
    base_bytes = encoded_size("")
    extra_bytes = target_bytes - base_bytes
    slash_count, remainder = divmod(extra_bytes, 2)
    exact_content = "\\" * slash_count + "x" * remainder
    assert encoded_size(exact_content) == target_bytes

    exact = await protect_response(
        team=TEAM,
        request=request(),
        response=response(exact_content),
        resolver=resolver(),
    )
    assert exact.status == "clean"

    over = await protect_response(
        team=TEAM,
        request=request(),
        response=response(exact_content + "x"),
        resolver=resolver(),
    )
    assert over.status == "required_failure"
    assert over.reason == "output_too_large"


@pytest.mark.asyncio
async def test_final_mask_expansion_over_limit_is_rejected():
    metadata_bytes = len("completion_1") + len("gemini-model") + len("stop")
    content_limit = 64 * 1024 - metadata_bytes
    address = "a@b.co"
    original = response(" " * (content_limit - len(address)) + address)
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=original,
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "output_too_large"
    assert result.protected_response is None


@pytest.mark.asyncio
async def test_json_escaping_expansion_is_bounded_before_snapshot():
    metadata_bytes = len("completion_1") + len("gemini-model") + len("stop")
    escaped_text = "\\" * (64 * 1024 - metadata_bytes)
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response(escaped_text),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "output_too_large"


@pytest.mark.asyncio
async def test_tool_call_count_is_aggregated_across_choices():
    def make_choice(index, count):
        calls = [
            {
                "id": f"call_{index}_{call_index}",
                "type": "function",
                "function": {"name": "lookup", "arguments": "{}"},
            }
            for call_index in range(count)
        ]
        return {
            "index": index,
            "message": {"role": "assistant", "tool_calls": calls},
        }

    for second_count, expected in ((128, "clean"), (129, "required_failure")):
        value = ChatCompletionResponse.model_validate(
            {
                "id": "completion_1",
                "object": "chat.completion",
                "created": 1,
                "model": "gemini-model",
                "choices": [make_choice(0, 128), make_choice(1, second_count)],
            }
        )
        result = await protect_response(
            team=TEAM,
            request=request(),
            response=value,
            resolver=resolver(),
        )
        assert result.status == expected


@pytest.mark.asyncio
async def test_deep_json_output_fails_closed():
    content = "[" * 1100 + '"alice@example.com"' + "]" * 1100
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response(content),
        resolver=resolver(),
    )

    assert result.status == "required_failure"
    assert result.reason == "unsupported_content"


@pytest.mark.asyncio
async def test_empty_category_policy_is_not_silently_permitted():
    with pytest.raises(ValueError):
        PIIProtectionPolicy.create(
            team_id="team_a",
            mode=PIIProtectionMode.MASK,
            categories=frozenset(),
        )


def test_output_protection_identity_is_stable_and_bound_to_policy():
    first = OutputProtectionIdentity.derive(policy())
    second = OutputProtectionIdentity.derive(policy())
    changed = OutputProtectionIdentity.derive(policy(PIIProtectionMode.REJECT))

    assert first == second
    assert first != changed


@pytest.mark.asyncio
async def test_output_result_repr_and_error_do_not_expose_sensitive_content():
    result = await protect_response(
        team=TEAM,
        request=request(),
        response=response("alice@example.com"),
        resolver=resolver(
            PIIProtectionPolicy.create(
                team_id="team_a",
                mode=PIIProtectionMode.REJECT,
            )
        ),
    )
    assert "alice@example.com" not in repr(result)
    assert "alice@example.com" not in str(OutputProtectionError("pii_found"))
