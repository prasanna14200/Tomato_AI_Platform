"""Standalone deterministic PII detection and protection contracts."""

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.pii import (
    PIICategory,
    PIIFinding,
    PIIProtectionError,
    PIIProtectionIdentity,
    PIIProtectionMode,
    PIIProtectionPolicy,
    PIIProtectionResult,
    StaticPIIProtectionPolicyResolver,
    protect_request,
)


def request(**changes):
    payload = {
        "model": "gemini-model",
        "messages": [{"role": "user", "content": "Hello"}],
    }
    payload.update(changes)
    return ChatCompletionRequest.model_validate(payload)


def policy(mode=PIIProtectionMode.MASK, categories=None):
    return PIIProtectionPolicy.create(
        team_id="team_a",
        mode=mode,
        categories=(
            categories
            if categories is not None
            else frozenset(
                {
                    PIICategory.EMAIL,
                    PIICategory.PHONE,
                    PIICategory.PAYMENT_CARD,
                    PIICategory.AADHAAR,
                }
            )
        ),
    )


@pytest.mark.asyncio
async def test_clean_input():
    value = request(messages=[{"role": "user", "content": "Hello world"}])
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "clean"
    assert result.reason == "clean"
    assert result.findings == ()
    assert result.protected_request == value


@pytest.mark.asyncio
async def test_email_detection_and_exact_masking():
    value = request(messages=[{"role": "user", "content": "Email alice@example.com now"}])
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "masked"
    assert result.findings[0].category is PIICategory.EMAIL
    assert result.findings[0].start == 6
    assert result.findings[0].end == 23
    assert result.protected_request.messages[0].content == "Email [EMAIL_REDACTED] now"
    assert value.messages[0].content == "Email alice@example.com now"


@pytest.mark.asyncio
async def test_supported_phone_formats():
    for text in ("+91 9876543210", "9876543210", "+1-2025550123"):
        result = await protect_request(
            team=AuthenticatedTeam("team_a", "Team A", "key_a"),
            request=request(messages=[{"role": "user", "content": text}]),
            resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
        )
        assert result.status == "masked"
        assert result.findings
        assert all(item.category is PIICategory.PHONE for item in result.findings)


@pytest.mark.asyncio
async def test_card_luhn_and_invalid_card():
    valid = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(messages=[{"role": "user", "content": "4111 1111 1111 1111"}]),
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    invalid = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(messages=[{"role": "user", "content": "4111 1111 1111 1112"}]),
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert valid.status == "masked"
    assert invalid.status == "clean"


@pytest.mark.asyncio
async def test_aadhaar_format_and_checksum():
    from services.gateway.guardrails.pii import _verhoeff_valid

    invalid_format = "1234 5678 9012"
    assert not _verhoeff_valid("123456789012")
    assert not _verhoeff_valid(invalid_format.replace(" ", ""))

    synthetic = "676921876376"
    valid = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(messages=[{"role": "user", "content": synthetic}]),
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert valid.status == "masked"
    assert valid.protected_request.messages[0].content == "[AADHAAR_REDACTED]"


@pytest.mark.asyncio
async def test_multiple_findings_ordered_and_masked():
    value = request(
        messages=[{"role": "user", "content": "mail alice@example.com card 4111111111111111"}]
    )
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "masked"
    assert [item.category for item in result.findings] == [
        PIICategory.EMAIL,
        PIICategory.PAYMENT_CARD,
    ]
    assert "alice@example.com" not in result.protected_request.messages[0].content
    assert "4111111111111111" not in result.protected_request.messages[0].content


@pytest.mark.asyncio
async def test_reject_mode_no_provider_request():
    value = request(messages=[{"role": "user", "content": "alice@example.com"}])
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy(PIIProtectionMode.REJECT)}),
    )
    assert result.status == "rejected"
    assert result.reason == "pii_found"
    assert result.protected_request is None
    assert all("@" not in str(item) for item in result.findings)


@pytest.mark.asyncio
async def test_structured_tool_content_is_rejected_not_masked():
    value = request(
        messages=[
            {
                "role": "assistant",
                "content": None,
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
            }
        ],
    )
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "rejected"
    assert result.protected_request is None


@pytest.mark.asyncio
async def test_valid_json_escaped_email_in_tool_arguments_is_rejected():
    encoded = r'{"email":"alice\u0040example.com"}'
    value = request(
        messages=[
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": encoded},
                    }
                ],
            }
        ]
    )
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "rejected"
    finding = next(
        item
        for item in result.findings
        if item.field_location == "messages[0].tool_calls[0].function.arguments"
    )
    assert (finding.start, finding.end, finding.source_length) == (0, len(encoded), len(encoded))


@pytest.mark.asyncio
async def test_sensitive_structured_identifiers_are_rejected_not_masked():
    cases = (
        (
            request(
                messages=[
                    {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "alice@example.com",
                                "type": "function",
                                "function": {"name": "lookup", "arguments": "{}"},
                            }
                        ],
                    }
                ]
            ),
            "messages[0].tool_calls[0].id",
        ),
        (
            request(
                messages=[
                    {"role": "assistant", "content": "Call the tool"},
                    {
                        "role": "tool",
                        "content": "safe result",
                        "tool_call_id": "alice@example.com",
                    },
                ]
            ),
            "messages[1].tool_call_id",
        ),
        (
            request(
                messages=[{"role": "user", "content": "Use the tool"}],
                tools=[{"type": "function", "function": {"name": "alice@example.com"}}],
                tool_choice={
                    "type": "function",
                    "function": {"name": "alice@example.com"},
                },
            ),
            "tool_choice.function.name",
        ),
    )
    resolver = StaticPIIProtectionPolicyResolver({"team_a": policy()})
    for value, expected_location in cases:
        result = await protect_request(
            team=AuthenticatedTeam("team_a", "Team A", "key_a"),
            request=value,
            resolver=resolver,
        )
        assert result.status == "rejected"
        assert result.protected_request is None
        assert expected_location in {finding.field_location for finding in result.findings}


@pytest.mark.asyncio
async def test_response_format_schema_is_rejected():
    value = request(
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "account",
                "schema": {"description": "alice@example.com"},
                "strict": True,
            },
        }
    )
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "rejected"
    assert result.protected_request is None


@pytest.mark.asyncio
async def test_other_provider_bound_text_fields_are_scanned_as_structured():
    cases = (
        (
            request(model="alice@example.com"),
            "request.model",
        ),
        (
            request(
                tools=[
                    {
                        "type": "function",
                        "function": {
                            "name": "lookup",
                            "description": "Contact alice@example.com",
                            "parameters": {"description": "alice@example.com"},
                        },
                    }
                ]
            ),
            "tools[0].function.description",
        ),
    )
    resolver = StaticPIIProtectionPolicyResolver({"team_a": policy()})
    for value, expected_location in cases:
        result = await protect_request(
            team=AuthenticatedTeam("team_a", "Team A", "key_a"),
            request=value,
            resolver=resolver,
        )
        assert result.status == "rejected"
        assert result.protected_request is None
        assert expected_location in {finding.field_location for finding in result.findings}

    schema_result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=cases[1][0],
        resolver=resolver,
    )
    assert "tools[0].function.parameters" in {
        finding.field_location for finding in schema_result.findings
    }


@pytest.mark.asyncio
async def test_missing_and_cross_team_policies_fail_closed():
    value = request()
    missing = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": None}),
    )
    assert missing.status == "required_failure"
    assert missing.reason == "missing_policy"

    class CrossTeamResolver:
        async def resolve(self, team_id):
            return PIIProtectionPolicy.create(
                team_id="team_b",
                mode=PIIProtectionMode.MASK,
            )

    cross = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=CrossTeamResolver(),
    )
    assert cross.status == "required_failure"
    assert cross.reason == "cross_team_policy"

    with pytest.raises(PIIProtectionError):
        StaticPIIProtectionPolicyResolver(
            {"team_a": PIIProtectionPolicy.create(team_id="team_b", mode=PIIProtectionMode.MASK)}
        )


@pytest.mark.asyncio
async def test_unexpected_resolver_error_is_sanitized():
    class UnavailableResolver:
        async def resolve(self, team_id):
            raise RuntimeError("sensitive resolver detail")

    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(),
        resolver=UnavailableResolver(),
    )
    assert result.status == "required_failure"
    assert result.reason == "unavailable_policy"
    assert "sensitive resolver detail" not in str(result)


@pytest.mark.asyncio
async def test_invalid_resolver_snapshot_fails_closed():
    class InvalidResolver:
        async def resolve(self, team_id):
            return object()

    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(),
        resolver=InvalidResolver(),
    )
    assert result.status == "required_failure"
    assert result.reason == "invalid_policy"


@pytest.mark.asyncio
async def test_static_resolver_snapshots_caller_mapping():
    policies = {"team_a": policy()}
    resolver = StaticPIIProtectionPolicyResolver(policies)
    original_identity = policies["team_a"].protection_identity
    policies["team_a"] = None
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(),
        resolver=resolver,
    )
    assert result.status == "clean"
    assert result.policy_identity == original_identity


def test_policy_rejects_unsupported_configuration_values():
    with pytest.raises(ValueError):
        PIIProtectionPolicy.create(team_id="team_a", mode="MASK")
    with pytest.raises(ValueError):
        PIIProtectionPolicy.create(
            team_id="team_a",
            mode=PIIProtectionMode.MASK,
            source_version=True,
        )
    with pytest.raises(ValueError):
        PIIProtectionPolicy.create(
            team_id="team_a",
            mode=PIIProtectionMode.MASK,
            categories=frozenset(),
        )
    with pytest.raises(ValueError):
        PIIProtectionPolicy.create(
            team_id="team_a",
            mode=PIIProtectionMode.MASK,
            source_version=2,
        )
    with pytest.raises(ValueError):
        PIIProtectionIdentity("not-a-versioned-hash")
    invalid_error = PIIProtectionError([])
    assert invalid_error.reason == "invalid_policy"
    assert str(invalid_error) == "PII protection evaluation failed."


def test_invalid_findings_and_decisions_fail_construction():
    with pytest.raises(PIIProtectionError):
        PIIFinding(PIICategory.EMAIL, -1, 3, "messages[0].content", 3)
    with pytest.raises(PIIProtectionError):
        PIIFinding(PIICategory.EMAIL, 0, 4, "messages[0].content", 3)
    with pytest.raises(PIIProtectionError):
        PIIFinding(PIICategory.EMAIL, False, 2, "messages[0].content", 2)
    with pytest.raises(ValueError):
        PIIFinding(PIICategory.EMAIL, 0, 3, "alice@example.com", 3)
    with pytest.raises(PIIProtectionError):
        PIIProtectionResult("rejected", "pii_found", (), None, None)
    with pytest.raises(PIIProtectionError):
        PIIProtectionResult(
            "masked",
            "masked",
            (PIIFinding(PIICategory.EMAIL, 0, 17, "messages[0].content", 17),),
            request(messages=[{"role": "user", "content": "alice@example.com"}]),
            policy(),
        )
    with pytest.raises(PIIProtectionError):
        PIIProtectionResult(
            "masked",
            "masked",
            (PIIFinding(PIICategory.EMAIL, 0, 17, "messages[0].content", 17),),
            request(messages=[{"role": "user", "content": "safe"}]),
            policy(),
        )
    with pytest.raises(PIIProtectionError):
        PIIProtectionResult(
            "clean",
            "clean",
            (),
            request(messages=[{"role": "user", "content": "alice@example.com"}]),
            policy(),
        )
    with pytest.raises(PIIProtectionError):
        PIIProtectionResult(
            "masked",
            "masked",
            (PIIFinding(PIICategory.EMAIL, 0, 17, "messages[0].content", 34),),
            request(
                messages=[
                    {
                        "role": "user",
                        "content": "[EMAIL_REDACTED] 4111111111111111",
                    }
                ]
            ),
            policy(),
        )


@pytest.mark.asyncio
async def test_message_and_aggregate_resource_limits_use_utf8_bytes():
    resolver = StaticPIIProtectionPolicyResolver({"team_a": policy()})
    team = AuthenticatedTeam("team_a", "Team A", "key_a")

    boundary = await protect_request(
        team=team,
        request=request(messages=[{"role": "user", "content": "a" * 65524}]),
        resolver=resolver,
    )
    assert boundary.status == "clean"

    one_over = await protect_request(
        team=team,
        request=request(messages=[{"role": "user", "content": "a" * 65525}]),
        resolver=resolver,
    )
    assert one_over.status == "required_failure"
    assert one_over.reason == "input_too_large"

    unicode_boundary = await protect_request(
        team=team,
        request=request(messages=[{"role": "user", "content": "\u00e9" * 32762}]),
        resolver=resolver,
    )
    assert unicode_boundary.status == "clean"

    unicode_over = await protect_request(
        team=team,
        request=request(messages=[{"role": "user", "content": "\u00e9" * 32763}]),
        resolver=resolver,
    )
    assert unicode_over.reason == "input_too_large"

    aggregate_over = await protect_request(
        team=team,
        request=request(
            messages=[
                {"role": "user", "content": "a" * 32762},
                {"role": "assistant", "content": "b" * 32763},
            ]
        ),
        resolver=resolver,
    )
    assert aggregate_over.reason == "input_too_large"


@pytest.mark.asyncio
async def test_masking_that_exceeds_final_byte_limit_fails_closed():
    number = "9876543210"
    content_limit = 64 * 1024 - len(b"gemini-model")
    value = request(
        messages=[
            {
                "role": "user",
                "content": ("x" * (content_limit - len(number))) + number,
            }
        ]
    )
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert result.status == "required_failure"
    assert result.reason == "input_too_large"
    assert result.protected_request is None


@pytest.mark.asyncio
async def test_result_does_not_expose_mutable_internal_request():
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(messages=[{"role": "user", "content": "alice@example.com"}]),
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    public_copy = result.protected_request
    public_copy.messages[0].content = "alice@example.com"
    assert result.protected_request.messages[0].content == "[EMAIL_REDACTED]"
    assert "alice@example.com" not in repr(result)


@pytest.mark.asyncio
async def test_result_request_copy_isolated_from_nested_request_data():
    value = request(
        tools=[
            {
                "type": "function",
                "function": {
                    "name": "lookup",
                    "parameters": {"description": "safe"},
                },
            }
        ]
    )
    result = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=value,
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    returned = result.protected_request
    returned.tools[0].function.parameters["description"] = "changed"
    assert result.protected_request.tools[0].function.parameters["description"] == "safe"
    assert value.tools[0].function.parameters["description"] == "safe"


@pytest.mark.asyncio
async def test_message_count_limit_and_bounded_structured_serialization():
    resolver = StaticPIIProtectionPolicyResolver({"team_a": policy()})
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    boundary = await protect_request(
        team=team,
        request=request(messages=[{"role": "user", "content": ""}] * 256),
        resolver=resolver,
    )
    assert boundary.status == "clean"
    excessive = await protect_request(
        team=team,
        request=request(messages=[{"role": "user", "content": ""}] * 257),
        resolver=resolver,
    )
    assert excessive.reason == "input_too_large"

    oversized_schema = await protect_request(
        team=team,
        request=request(
            tools=[
                {
                    "type": "function",
                    "function": {
                        "name": "large_schema",
                        "parameters": {"description": "x" * 70000},
                    },
                }
            ]
        ),
        resolver=resolver,
    )
    assert oversized_schema.reason == "input_too_large"

    escaped_schema = await protect_request(
        team=team,
        request=request(
            tools=[
                {
                    "type": "function",
                    "function": {
                        "name": "escaped_schema",
                        "parameters": {"description": "\u0000" * 12000},
                    },
                }
            ]
        ),
        resolver=resolver,
    )
    assert escaped_schema.reason == "input_too_large"

    nested = {"description": "alice@example.com"}
    for _ in range(1100):
        nested = {"nested": nested}
    deep_schema = await protect_request(
        team=team,
        request=request(
            tools=[
                {
                    "type": "function",
                    "function": {"name": "deep_schema", "parameters": nested},
                }
            ]
        ),
        resolver=resolver,
    )
    assert deep_schema.status == "required_failure"
    assert deep_schema.reason == "unsupported_content"


def test_overlap_resolution_is_deterministic():
    from services.gateway.guardrails.pii import _resolve_findings

    first = PIIFinding(PIICategory.PAYMENT_CARD, 4, 20, "messages[0].content", 20)
    second = PIIFinding(PIICategory.PHONE, 5, 15, "messages[0].content", 20)
    assert _resolve_findings([second, first]) == (first,)


def test_partially_and_transitively_overlapping_findings_cover_the_union():
    from services.gateway.guardrails.pii import _masked_text, _resolve_findings

    findings = [
        PIIFinding(PIICategory.EMAIL, 0, 6, "messages[0].content", 14),
        PIIFinding(PIICategory.PHONE, 4, 10, "messages[0].content", 14),
        PIIFinding(PIICategory.AADHAAR, 9, 14, "messages[0].content", 14),
    ]
    resolved = _resolve_findings(findings)
    assert [(item.start, item.end) for item in resolved] == [(0, 14)]
    assert resolved[0].category is PIICategory.EMAIL
    assert _masked_text("abcdefghijklmn", resolved) == "[EMAIL_REDACTED]"

    adjacent = _resolve_findings(
        [
            PIIFinding(PIICategory.PHONE, 0, 5, "messages[0].content", 10),
            PIIFinding(PIICategory.EMAIL, 5, 10, "messages[0].content", 10),
        ]
    )
    assert [(item.start, item.end) for item in adjacent] == [(0, 5), (5, 10)]

    independent_fields = _resolve_findings(
        [
            PIIFinding(PIICategory.PHONE, 0, 5, "messages[0].content", 10),
            PIIFinding(PIICategory.EMAIL, 0, 5, "messages[1].content", 10),
        ]
    )
    assert len(independent_fields) == 2


@pytest.mark.asyncio
async def test_unicode_span_and_malformed_unicode_are_safe():
    from services.gateway.guardrails.pii import detect_pii

    text = "é alice@example.com"
    findings = detect_pii(
        text,
        field_location="messages[0].content",
        categories=frozenset({PIICategory.EMAIL}),
    )
    assert findings
    assert findings == detect_pii(
        text,
        field_location="messages[0].content",
        categories=frozenset({PIICategory.EMAIL}),
    )
    assert text[findings[0].start : findings[0].end] == "alice@example.com"

    try:
        detect_pii(
            "\ud800",
            field_location="messages[0].content",
            categories=frozenset({PIICategory.EMAIL}),
        )
    except PIIProtectionError:
        pass
    else:
        raise AssertionError("malformed Unicode must fail safely")

    malformed_request = await protect_request(
        team=AuthenticatedTeam("team_a", "Team A", "key_a"),
        request=request(messages=[{"role": "user", "content": "\ud800"}]),
        resolver=StaticPIIProtectionPolicyResolver({"team_a": policy()}),
    )
    assert malformed_request.status == "required_failure"
    assert malformed_request.reason == "unsupported_content"


def test_detection_rejects_invalid_types_and_safe_locations():
    from services.gateway.guardrails.pii import detect_pii

    with pytest.raises(PIIProtectionError):
        detect_pii(1, field_location="messages[0].content")
    with pytest.raises(PIIProtectionError):
        detect_pii("alice@example.com", field_location="alice@example.com")


def test_transformation_identity_is_stable_and_content_sensitive():
    first = PIIProtectionPolicy.create(
        team_id="team_a",
        mode=PIIProtectionMode.MASK,
        categories=frozenset({PIICategory.EMAIL, PIICategory.PHONE}),
    )
    duplicate = PIIProtectionPolicy.create(
        team_id="team_a",
        mode=PIIProtectionMode.MASK,
        categories=(PIICategory.PHONE, PIICategory.EMAIL),
    )
    reject = PIIProtectionPolicy.create(
        team_id="team_a",
        mode=PIIProtectionMode.REJECT,
        categories=frozenset({PIICategory.EMAIL, PIICategory.PHONE}),
    )
    assert first.protection_identity == duplicate.protection_identity
    assert first.protection_identity != reject.protection_identity


def test_detector_and_mask_semantics_version_changes_identity(monkeypatch):
    import services.gateway.guardrails.pii as pii_module

    baseline = policy()
    monkeypatch.setattr(pii_module, "_PII_SEMANTICS_VERSION", "detector-v2+mask-v1")
    updated = policy()
    assert baseline.protection_identity != updated.protection_identity


def test_empty_detection_categories_fail_closed():
    from services.gateway.guardrails.pii import detect_pii

    with pytest.raises(PIIProtectionError):
        detect_pii(
            "alice@example.com",
            field_location="messages[0].content",
            categories=frozenset(),
        )
