"""Deterministic model-facing request size estimates, never actual usage."""

from dataclasses import FrozenInstanceError

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.routing import TokenEstimate, estimate_tokens


def request(**changes):
    data = {"model": "auto", "messages": [{"role": "user", "content": ""}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


def test_minimal_history_and_unicode_are_accounted_for_without_mutation():
    minimal = request()
    before = minimal.model_dump(mode="json", by_alias=True)
    first = estimate_tokens(minimal)
    history = request(
        messages=[
            {"role": "system", "content": "Rules"},
            {"role": "user", "content": "Hello"},
            {"role": "assistant", "content": "Reply"},
        ]
    )
    assert first.input_tokens > 0 and first.output_token_limit == 256
    assert estimate_tokens(history).input_tokens > first.input_tokens
    assert (
        estimate_tokens(request(messages=[{"role": "user", "content": "🍅" * 20}])).input_tokens
        > estimate_tokens(request(messages=[{"role": "user", "content": "a" * 20}])).input_tokens
    )
    assert minimal.model_dump(mode="json", by_alias=True) == before


def test_tools_calls_results_and_json_schema_increase_input_estimate():
    base = request(messages=[{"role": "user", "content": "Check order"}])
    tools = [
        {
            "type": "function",
            "function": {
                "name": "lookup_order",
                "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}},
            },
        }
    ]
    with_tool = request(messages=base.model_dump()["messages"], tools=tools)
    with_history = request(
        messages=[
            {"role": "user", "content": "Check order"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup_order", "arguments": '{"order_id":"A-1"}'},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call_1", "content": "pending"},
        ],
        tools=tools,
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "status",
                "schema": {"type": "object", "properties": {"ok": {"type": "boolean"}}},
            },
        },
    )
    assert estimate_tokens(with_tool).input_tokens > estimate_tokens(base).input_tokens
    assert estimate_tokens(with_history).input_tokens > estimate_tokens(with_tool).input_tokens


def test_tool_choice_and_response_schema_are_counted_as_model_facing():
    base = request()
    automatic = request(tool_choice="auto")
    schema = request(
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "answer", "schema": {"type": "object"}},
        }
    )
    assert estimate_tokens(automatic).input_tokens > estimate_tokens(base).input_tokens
    assert estimate_tokens(schema).input_tokens > estimate_tokens(base).input_tokens
    assert schema.response_format.json_schema.schema_ == {"type": "object"}


def test_canonical_byte_rounding_and_message_overhead():
    minimal = request()
    serialized = '{"messages":[{"content":"","role":"user"}]}'
    expected = (len(serialized.encode("utf-8")) + 3) // 4 + 4 + 2
    assert estimate_tokens(minimal).input_tokens == expected
    assert estimate_tokens(minimal) == estimate_tokens(minimal)


def test_transport_fields_do_not_change_input_estimate_and_limits_are_explicit():
    base = request()
    assert estimate_tokens(base, default_output_tokens=123).output_token_limit == 123
    assert estimate_tokens(request(max_tokens=10)).output_token_limit == 10
    assert estimate_tokens(request(max_completion_tokens=11)).output_token_limit == 11
    assert (
        estimate_tokens(request(stream=True, stream_options={"include_usage": True})).input_tokens
        == estimate_tokens(base).input_tokens
    )
    assert (
        estimate_tokens(request(model="another-model", temperature=0.5)).input_tokens
        == estimate_tokens(base).input_tokens
    )


@pytest.mark.parametrize("value", [-1, True, 1.5, 1_000_000_001])
def test_token_estimate_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        TokenEstimate(value, 1)
    with pytest.raises(ValueError):
        TokenEstimate(1, value)


def test_estimate_is_frozen_and_default_output_limit_is_bounded():
    estimate = TokenEstimate(0, 0)
    with pytest.raises(FrozenInstanceError):
        estimate.input_tokens = 1
    for value in (0, True, 1_000_000_001):
        with pytest.raises(ValueError):
            estimate_tokens(request(), default_output_tokens=value)
    with pytest.raises(ValueError):
        estimate_tokens(request(max_tokens=1_000_000_001))
