"""Deterministic transport-contract tests; no routes or providers are involved."""

import pytest
from pydantic import ValidationError

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
    ErrorResponse,
)


def request(**changes):
    data = {"model": "auto", "messages": [{"role": "user", "content": "Hello"}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


def tool():
    return {
        "type": "function",
        "function": {
            "name": "get_order_status",
            "description": "Read synthetic order status",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
            },
        },
    }


def tool_call():
    return {
        "id": "call_1",
        "type": "function",
        "function": {"name": "get_order_status", "arguments": '{"order_id":"DEMO-1"}'},
    }


def response(**changes):
    data = {
        "id": "chatcmpl_1",
        "object": "chat.completion",
        "created": 123,
        "model": "future-model",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "Hello"},
                "finish_reason": "stop",
            }
        ],
    }
    data.update(changes)
    return ChatCompletionResponse.model_validate(data)


def chunk(**changes):
    data = {
        "id": "chatcmpl_1",
        "object": "chat.completion.chunk",
        "created": 123,
        "model": "future-model",
        "choices": [{"index": 0, "delta": {"content": "Hi"}, "finish_reason": None}],
    }
    data.update(changes)
    return ChatCompletionChunk.model_validate(data)


def test_basic_auto_and_unknown_model_round_trips():
    assert request().model == "auto"
    value = request(model="some-unknown-model", temperature=0.5, top_p=1.0)
    assert ChatCompletionRequest.model_validate(value.model_dump()).model == "some-unknown-model"


def test_streaming_usage_option():
    value = request(stream=True, stream_options={"include_usage": True})
    assert value.stream_options.include_usage is True
    assert value.model_dump(exclude_unset=True)["stream_options"] == {"include_usage": True}


def test_tool_definition_choice_and_message_round_trip():
    value = request(
        tools=[tool()],
        tool_choice={"type": "function", "function": {"name": "get_order_status"}},
        messages=[
            {"role": "system", "content": "Use tools when helpful."},
            {"role": "assistant", "content": None, "tool_calls": [tool_call()]},
            {"role": "tool", "tool_call_id": "call_1", "content": "shipped"},
        ],
    )
    wire = value.model_dump(mode="json", exclude_unset=True)
    assert wire["messages"][1]["content"] is None
    assert wire["messages"][1]["tool_calls"][0]["function"]["arguments"] == (
        '{"order_id":"DEMO-1"}'
    )
    assert ChatCompletionRequest.model_validate(wire).messages[2].tool_call_id == "call_1"


def test_malformed_function_arguments_remain_representable():
    call = tool_call()
    call["function"]["arguments"] = "{incomplete"
    value = request(messages=[{"role": "assistant", "content": None, "tool_calls": [call]}])
    assert value.messages[0].tool_calls[0].function.arguments == "{incomplete"


@pytest.mark.parametrize("choice", ["auto", "none", "required"])
def test_string_tool_choices(choice):
    assert request(tools=[tool()], tool_choice=choice).tool_choice == choice


@pytest.mark.parametrize("format_type", ["text", "json_object"])
def test_simple_response_formats(format_type):
    assert request(response_format={"type": format_type}).response_format.type == format_type


def test_json_schema_response_format():
    value = request(
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "answer",
                "schema": {"type": "object", "properties": {"ok": {"type": "boolean"}}},
                "strict": True,
            },
        }
    )
    assert value.response_format.json_schema.strict is True
    assert value.response_format.json_schema.schema_ == {
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
    }


def test_json_schema_alias_survives_nested_wire_round_trip():
    value = request(
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "answer", "schema": {"type": "object"}},
        }
    )
    wire = value.model_dump(mode="json", by_alias=True, exclude_unset=True)
    definition = wire["response_format"]["json_schema"]
    assert definition["schema"] == {"type": "object"}
    assert "schema_" not in definition
    assert ChatCompletionRequest.model_validate(wire).response_format.json_schema.schema_ == {
        "type": "object"
    }
    assert '"schema"' in value.model_dump_json(by_alias=True, exclude_unset=True)


@pytest.mark.parametrize(
    "change",
    [
        {"model": "  "},
        {"messages": []},
        {"messages": [{"role": "developer", "content": "Hello"}]},
        {"messages": [{"role": "tool", "content": "OK"}]},
        {"messages": [{"role": "assistant", "content": None}]},
        {"messages": [{"role": "user", "content": "Hi", "tool_call_id": "call_1"}]},
        {"temperature": -0.01},
        {"temperature": 2.01},
        {"top_p": -0.01},
        {"top_p": 1.01},
        {"max_tokens": 0},
        {"max_completion_tokens": -1},
        {"max_tokens": 1, "max_completion_tokens": 2},
        {"tools": [tool(), tool()]},
        {
            "tools": [tool()],
            "tool_choice": {"type": "function", "function": {"name": "x"}},
        },
        {"tool_choice": "required"},
        {"response_format": {"type": "json_schema"}},
        {"response_format": {"type": "other"}},
        {"stream_options": {"include_usage": True}},
        {"temperature": "0.5"},
        {"stream": "true"},
        {"unsupported_field": 1},
    ],
)
def test_invalid_requests(change):
    with pytest.raises(ValidationError):
        request(**change)


def test_completion_response_and_usage_distinction():
    missing = response()
    zero = response(usage={"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})
    assert missing.usage is None
    assert "usage" not in missing.model_fields_set
    assert zero.usage.total_tokens == 0
    assert ChatCompletionResponse.model_validate(zero.model_dump(mode="json")) == zero


def test_tool_completion_preserves_null_content():
    value = response(
        choices=[
            {
                "index": 0,
                "message": {"role": "assistant", "content": None, "tool_calls": [tool_call()]},
                "finish_reason": "tool_calls",
            }
        ]
    )
    assert value.model_dump(exclude_unset=True)["choices"][0]["message"]["content"] is None


def test_negative_token_count_rejected():
    with pytest.raises(ValidationError):
        response(usage={"prompt_tokens": -1, "completion_tokens": 0, "total_tokens": 0})


def test_content_and_partial_tool_chunks():
    assert chunk().choices[0].delta.content == "Hi"
    partial = chunk(
        choices=[
            {
                "index": 0,
                "delta": {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "index": 0,
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "get_order_status", "arguments": "{"},
                        }
                    ],
                },
                "finish_reason": None,
            }
        ]
    )
    assert partial.choices[0].delta.tool_calls[0].function.arguments == "{"


def test_usage_only_chunk_and_done_sentinel():
    value = chunk(
        choices=[],
        usage={"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5},
    )
    assert value.choices == []
    assert value.usage.total_tokens == 5
    with pytest.raises(ValidationError):
        ChatCompletionChunk.model_validate("[DONE]")


def test_error_envelope_serialization():
    value = ErrorResponse.model_validate(
        {
            "error": {
                "message": "Invalid request",
                "type": "invalid_request_error",
                "param": "model",
                "code": "invalid_model",
            }
        }
    )
    assert value.model_dump(mode="json")["error"]["code"] == "invalid_model"
