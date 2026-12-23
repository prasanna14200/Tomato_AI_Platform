"""Strict tool request and response contracts without application tool execution."""

import pytest
from pydantic import ValidationError

from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse


def tool(name="get_refund_status"):
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": "Read a synthetic refund status",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    }


def call(call_id="call_refund_1", name="get_refund_status", arguments='{"order_id":"A-1"}'):
    return {
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": arguments},
    }


def request(**changes):
    data = {
        "model": "auto",
        "messages": [{"role": "user", "content": "Refund status?"}],
        "tools": [tool()],
    }
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


@pytest.mark.parametrize("choice", ["auto", "none", "required"])
def test_tool_choice_strings_preserve_multiple_definitions_and_json_schema(choice):
    value = request(tools=[tool(), tool("lookup_other")], tool_choice=choice)
    wire = value.model_dump(mode="json", by_alias=True, exclude_unset=True)
    assert [item["function"]["name"] for item in wire["tools"]] == [
        "get_refund_status",
        "lookup_other",
    ]
    assert wire["tools"][0]["function"]["description"] == "Read a synthetic refund status"
    assert wire["tools"][0]["function"]["parameters"]["required"] == ["order_id"]
    assert wire["tool_choice"] == choice


def test_named_choice_and_multiturn_history_preserve_identifiers_and_argument_text():
    value = request(
        tool_choice={"type": "function", "function": {"name": "get_refund_status"}},
        messages=[
            {"role": "user", "content": "Refund status?"},
            {"role": "assistant", "content": None, "tool_calls": [call()]},
            {"role": "tool", "tool_call_id": "call_refund_1", "content": "pending"},
        ],
    )
    wire = value.model_dump(mode="json", by_alias=True, exclude_unset=True)
    assert wire["tool_choice"]["function"]["name"] == "get_refund_status"
    assert wire["messages"][1]["content"] is None
    assert wire["messages"][1]["tool_calls"][0]["function"]["arguments"] == ('{"order_id":"A-1"}')
    assert wire["messages"][2]["tool_call_id"] == "call_refund_1"


@pytest.mark.parametrize(
    "change",
    [
        {"tools": [tool(), tool()]},
        {"tool_choice": {"type": "function", "function": {"name": "absent"}}},
        {"tools": [{"type": "function", "function": {"name": ""}}]},
        {"messages": [{"role": "assistant", "content": None, "tool_calls": [call(call_id="")]}]},
        {"messages": [{"role": "tool", "content": "pending"}]},
        {"messages": [{"role": "tool", "tool_call_id": "", "content": "pending"}]},
    ],
)
def test_malformed_tool_structures_are_rejected(change):
    with pytest.raises(ValidationError):
        request(**change)


def test_model_generated_argument_string_is_not_parsed_or_repaired():
    malformed_arguments = '{"order_id":'
    value = ChatCompletionResponse.model_validate(
        {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": "synthetic-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [call(arguments=malformed_arguments)],
                    },
                    "finish_reason": "tool_calls",
                }
            ],
        }
    )
    assert value.choices[0].message.tool_calls[0].function.arguments == malformed_arguments
    assert value.usage is None and "usage" not in value.model_fields_set
