import json

import httpx

from scripts.provider_smoke import (
    check_response,
    check_stream,
    main,
    run_one,
)


def test_missing_configuration_is_skipped(monkeypatch, capsys, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_MODEL", raising=False)
    monkeypatch.setattr("sys.argv", ["provider_smoke", "--provider", "gemini", "--execute"])
    main()
    output = capsys.readouterr().out
    assert output.count("SKIPPED") == 6


def test_chat_usage_and_malformed_response():
    response = {
        "choices": [{"message": {"content": "OK"}}],
        "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
    }
    assert check_response("chat", response).status == "PASS"
    assert check_response("usage", response).status == "PASS"
    assert check_response("usage", {"choices": response["choices"]}).status == "UNVERIFIED"
    assert check_response("chat", {}).status == "FAIL"


def test_tool_and_json_checks():
    tool = {
        "choices": [
            {
                "message": {
                    "tool_calls": [
                        {
                            "function": {
                                "name": "get_order_status",
                                "arguments": '{"order_id":"DEMO-1"}',
                            }
                        }
                    ]
                }
            }
        ]
    }
    assert check_response("tools", tool).status == "PASS"
    assert check_response("tools", {"choices": [{"message": {"tool_calls": []}}]}).status == "FAIL"
    assert (
        check_response("json", {"choices": [{"message": {"content": '{"ok":true}'}}]}).status
        == "UNVERIFIED"
    )


def test_sse_and_streamed_tool_assembly():
    def event(delta, finish=None):
        return "data: " + json.dumps({"choices": [{"delta": delta, "finish_reason": finish}]})

    stream = [event({"content": "OK"}), event({}, "stop"), "data: [DONE]"]
    assert check_stream(stream).status == "PASS"
    assert check_stream(stream[:-1]).status == "FAIL"
    tool_stream = [
        event(
            {
                "tool_calls": [
                    {
                        "index": 0,
                        "function": {"name": "get_order_status", "arguments": '{"order_id":"'},
                    }
                ]
            }
        ),
        event({"tool_calls": [{"index": 0, "function": {"arguments": 'DEMO-1"}'}}]}, "tool_calls"),
        "data: [DONE]",
    ]
    assert check_stream(tool_stream, tool_mode=True).status == "PASS"
    assert check_stream(["data: nonsense"]).status == "FAIL"


def test_http_error_does_not_echo_response_body():
    def handler(request):
        return httpx.Response(401, text="private-provider-response")

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = run_one(client, "groq", "private-key", "test-model", "chat")
    assert result.status == "FAIL"
    assert "private-provider-response" not in result.detail
