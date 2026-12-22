"""Explicit, bounded provider checks. Never runs on application import or in CI."""

import argparse
import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import httpx

from shared.config import Settings

URLS = {
    "gemini": "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions",
    "groq": "https://api.groq.com/openai/v1/chat/completions",
}
CAPABILITIES = ("chat", "stream", "tools", "streamed_tools", "usage", "json")
TOOL = {
    "type": "function",
    "function": {
        "name": "get_order_status",
        "description": "Return a fixed synthetic order status.",
        "parameters": {
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
            "additionalProperties": False,
        },
    },
}


@dataclass(frozen=True)
class Result:
    status: str
    detail: str


def message(data: Any) -> dict[str, Any]:
    """Return the first completion message or reject malformed responses."""
    try:
        value = data["choices"][0]["message"]
        if not isinstance(value, dict):
            raise ValueError
        return value
    except (KeyError, IndexError, TypeError, ValueError) as exc:
        raise ValueError("missing completion message") from exc


def check_tool_calls(calls: Any) -> Result:
    if not isinstance(calls, list) or not calls:
        return Result("FAIL", "no tool call")
    try:
        call = next(c for c in calls if c["function"]["name"] == "get_order_status")
        arguments = json.loads(call["function"]["arguments"])
        if not isinstance(arguments, dict) or not isinstance(arguments.get("order_id"), str):
            raise ValueError
    except (StopIteration, KeyError, TypeError, ValueError, json.JSONDecodeError):
        return Result("FAIL", "tool name or arguments invalid")
    return Result("PASS", "expected tool call and parseable arguments")


def check_response(capability: str, data: Any) -> Result:
    try:
        msg = message(data)
        if capability == "chat":
            return (
                Result("PASS", "nonempty completion")
                if isinstance(msg.get("content"), str) and msg["content"].strip()
                else Result("FAIL", "empty completion")
            )
        if capability == "usage":
            usage = data.get("usage")
            if not isinstance(usage, dict):
                return Result("UNVERIFIED", "provider did not report usage")
            fields = (
                usage.get("prompt_tokens"),
                usage.get("completion_tokens"),
                usage.get("total_tokens"),
            )
            if all(type(n) is int and n >= 0 for n in fields) and fields[2] > 0:
                return Result("PASS", "provider-reported token counts present")
            return Result("UNVERIFIED", "provider usage missing or malformed")
        if capability == "tools":
            return check_tool_calls(msg.get("tool_calls"))
        if capability == "json":
            value = json.loads(msg["content"])
            if isinstance(value, dict) and type(value.get("ok")) is bool:
                return Result("UNVERIFIED", "valid JSON; schema enforcement needs a separate test")
            return Result("FAIL", "JSON does not match requested shape")
    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        return Result("FAIL", "malformed completion response")
    return Result("FAIL", "unknown capability")


def sse_payloads(lines: Iterable[str]) -> Iterable[dict[str, Any] | None]:
    """Parse bounded OpenAI-style SSE data lines; reject malformed JSON."""
    for line in lines:
        if not line.startswith("data:"):
            continue
        payload = line[5:].strip()
        if payload == "[DONE]":
            yield None
            return
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValueError("invalid SSE payload")
        yield data


def check_stream(lines: Iterable[str], tool_mode: bool = False) -> Result:
    content: list[str] = []
    fragments: dict[int, dict[str, str]] = {}
    finished = False
    done = False
    try:
        for event in sse_payloads(lines):
            if event is None:
                done = True
                break
            for choice in event["choices"]:
                delta = choice.get("delta") or {}
                if isinstance(delta.get("content"), str):
                    content.append(delta["content"])
                for call in delta.get("tool_calls") or []:
                    index = call["index"]
                    part = fragments.setdefault(index, {"name": "", "arguments": ""})
                    function = call.get("function") or {}
                    part["name"] += function.get("name") or ""
                    part["arguments"] += function.get("arguments") or ""
                if choice.get("finish_reason"):
                    finished = True
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return Result("FAIL", "malformed SSE event")
    if not finished or not done:
        return Result("FAIL", "stream has no finish reason or [DONE] marker")
    if tool_mode:
        calls = [{"function": value} for value in fragments.values()]
        return check_tool_calls(calls)
    return (
        Result("PASS", "content and finish reason received")
        if "".join(content).strip()
        else Result("FAIL", "stream contained no text")
    )


def payload(model: str, capability: str) -> dict[str, Any]:
    request: dict[str, Any] = {
        "model": model,
        "messages": [{"role": "user", "content": "Reply briefly with OK."}],
        "max_tokens": 64,
    }
    if capability in ("tools", "streamed_tools"):
        request["messages"][0]["content"] = "Check synthetic order DEMO-1 using the tool."
        request["tools"] = [TOOL]
        request["tool_choice"] = {"type": "function", "function": {"name": "get_order_status"}}
    if capability in ("stream", "streamed_tools"):
        request["stream"] = True
    if capability == "json":
        request["messages"][0]["content"] = 'Return JSON only: {"ok": true}'
        request["response_format"] = {"type": "json_object"}
    return request


def run_one(client: httpx.Client, provider: str, key: str, model: str, capability: str) -> Result:
    headers = {"Authorization": f"Bearer {key}"}
    try:
        if capability in ("stream", "streamed_tools"):
            with client.stream(
                "POST", URLS[provider], headers=headers, json=payload(model, capability)
            ) as response:
                response.raise_for_status()
                return check_stream(response.iter_lines(), capability == "streamed_tools")
        response = client.post(URLS[provider], headers=headers, json=payload(model, capability))
        response.raise_for_status()
        return check_response(capability, response.json())
    except httpx.HTTPStatusError as exc:
        code = exc.response.status_code
        status = "UNSUPPORTED" if code in (400, 422) else "FAIL"
        return Result(status, f"HTTP {code}; response body withheld")
    except (httpx.TimeoutException, httpx.TransportError):
        return Result("FAIL", "network or timeout error; details withheld")
    except (ValueError, json.JSONDecodeError):
        return Result("FAIL", "malformed JSON response")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", choices=(*URLS, "both"), default="both")
    parser.add_argument("--capability", choices=(*CAPABILITIES, "all"), default="all")
    parser.add_argument(
        "--execute", action="store_true", help="authorize bounded live API requests"
    )
    args = parser.parse_args()
    settings = Settings()
    providers = URLS if args.provider == "both" else (args.provider,)
    capabilities = CAPABILITIES if args.capability == "all" else (args.capability,)
    with httpx.Client(timeout=httpx.Timeout(15.0, connect=5.0)) as client:
        for provider in providers:
            secret = getattr(settings, f"{provider}_api_key")
            model = getattr(settings, f"{provider}_model")
            for capability in capabilities:
                if not args.execute:
                    result = Result("SKIPPED", "live requests require --execute")
                elif not secret or not secret.get_secret_value() or not model:
                    result = Result("SKIPPED", "credential or model identifier missing")
                else:
                    result = run_one(client, provider, secret.get_secret_value(), model, capability)
                print(f"{provider} {capability}: {result.status} - {result.detail}")


if __name__ == "__main__":
    main()
