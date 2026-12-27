# Provider verification

The candidate OpenAI-compatible endpoints are documented by [Google AI Studio](https://aistudio.google.com/docs/openai) and [Groq](https://console.groq.com/docs/openai). Groq's [structured output documentation](https://console.groq.com/docs/structured-outputs) distinguishes JSON object mode from schema enforcement. These references were accessed during Stage 1.6 implementation; they do not establish account eligibility or live compatibility for a selected model.

| Provider | Candidate base URL | Selected model | Live outcome |
| --- | --- | --- | --- |
| Gemini | `https://generativelanguage.googleapis.com/v1beta/openai/` | `gemini-3.5-flash-lite` is listed as stable by Google AI Studio; live account/API access remains unverified | Not run |
| Groq | `https://api.groq.com/openai/v1/` | `openai/gpt-oss-20b` is listed by Groq; live account/API access remains unverified | Not run |

The utility checks chat, SSE content and finish reason, tool name and JSON arguments, assembly of streamed tool arguments, provider-reported token usage, and JSON output shape. Valid JSON alone receives `UNVERIFIED` for schema enforcement. HTTP 400/422 receives `UNSUPPORTED` as a provisional classification; model eligibility and request compatibility require inspection without exposing secrets.

Stage 2.10 confirmed that the utility reports `chat`, `stream`, `tools`, `streamed_tools`, `usage`, and `json` separately for each selected provider and configured model. Results retain `PASS`, `FAIL`, `SKIPPED`, `UNSUPPORTED`, and `UNVERIFIED`. HTTP and transport failures use fixed diagnostics without provider bodies or credentials; there are no automatic retries. The `--execute` flag is required for a live request. No live check was run in Stage 2.10.

Capability environment values must be JSON objects with exactly these eight boolean fields. This JSON Schema describes the shape; it is **not** a value to put in an environment variable:

```json
{
  "type": "object",
  "required": [
    "text_chat",
    "streaming",
    "function_tools",
    "streamed_tool_calls",
    "json_object_output",
    "json_schema_output",
    "token_usage_reporting",
    "streaming_usage_reporting"
  ],
  "additionalProperties": false,
  "properties": {
    "text_chat": {"type": "boolean"},
    "streaming": {"type": "boolean"},
    "function_tools": {"type": "boolean"},
    "streamed_tool_calls": {"type": "boolean"},
    "json_object_output": {"type": "boolean"},
    "json_schema_output": {"type": "boolean"},
    "token_usage_reporting": {"type": "boolean"},
    "streaming_usage_reporting": {"type": "boolean"}
  }
}
```

No provider capability values are asserted here. Set each boolean from evidence for the exact provider/model; leave a capability false unless it has passed a relevant check. The existing helper covers chat, SSE completion, tools, streamed tool arguments, ordinary token usage and JSON-object mode. It does not verify JSON Schema output or usage chunks in streams; do not mark those true based on this helper.

The fastest single prompt check for both configured providers is:

```powershell
.\.venv\Scripts\python.exe -m scripts.provider_smoke --provider both --capability chat --execute
```

For the helper's supported checks, run:

```powershell
.\.venv\Scripts\python.exe -m scripts.provider_smoke --provider both --capability all --execute
```

That makes up to six bounded requests per configured provider, without retries. Only run it after confirming each provider account is eligible for free-tier calls and billing is disabled; requests are live and may consume quota. Current capability matrix: **all checks remain unrun**. No mock test establishes real-provider success. Account quotas, free-tier eligibility, usage semantics, streaming/tool behavior and prices require separate operator verification.

## Stage 2.3 Gemini adapter

`GeminiAdapter` now implements the documented OpenAI-compatible chat-completions endpoint with an injected HTTPX `AsyncClient`, a `SecretStr` credential, and explicitly configured capabilities per model. It does not choose a model or assume capabilities for any Gemini model. The URL and bearer authorization form were checked against the current [Google AI Studio OpenAI compatibility documentation](https://aistudio.google.com/docs/openai).

Deterministic HTTPX mock tests cover payloads, response normalization, streaming event parsing and cleanup, error mapping, and safe diagnostics. These tests establish only local adapter behavior. **No live Gemini request has been made.** Actual model eligibility, quota, usage reporting, streamed tool calls, JSON Schema behavior, and the assumption that a complete SSE stream ends with `[DONE]` plus a finish reason require separately authorized verification. The Stage 2.7 gateway SSE response transport is implemented and locally tested.

## Stage 2.4 Groq adapter and shared transport

`GroqAdapter` uses the [documented Groq OpenAI-compatible base URL](https://console.groq.com/docs/openai), an injected reusable HTTPX `AsyncClient`, a private `SecretStr` key, and explicit capability metadata for each configured model. It sends no provider request during construction or import. No model ID or feature support is hardcoded. Groq documents that it may convert `temperature=0` to a small positive value; the adapter preserves the caller's zero in the outgoing payload and does not invent a translation.

Gemini and Groq now share alias-aware payload construction, controlled response normalization, status and transport error mapping, `Retry-After` parsing, and incremental SSE handling. The endpoint, credential, model list, and capability declarations remain provider-specific. Mock tests verify these code paths and independent credentials; **neither provider has been called live**.

The shared streaming contract supports **one choice at index 0**, allows usage-only chunks after the finish event, and requires a finish reason followed by the SSE `[DONE]` marker. Each SSE event is limited to **64 KiB**, counted incrementally in bytes, including comments and line separators. Oversized lines, oversized multiline events, and unterminated events raise a safe protocol error and close the response. Actual provider termination patterns still require live verification. HTTPX's finite connect/read/write/pool timeouts are per-operation safeguards, not an end-to-end deadline; overall deadline policy remains for Stage 3.
