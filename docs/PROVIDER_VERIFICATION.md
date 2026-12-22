# Provider verification

The candidate OpenAI-compatible endpoints are documented by [Google AI Studio](https://aistudio.google.com/docs/openai) and [Groq](https://console.groq.com/docs/openai). Groq's [structured output documentation](https://console.groq.com/docs/structured-outputs) distinguishes JSON object mode from schema enforcement. These references were accessed during Stage 1.6 implementation; they do not establish account eligibility or live compatibility for a selected model.

| Provider | Candidate base URL | Selected model | Live outcome |
| --- | --- | --- | --- |
| Gemini | `https://generativelanguage.googleapis.com/v1beta/openai/` | Unverified; configure `GEMINI_MODEL` | Not run |
| Groq | `https://api.groq.com/openai/v1/` | Unverified; configure `GROQ_MODEL` | Not run |

The utility checks chat, SSE content and finish reason, tool name and JSON arguments, assembly of streamed tool arguments, provider-reported token usage, and JSON output shape. Valid JSON alone receives `UNVERIFIED` for schema enforcement. HTTP 400/422 receives `UNSUPPORTED` as a provisional classification; model eligibility and request compatibility require inspection without exposing secrets.

Actual capability matrix: **all six checks for both providers are SKIPPED until explicitly executed with eligible account configuration**. No mock test is evidence of real-provider success. Account quotas, free-tier eligibility, usage format, streaming/tool behavior, structured-output mode, and pricing remain unresolved.

Run `python -m scripts.provider_smoke --provider both --capability all --execute` only after private credentials and chosen models are configured. The utility makes at most six requests per provider, with finite timeouts and no retries. Record dated real outcomes here after review.

## Stage 2.3 Gemini adapter

`GeminiAdapter` now implements the documented OpenAI-compatible chat-completions endpoint with an injected HTTPX `AsyncClient`, a `SecretStr` credential, and explicitly configured capabilities per model. It does not choose a model or assume capabilities for any Gemini model. The URL and bearer authorization form were checked against the current [Google AI Studio OpenAI compatibility documentation](https://aistudio.google.com/docs/openai).

Deterministic HTTPX mock tests cover payloads, response normalization, streaming event parsing and cleanup, error mapping, and safe diagnostics. These tests establish only local adapter behavior. **No live Gemini request has been made.** Actual model eligibility, quota, usage reporting, streamed tool calls, JSON Schema behavior, and the assumption that a complete SSE stream ends with `[DONE]` plus a finish reason require separately authorized verification. The Stage 2.7 gateway SSE response transport is not implemented.
