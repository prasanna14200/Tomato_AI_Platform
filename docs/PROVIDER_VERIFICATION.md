# Provider verification

The candidate OpenAI-compatible endpoints are documented by [Google AI Studio](https://aistudio.google.com/docs/openai) and [Groq](https://console.groq.com/docs/openai). Groq's [structured output documentation](https://console.groq.com/docs/structured-outputs) distinguishes JSON object mode from schema enforcement. These references were accessed during Stage 1.6 implementation; they do not establish account eligibility or live compatibility for a selected model.

| Provider | Candidate base URL | Selected model | Live outcome |
| --- | --- | --- | --- |
| Gemini | `https://generativelanguage.googleapis.com/v1beta/openai/` | Unverified; configure `GEMINI_MODEL` | Not run |
| Groq | `https://api.groq.com/openai/v1/` | Unverified; configure `GROQ_MODEL` | Not run |

The utility checks chat, SSE content and finish reason, tool name and JSON arguments, assembly of streamed tool arguments, provider-reported token usage, and JSON output shape. Valid JSON alone receives `UNVERIFIED` for schema enforcement. HTTP 400/422 receives `UNSUPPORTED` as a provisional classification; model eligibility and request compatibility require inspection without exposing secrets.

Actual capability matrix: **all six checks for both providers are SKIPPED until explicitly executed with eligible account configuration**. No mock test is evidence of real-provider success. Account quotas, free-tier eligibility, usage format, streaming/tool behavior, structured-output mode, and pricing remain unresolved.

Run `python -m scripts.provider_smoke --provider both --capability all --execute` only after private credentials and chosen models are configured. The utility makes at most six requests per provider, with finite timeouts and no retries. Record dated real outcomes here after review.
