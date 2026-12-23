# Tomato AI Platform

An internal multi-provider LLM gateway planned for about 40 product teams. The current gateway has team-key authentication, Gemini and Groq provider adapters, and a text-only OpenAI-compatible Chat Completions subset with non-streaming and SSE responses. Production persistence, routing policy, and live provider compatibility remain pending.

## Local setup (Python 3.11)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e '.[dev]'
```

Copy `.env.example` to `.env` when local settings are needed. Keep `.env` private. The app reads `.env` from the working directory or environment variables. `API_KEY_PEPPER` must contain at least 32 bytes of protected material for authentication; no default team, key, or pepper is created. The in-memory team repository is for development and tests, and loses records on restart. There is no public key-management route.

## Gateway

```powershell
.\.venv\Scripts\python.exe -m uvicorn services.gateway.main:app --host 127.0.0.1 --port 8000
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

`POST /v1/chat/completions` accepts the strict Stage 2.1 request subset and a team key in `Authorization: Bearer <key>`. With `stream=false`, it returns a normalized JSON completion. With `stream=true`, it returns `text/event-stream`: each chunk is a UTF-8 `data: {JSON}\n\n` event, followed by one `data: [DONE]\n\n` after successful completion. Function tool definitions and returned tool calls pass through, but the gateway does not execute tools. Missing token usage is omitted.

The gateway validates and fetches the first provider chunk before sending HTTP 200 headers, so initial provider failures retain their mapped HTTP status. After headers are sent, a failure uses a gateway-specific `event: error` with a safe top-level `error` JSON envelope and no `[DONE]`. Clients should treat that event as failure even though HTTP status remains 200. This convention still needs supported-client verification. The upstream stream closes on completion, cancellation, disconnection, or downstream send failure; the shared HTTP client remains open. Proxy buffering and compression behavior need deployment verification.

## Tool calling

The gateway accepts function tool definitions, `tool_choice`, assistant tool calls, and application-supplied tool result messages. It forwards JSON Schema parameters and model-generated argument strings without executing or repairing them. To complete a tool turn, the application reads the returned `tool_calls`, runs its own approved function, then sends the assistant message and a `tool` message for each result using the same `tool_call_id`. Streaming delivers tool-call indices, IDs, names, and argument fragments incrementally; a fragment need not be valid JSON by itself. Actual business tool execution belongs to the future refund application. Gemini and Groq tool behavior has been checked with mock transports only; selected models and provider-specific restrictions still need live verification.

The default app deliberately has no provider capability declarations or team defaults. A deployment must inject verified model capability declarations and trusted per-team default targets through `create_app`; it also needs valid provider keys/model IDs and provisioned team records. Explicit registered model IDs select their provider. `auto` and unknown model IDs use the authenticated team's configured default; absent defaults return 503. This is static selection, not intelligent routing or allowed-provider policy enforcement. See [architecture](docs/ARCHITECTURE.md) and [decisions](DECISIONS.md).

`/health/ready` reports **bootstrap readiness only**. It does not test authentication storage, databases, Redis, or providers.

## Tests and lint

```powershell
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m pytest -q
```

## Explicit provider checks

Set `GEMINI_API_KEY` and `GEMINI_MODEL`, or `GROQ_API_KEY` and `GROQ_MODEL`, in a private `.env` or process environment. Choose a model available to your account. Confirm account eligibility and billing settings first. The command below makes up to six requests per selected provider, has finite timeouts, and does not retry.

```powershell
.\.venv\Scripts\python.exe -m scripts.provider_smoke --provider both --capability all --execute
.\.venv\Scripts\python.exe -m scripts.provider_smoke --provider groq --capability tools --execute
```

Without `--execute`, every capability is `SKIPPED` and no provider call occurs. `UNVERIFIED` JSON output means valid JSON was observed; it does not prove schema enforcement. Details are in [provider verification](docs/PROVIDER_VERIFICATION.md). No live provider capability has been verified.

## Current limitations

Production PostgreSQL authentication persistence, distributed revocation, routing, retries, fallback, budgets, cache, guardrails, organizer evaluation endpoints, workers, frontend, and deployment remain future work. The complete M1 milestone is not finished.
