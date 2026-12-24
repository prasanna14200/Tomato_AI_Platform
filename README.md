# Tomato AI Platform

An internal multi-provider LLM gateway planned for about 40 product teams. The current gateway has team-key authentication, Gemini and Groq provider adapters, and a text-only OpenAI-compatible Chat Completions subset with non-streaming and SSE responses. Stage 3.1 adds routing contracts and offline candidate discovery; production routing, persistence, and live provider compatibility remain pending.

## Local setup (Python 3.11)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e '.[dev]'
```

Copy `.env.example` to `.env` when local settings are needed. Keep `.env` private. The app reads `.env` from the working directory or environment variables. `API_KEY_PEPPER` must contain at least 32 bytes of protected material for authentication; no default team, key, or pepper is created. The in-memory team repository is for development and tests, and loses records on restart. Outside the gated evaluation hook, there is no public key-management route.

For the default `services.gateway.main:app` entry point, configure `GEMINI_API_KEY`, `GEMINI_MODEL`, and `GEMINI_MODEL_CAPABILITIES_JSON` for Gemini, or the corresponding `GROQ_*` variables for Groq. Each capability JSON value must be one object with **all eight explicit boolean fields**: `text_chat`, `streaming`, `function_tools`, `streamed_tool_calls`, `json_object_output`, `json_schema_output`, `token_usage_reporting`, and `streaming_usage_reporting`. Choose the values for the selected model from operator evidence; a declaration is provisional until live verified. A missing or invalid declaration leaves that provider unregistered. No provider request occurs during import or startup. For restricted evaluation provisioning, also set `ENABLE_EVAL_HOOKS=true`, `EVAL_DEFAULT_PROVIDER` and `EVAL_DEFAULT_MODEL` to a registered target. The hook is disabled by default. Normal teams and their defaults still require trusted provisioning through `create_app` or future durable storage.

## Gateway

```powershell
.\.venv\Scripts\python.exe -m uvicorn services.gateway.main:app --host 127.0.0.1 --port 8000
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

`POST /v1/chat/completions` accepts the strict Stage 2.1 request subset and a team key in `Authorization: Bearer <key>`. With `stream=false`, it returns a normalized JSON completion. With `stream=true`, it returns `text/event-stream`: each chunk is a UTF-8 `data: {JSON}\n\n` event, followed by one `data: [DONE]\n\n` after successful completion. Function tool definitions and returned tool calls pass through, but the gateway does not execute tools. Missing token usage is omitted.

The gateway validates and fetches the first provider chunk before sending HTTP 200 headers, so initial provider failures retain their mapped HTTP status. After headers are sent, a failure uses a gateway-specific `event: error` with a safe top-level `error` JSON envelope and no `[DONE]`. Clients should treat that event as failure even though HTTP status remains 200. This convention still needs supported-client verification. The upstream stream closes on completion, cancellation, disconnection, or downstream send failure; the shared HTTP client remains open. Proxy buffering and compression behavior need deployment verification.

## Organizer evaluation hooks

`ENABLE_EVAL_HOOKS` defaults to false. When false, both evaluation routes return 404 and are absent from OpenAPI. For a restricted evaluation deployment, set `ENABLE_EVAL_HOOKS=true`, configure `API_KEY_PEPPER`, register at least one provider with explicit capabilities, and configure `EVAL_DEFAULT_PROVIDER` plus `EVAL_DEFAULT_MODEL` (or pass a trusted `eval_default_target` to `create_app`). Provisioning fails with 503 if any of these are unavailable or the target is unsupported. Disable the hooks outside the evaluation window. The provisioning route has no additional authentication because the retained organizer contract does not specify one; exposing it publicly would allow arbitrary key creation and is a deployment security risk.

`POST /api/eval/team` accepts a JSON object with optional `rpm` (integer 1–10,000, default 60), `budget_inr` (exact rupees with at most two decimal places, 0–1,000,000, default 1,000), and `blocked_topics` (up to 32 nonblank strings of at most 100 characters, default empty). `0` budget is accepted as an explicit setting; no rate, budget, or topic enforcement exists yet. Extra fields and malformed values return a fixed, sanitized 400 error. A successful request returns HTTP 200 `{"api_key":"tomato_..."}` with `Cache-Control: no-store`. These bounds, defaults, status and response envelope are proposed local assumptions because the retained organizer brief does not specify them. Each call creates a new isolated team and key; the key is delivered once, and only its HMAC digest is stored. Evaluation teams and policies are in memory and disappear on restart.

`GET /api/eval/providers` returns HTTP 200 `{"providers":["gemini","groq"]}` when those names are registered, sorted lexically; an empty registry returns `{"providers":[]}`. This envelope is a proposed assumption. Discovery reports configuration, not live availability, and does not contact providers. The future `X-Tomato-Chaos: fail-provider=<name>` header is currently inert. Stage 3 routing should interpret it only per request in restricted evaluation mode and inject a failure before provider dispatch so fallback can be tested without changing global provider state. No chaos-driven fallback exists yet.

## Tool calling

The gateway accepts function tool definitions, `tool_choice`, assistant tool calls, and application-supplied tool result messages. It forwards JSON Schema parameters and model-generated argument strings without executing or repairing them. To complete a tool turn, the application reads the returned `tool_calls`, runs its own approved function, then sends the assistant message and a `tool` message for each result using the same `tool_call_id`. Streaming delivers tool-call indices, IDs, names, and argument fragments incrementally; a fragment need not be valid JSON by itself. Actual business tool execution belongs to the future refund application. Gemini and Groq tool behavior has been checked with mock transports only; selected models and provider-specific restrictions still need live verification.

The default app invents no provider capability declarations or team defaults. Operators may supply provisional capability declarations through the environment, or inject them through `create_app`; existing team defaults require trusted injection. Explicit registered model IDs select their provider. `auto` and unknown model IDs use the authenticated team's configured default; absent defaults return 503. This is static selection, not intelligent routing or allowed-provider policy enforcement. See [architecture](docs/ARCHITECTURE.md), [M1 acceptance](docs/M1_ACCEPTANCE.md), and [decisions](DECISIONS.md).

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

Stage 3.1's `services.gateway.routing` package defines immutable `RoutingPolicy`, `ModelProfile`, `RoutingCandidate`, and `RoutingPlan` values, an in-memory team policy repository, and offline candidate discovery. It is not wired into `ChatService`: the live gateway still uses one static `ModelResolver` target and one provider call. Candidate plans use lexical provider/model order, not cheapest, fastest, or quality ranking. Missing team policy produces an empty plan. Metadata prices are exact INR per million tokens, latency is estimated milliseconds, and quality uses an inclusive 0–100 scale; no real Gemini or Groq values are supplied.

Stage 3.2 adds standalone cheapest ranking. `estimate_tokens()` counts canonical model-facing UTF-8 JSON at a heuristic four bytes per token, plus four tokens per message and two per request. It includes messages, tools, tool choice, tool-call arguments/results, and response-format schemas; transport flags, credentials, and sampling controls are excluded. The output side uses `max_tokens`, `max_completion_tokens`, or a configurable default of 256 as an **estimation limit**, not predicted usage or proof of a provider generation limit. Both counts are bounded at one billion tokens; these software bounds are not provider context windows. `rank_cheapest()` excludes candidates missing either price and sorts exact estimated INR cost ascending, breaking ties by provider/model ID. Ranking cost arithmetic supports prices from zero to INR one billion per million tokens with at most 18 fractional decimal places for nonzero prices and fails on inexact arithmetic. A lexical discovery plan remains unchanged; a separate ranked plan holds the cost order. The input heuristic is not an exact tokenizer or guaranteed conservative budget bound, and ranked costs are not billing records. Stage 4 budgets must use actual usage where available.

Stage 3.3 adds standalone `rank_fastest()` over the same eligible discovery plan. It sorts Decimal estimated latency in milliseconds, with lexical provider/model ties; missing latency is excluded and zero is valid. The generic ranked `score` means estimated INR cost for cheapest and estimated milliseconds for fastest. Fastest candidates may also carry an optional estimated INR cost, but missing pricing does not exclude them; unsupported supplied pricing raises an error. Latency provenance is required, while comparable measurement definitions and workload conditions must be established separately. Estimates are not observed runtime latency. No Gemini or Groq latency data, live measurement, adaptive routing, production chat integration, observability pipeline, or Stage 4 budget enforcement is supplied.

Stage 3.4 adds standalone `rank_quality()` over the same eligible candidates. It excludes missing quality and sorts exact Decimal scores from 0 through 100 in descending order, with lexical provider/model ties. The generic ranked `score` means estimated INR cost ascending for cheapest, estimated milliseconds ascending for fastest, and quality descending for quality. Optional estimated cost may be `None` when pricing is missing; unsupported supplied pricing fails the whole quality plan. Quality provenance does not establish score comparability: evaluation methods, datasets, workload assumptions, and scoring definitions must align. Static synthetic quality scores do not guarantee better responses. Live provider benchmarks, evaluation-framework integration, budget enforcement, and production chat routing remain pending.

Stage 3.5 adds offline provider-failure classification and replay eligibility. It reuses the existing normalized provider errors: rate-limit, timeout, connection and server failures are potentially retryable; authentication, invalid-request, capability, protocol and base provider failures are not. Validated Retry-After seconds are preserved, including zero; no delay is invented. A replay decision also requires an uncommitted gateway response and explicit replay permission. Eligibility authorizes only later policy checks, never another call by itself. Receiving a provider chunk internally is not response commitment; once response start is sent, transparent retry or fallback is blocked. Cancellation is not a retryable provider error. A timeout may already have produced billable provider usage, so future attempts may duplicate usage and cost. At Stage 3.5, attempt limits, deadlines, backoff, budget reservations, scheduling, circuit breakers, fallback and production integration remained future work.

Stage 3.6 adds offline full-jitter backoff and deadline-aware scheduling consideration. The default policy permits three total attempts, including the original, with a 0.5-second base and 4-second local cap; configured bounds are 1-32 attempts, a 0.001-60-second base, and a cap no greater than 3600 seconds. Retry one follows the original call. The ceiling is `min(max_backoff, base * 2 ** (retry_number - 1))`; an injected zero-to-one sample multiplies it without reading global randomness. Scheduling uses the greater of this jittered delay and the provider's existing Retry-After minimum, which is not shortened by the local cap or deadline. It declines when the effective delay equals or exceeds the supplied remaining time. A future executor must derive remaining time from a monotonic deadline and recheck cancellation, response commitment and budget before sending. The positive result permits further checks only; no sleep, provider call, retry loop or production integration occurs here.

Stage 3.7 adds a standalone in-memory circuit breaker per registered provider. CLOSED tracks consecutive rate-limit, timeout, connection and server failures; OPEN blocks until a monotonic cooldown expires; HALF_OPEN admits one recovery probe. A successful probe closes the circuit, while a failed, neutral or abandoned probe starts a fresh cooldown. Atomic admission issues identity-checked permits, and generation changes invalidate stale outcomes. Defaults are five failures, 30 seconds and 1024 live permits per provider; bounds are documented in `DECISIONS.md`. This state is local to one process and assumes provider-wide credential and quota scope. It is not wired into chat execution, and distributed deployment still needs atomic Redis-backed state and permit leases.

Stage 3.8 adds a standalone resilience executor over an already authorized ranked plan. It checks concrete registered targets and capabilities, makes one provider call at a time, retries transient failures under the existing backoff and circuit rules, then considers a different provider for fallback. Registered explicit model IDs stay pinned to their exact targets; unknown IDs may use only a trusted single default target, matching the current resolver. A trusted async authorization callback must approve every invocation; this is not budget accounting. Defaults are four total attempts and a 30-second overall deadline. The first streamed chunk handed to the caller ends transparent replay. Attempt metadata is separate from OpenAI responses and contains only safe identifiers and outcomes. ChatService and the public endpoint still use their earlier single-provider behavior; durable budgets, production routing integration and distributed resilience remain future work.

Stage 3.9 adds a request-local chaos directive for standalone executor tests. The exact organizer header `X-Tomato-Chaos: fail-provider=gemini` can be parsed only for a registered provider and requires enabled evaluation configuration plus an authenticated team present in the trusted evaluation policy store. The executor skips that provider without making a provider call or changing shared circuit health, then may use an already authorized alternative. Synthetic evidence stays separate from real attempt records; explicit model requests never gain a substitute. The public chat endpoint does not use this path yet. Stage 3.10 must connect the trusted header and identity boundary to HTTP execution.

Production PostgreSQL authentication and routing-policy persistence, distributed revocation, ranking, retries, circuit breakers, fallback, health filtering, policy enforcement, public chaos integration, cache, guardrails, workers, frontend, and deployment remain future work. The complete M1 milestone is not finished.
