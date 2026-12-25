# Tomato AI Platform

An internal multi-provider LLM gateway planned for about 40 product teams. The current gateway has team-key authentication, Gemini and Groq provider adapters, and an OpenAI-compatible Chat Completions subset with JSON and SSE responses. Stage 3.10 connects trusted routing and resilience to that endpoint. Production persistence and live provider compatibility remain pending.

## Local setup (Python 3.11)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e '.[dev]'
```

Copy `.env.example` to `.env` when local settings are needed. Keep `.env` private. The app reads `.env` from the working directory or environment variables. `API_KEY_PEPPER` must contain at least 32 bytes of protected material for authentication; no default team, key, or pepper is created. The in-memory team repository is for development and tests, and loses records on restart. Outside the gated evaluation hook, there is no public key-management route.

For the default `services.gateway.main:app` entry point, configure `GEMINI_API_KEY`, `GEMINI_MODEL`, and `GEMINI_MODEL_CAPABILITIES_JSON` for Gemini, or the corresponding `GROQ_*` variables for Groq. Each capability JSON value must be one object with **all eight explicit boolean fields**: `text_chat`, `streaming`, `function_tools`, `streamed_tool_calls`, `json_object_output`, `json_schema_output`, `token_usage_reporting`, and `streaming_usage_reporting`. Choose the values for the selected model from operator evidence; a declaration is provisional until live verified. A missing or invalid declaration leaves that provider unregistered. No provider request occurs during import or startup. For restricted evaluation provisioning, also set `ENABLE_EVAL_HOOKS=true`, `EVAL_DEFAULT_PROVIDER` and `EVAL_DEFAULT_MODEL` to a registered target. The hook is disabled by default. Normal teams and their defaults still require trusted provisioning through `create_app` or future durable storage.

## Routed evaluation startup

The ordinary `uvicorn services.gateway.main:app` command activates Stage 3.10 routing when `ROUTING_CONFIG_FILE` names a valid operator-owned UTF-8 JSON file. Copy [the synthetic example](docs/routing-config.example.json) to `routing-config.local.json`, set `ROUTING_CONFIG_FILE=routing-config.local.json` in private `.env`, and edit the file's model IDs to match the registered `GEMINI_MODEL` and `GROQ_MODEL`. Set `API_KEY_PEPPER`, both providers' credentials and complete capability declarations, `ENABLE_EVAL_HOOKS=true`, and `EVAL_DEFAULT_PROVIDER`/`EVAL_DEFAULT_MODEL` to a registered target. Run the gateway command below, then provision an evaluation key with `POST /api/eval/team` and use that key on `POST /v1/chat/completions` with `model: "auto"`. Change `evaluation_policy.strategy` to `cheapest`, `fastest`, or `quality` between deployments to exercise each strategy. Restrict access to the unauthenticated provisioning route at deployment ingress.

The example's INR prices, latency and quality scores are **synthetic demonstration metadata**, not verified provider measurements or billing rates. Supply operator-evidenced values and provenance for an operational ranking. Prices are exact decimal strings in INR per million tokens; latency is estimated milliseconds; quality is a configured 0–100 evaluation score. Every evaluation policy must explicitly list allowed registered providers; an empty list denies all. Profiles must name registered targets and carry all fields, using `null` for unknown metrics. Missing strategy metrics exclude candidates; no values are inferred. The file parser rejects duplicate definitions, malformed types, unknown fields, unsupported price bounds, invalid provenance, files over 64 KiB, BOM and null bytes with a fixed diagnostic. No client request can change the file.

With no routing file, the module-level app retains the earlier static resolver for non-evaluation traffic. With evaluation hooks enabled but no trusted evaluation routing policy, `POST /api/eval/team` returns 503, so a documented M2 evaluation deployment cannot silently provision legacy-only teams. The Stage 2 compatibility path is an explicit `create_app(legacy_eval_compat=True)` injection for local fixtures; it does not activate routing, and chaos requests fail with 503 there. The default app creates no team or key. Single-process in-memory policies, keys and circuit state disappear on restart.

## Gateway

### Local Redis foundation (Stage 4.2)

Redis is optional and disabled by default. When `ENABLE_REDIS_FOUNDATION=true`, the gateway validates `REDIS_URL` and bounded settings, creates one pooled async client in lifespan, and requires a successful `PING` at startup. It closes only its own client. `GET /health/ready` still describes bootstrap readiness; a connected Redis client does **not** mean RPM or budget enforcement is active. The public chat path does not use Redis in Stage 4.2.

Use a local Docker daemon and the dedicated, localhost-bound Redis service:

```powershell
.\.venv\Scripts\python.exe -m pip install -e '.[dev]'
docker compose -f compose.redis.yml up -d
docker compose -f compose.redis.yml exec -T accounting-redis redis-cli PING
# In private .env, set REDIS_URL=redis://127.0.0.1:6379/0 and ENABLE_REDIS_FOUNDATION=true
.\.venv\Scripts\python.exe -m pytest -q tests/unit/test_redis_foundation.py tests/unit/test_redis_lifespan.py
$env:RUN_REDIS_INTEGRATION = '1'
$env:REDIS_TEST_URL = 'redis://127.0.0.1:6379/0'
.\.venv\Scripts\python.exe -m pytest -q tests/integration/test_redis_real.py
Remove-Item Env:RUN_REDIS_INTEGRATION
Remove-Item Env:REDIS_TEST_URL
docker compose -f compose.redis.yml down
```

The Compose service uses Redis 7.4, a 128 MiB Redis memory limit, a 256 MiB container limit, `noeviction`, and an AOF on a named volume. `down` preserves the volume. AOF `everysec` can lose recent writes on crash; this local service is no durable financial ledger. The underlying async Redis connection has an explicit zero-retry policy; the foundation separately reloads and retries once only after a definite `NOSCRIPT`. A timeout or lost connection after a Lua write has an ambiguous outcome and is never replayed automatically. A Lua runtime error does not roll back writes already made by that script. Future financial operations need operation-specific idempotency, durable reconciliation, and fail-closed accounting admission before enforcement can be claimed.

### Internal per-key RPM admission (Stage 4.3)

`RateLimitService` now provides an internal atomic rolling-window admission using an authenticated team's server-side `key_id`, a trusted immutable RPM policy (1–10,000), and a server-generated 128-bit request identity. The window contains timestamps strictly newer than server time minus 60 seconds. Redis stores one sorted set per key and refreshes its 65-second idle TTL only when a new request is admitted. A duplicate identity still in the active window returns its original admission without adding a slot or refreshing its timestamp; it does **not** authorize a second provider invocation. Denied requests add no member. When a policy is lowered below the existing count, Retry-After uses the expiration of the `(count - rpm)`-indexed member, rounded up to whole seconds. A raised policy may admit more requests immediately.

The script uses Redis `TIME` and integer milliseconds. A detected clock rollback that leaves future-dated members fails closed; an arbitrary forward clock jump may expire history early, so this is not a strict elapsed-time guarantee across clock changes. Lost Redis rate history can permit new admissions after restart or data loss; that operational limitation is separate from future financial-ledger durability. Timeout or connection loss leaves admission ambiguous and is never blindly replayed. The caller must retain the same internal request identity and fail closed if it cannot confirm admission. The service is **not wired to the public chat route**: no HTTP 429 or 503 mapping, rate policy provisioning, or RPM enforcement exists yet. Proposed future mappings are 429 for a confirmed denial with validated integer `Retry-After`, and 503 for unavailable admission storage.

The script also rejects wrong argument counts and pre-existing sets above 10,000 members before changing them. An active fractional stored score remains counted; its Retry-After is rounded up. Negative or expired scores are pruned. A Lua error after insertion but before successful `EXPIRE` can leave a conservatively counted member without an idle TTL, because script writes are not automatically rolled back. The per-key member limit does not impose a global memory bound across unlimited distinct keys.

The default unit tests validate Python contracts using scripted replies; they do not execute Lua. To run the actual script against isolated local keys after starting the Compose service above, use the same `RUN_REDIS_INTEGRATION=1` and `REDIS_TEST_URL` variables, then run `.\.venv\Scripts\python.exe -m pytest -q tests/integration/test_rate_limit_real.py`. The real test does not flush the database or other keys.

### Exact modeled attempt costs (Stage 4.4)

`AttemptCost` stores a **nonnegative per-attempt** amount as canonical integer units of `10^-24` INR. Storage accepts at most 38 ASCII digits; exact Decimal input accepts at most 128 coefficient digits. Prices are trusted INR per million tokens; integer multiplication yields exact costs without float arithmetic or rounding. Estimated cost uses the existing request-size heuristic and identifies whether its output allowance came from `max_tokens`, `max_completion_tokens`, or the default of 256. That default is not sent as a provider generation limit or guaranteed spending ceiling. Actual cost uses only explicit validated prompt and completion usage. Missing pricing or usage is never treated as zero, and inconsistent totals fail safely. Neither calculation reserves or settles a budget.

### Standalone team budget reservations (Stage 4.5)

`BudgetReservationService` initializes a trusted team budget only on an explicit provisioning-authorized call, then reserves a modeled `AttemptCost` against that team's Redis hash. The same hash contains the state, attempt record and operation mapping. One guarded `HSET` changes held units, version and both identity fields together. Money is calculated in Python integer units; Lua compares canonical strings and does not perform monetary arithmetic. A duplicate identity returns existing evidence only when its full payload matches. Reservation records have no TTL. The service is internal: no public chat request invokes it or receives budget enforcement. The five existing and three new real Redis tests require `RUN_REDIS_INTEGRATION=1`, `REDIS_TEST_URL`, and a running local Redis service; skipped tests are not execution evidence.

### Standalone provider attempt accounting (Stage 4.6)

Stage 4.6 adds `RESERVED -> IN_FLIGHT` and safe `RESERVED -> RELEASED` transition support plus an explicit `ProviderAttemptAccounting` dependency for the standalone resilience executor. An independent reservation and operation identity are required for each intended provider invocation. Only a newly confirmed, same-generation IN_FLIGHT transition authorizes one adapter call; existing IN_FLIGHT evidence and existing reservation evidence do not grant another permit. Lost replies and cancellation remain ambiguous and preserve possible liability. Release requires trusted non-invocation ownership and an atomic CAS; it never changes settled spending.

Accounting is deliberately not wired into public gateway bootstrap or evaluation provisioning. `ResilienceExecutor` preserves its existing behavior when no accounting dependency is configured. Stage 4.8 adds standalone executor-level streaming accounting: it internally requests usage when needed and settles only one complete usage-only chunk after the finish marker and clean provider termination. Missing, partial, inline, pre-terminal, duplicate, malformed or unsupported usage retains the hold as `UNCERTAIN`; repeated snapshots are never summed. Retry and fallback attempts obtain independent accounting decisions, but circuit-open and synthetic-chaos candidates do not reserve funds. Missing pricing, insufficient budget and ambiguous Redis outcomes block provider invocation.

The Stage 4.6 ownership correction uses identity-bound, one-use authorization receipts. The trusted `BudgetAttemptAccounting` issuer creates a receipt only from a confirmed Redis `NEW` IN_FLIGHT transition. The executor consumes that exact issued object; copies, reconstructed objects, direct construction, and reuse fail. The in-process issuance table holds weak references and removes a receipt on consumption. Other accounting implementations are trusted only if they issue through the same internal confirmed-transition boundary; arbitrary malicious Python executing in the process is outside this guarantee.

### Standalone usage reconciliation (Stage 4.7)

The internal budget service now reconciles `IN_FLIGHT -> SETTLED`, `IN_FLIGHT -> UNCERTAIN`, and trusted late `UNCERTAIN -> SETTLED`. Complete validated provider-reported usage is captured with the original immutable price snapshot. Python computes the exact cost in `10^-24` INR units; one generation-fenced Redis CAS removes the original hold and adds the full actual cost. An excess charge creates a negative available balance and blocks new reservations. Confirmed zero usage settles zero; missing, malformed, conflicting, or incomplete usage cannot silently become zero. UNCERTAIN retains its hold and prior evidence until matching late settlement. Duplicate evidence is idempotent; ambiguous writes are not replayed automatically.

The executor uses a separate bounded, cooperative five-second cleanup allowance to attempt reconciliation after provider completion, failure, cancellation, or an expired provider deadline. If a provider failure's UNCERTAIN transition cannot be confirmed, retry and fallback stop with `ExecutionAccountingError`; liability stays held for operator reconciliation. Cancellation and deadline outcomes remain distinct. No cleanup guarantee is made for an uncooperative dependency. Provider-reported usage is modeled accounting evidence, not proof of final invoice charges. Historical records count toward the 1,024-record cap and financial records have no TTL. Gemini and Groq share the normalizer, but their actual streaming-usage and billing semantics have not been provider-verified; unsupported formats conservatively retain liability. SSE `[DONE]` means the output stream ended, not that financial settlement was confirmed. Public gateway accounting (including SSE) and evaluation provisioning remain disabled until the public integration stage (4.10).

### Running the gateway

```powershell
.\.venv\Scripts\python.exe -m uvicorn services.gateway.main:app --host 127.0.0.1 --port 8000
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

`POST /v1/chat/completions` accepts the strict Stage 2.1 request subset and a team key in `Authorization: Bearer <key>`. With `stream=false`, it returns a normalized JSON completion. With `stream=true`, it returns `text/event-stream`: each chunk is a UTF-8 `data: {JSON}\n\n` event, followed by one `data: [DONE]\n\n` after successful completion. Function tool definitions and returned tool calls pass through, but the gateway does not execute tools. Missing token usage is omitted.

The gateway validates and fetches the first provider chunk before sending HTTP 200 headers, so initial provider failures retain their mapped HTTP status. After headers are sent, a failure uses a gateway-specific `event: error` with a safe top-level `error` JSON envelope and no `[DONE]`. Clients should treat that event as failure even though HTTP status remains 200. This convention still needs supported-client verification. The upstream stream closes on completion, cancellation, disconnection, or downstream send failure; the shared HTTP client remains open. Proxy buffering and compression behavior need deployment verification.

## Organizer evaluation hooks

`ENABLE_EVAL_HOOKS` defaults to false. When false, both evaluation routes return 404 and are absent from OpenAPI. For a restricted evaluation deployment, supply the routed startup configuration above. Provisioning fails with 503 if authentication, a registered default target or a trusted routing policy is unavailable. Disable the hooks outside the evaluation window. The provisioning route has no additional authentication because the retained organizer contract does not specify one; exposing it publicly would allow arbitrary key creation and is a deployment security risk.

`POST /api/eval/team` accepts a JSON object with optional `rpm` (integer 1–10,000, default 60), `budget_inr` (exact rupees with at most two decimal places, 0–1,000,000, default 1,000), and `blocked_topics` (up to 32 nonblank strings of at most 100 characters, default empty). `0` budget is accepted as an explicit setting; no rate, budget, or topic enforcement exists yet. Extra fields and malformed values return a fixed, sanitized 400 error. A successful request returns HTTP 200 `{"api_key":"tomato_..."}` with `Cache-Control: no-store`. These bounds, defaults, status and response envelope are proposed local assumptions because the retained organizer brief does not specify them. Each call creates a new isolated team and key; the key is delivered once, and only its HMAC digest is stored. Evaluation teams and policies are in memory and disappear on restart.

`GET /api/eval/providers` returns HTTP 200 `{"providers":["gemini","groq"]}` when those names are registered, sorted lexically; an empty registry returns `{"providers":[]}`. This envelope is a proposed assumption. Discovery reports configuration, not live availability, and does not contact providers. The authenticated public chat route accepts `X-Tomato-Chaos: fail-provider=<name>` only with evaluation hooks enabled and trusted evaluation policy membership. It skips that provider in the current request without changing shared circuit health; malformed directives return 400 and unauthorized or disabled use returns 403. The evaluation provisioning route must be restricted at deployment ingress.

## Tool calling

The gateway accepts function tool definitions, `tool_choice`, assistant tool calls, and application-supplied tool result messages. It forwards JSON Schema parameters and model-generated argument strings without executing or repairing them. To complete a tool turn, the application reads the returned `tool_calls`, runs its own approved function, then sends the assistant message and a `tool` message for each result using the same `tool_call_id`. Streaming delivers tool-call indices, IDs, names, and argument fragments incrementally; a fragment need not be valid JSON by itself. Actual business tool execution belongs to the future refund application. Gemini and Groq tool behavior has been checked with mock transports only; selected models and provider-specific restrictions still need live verification.

The default app invents no provider capability declarations, team defaults or numeric routing metadata. Operators may supply provisional capability declarations through the environment, a trusted routing file, or explicit `create_app` injection. No public request may set prices, scores, provider permissions or team identity. In routed mode, a missing team policy fails with 503. Registered explicit model IDs remain pinned to their eligible target; `auto` and unknown IDs follow the authenticated team's cheapest, fastest or quality policy. Missing ranking metadata can leave no eligible candidate, also returning 503. The estimates are not bills, observed latency or guaranteed quality. See [architecture](docs/ARCHITECTURE.md), [M1 acceptance](docs/M1_ACCEPTANCE.md), [M2 acceptance](docs/M2_ACCEPTANCE.md), and [decisions](DECISIONS.md).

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

Stage 3.1's `services.gateway.routing` package defines immutable `RoutingPolicy`, `ModelProfile`, `RoutingCandidate`, and `RoutingPlan` values, an in-memory team policy repository, and candidate discovery. Discovery plans retain lexical provider/model order; Stage 3.10 ranks eligible plans for routed teams. Missing team policy fails safely in the public routed path. Metadata prices are exact INR per million tokens, latency is estimated milliseconds, and quality uses an inclusive 0–100 scale; no real Gemini or Groq values are supplied.

Stage 3.2 adds standalone cheapest ranking. `estimate_tokens()` counts canonical model-facing UTF-8 JSON at a heuristic four bytes per token, plus four tokens per message and two per request. It includes messages, tools, tool choice, tool-call arguments/results, and response-format schemas; transport flags, credentials, and sampling controls are excluded. The output side uses `max_tokens`, `max_completion_tokens`, or a configurable default of 256 as an **estimation limit**, not predicted usage or proof of a provider generation limit. Both counts are bounded at one billion tokens; these software bounds are not provider context windows. `rank_cheapest()` excludes candidates missing either price and sorts exact estimated INR cost ascending, breaking ties by provider/model ID. Ranking cost arithmetic supports prices from zero to INR one billion per million tokens with at most 18 fractional decimal places for nonzero prices and fails on inexact arithmetic. A lexical discovery plan remains unchanged; a separate ranked plan holds the cost order. The input heuristic is not an exact tokenizer or guaranteed conservative budget bound, and ranked costs are not billing records. Stage 4 budgets must use actual usage where available.

Stage 3.3 adds standalone `rank_fastest()` over the same eligible discovery plan. It sorts Decimal estimated latency in milliseconds, with lexical provider/model ties; missing latency is excluded and zero is valid. The generic ranked `score` means estimated INR cost for cheapest and estimated milliseconds for fastest. Fastest candidates may also carry an optional estimated INR cost, but missing pricing does not exclude them; unsupported supplied pricing raises an error. Latency provenance is required, while comparable measurement definitions and workload conditions must be established separately. Estimates are not observed runtime latency. No Gemini or Groq latency data, live measurement, adaptive routing, production chat integration, observability pipeline, or Stage 4 budget enforcement is supplied.

Stage 3.4 adds standalone `rank_quality()` over the same eligible candidates. It excludes missing quality and sorts exact Decimal scores from 0 through 100 in descending order, with lexical provider/model ties. The generic ranked `score` means estimated INR cost ascending for cheapest, estimated milliseconds ascending for fastest, and quality descending for quality. Optional estimated cost may be `None` when pricing is missing; unsupported supplied pricing fails the whole quality plan. Quality provenance does not establish score comparability: evaluation methods, datasets, workload assumptions, and scoring definitions must align. Static synthetic quality scores do not guarantee better responses. Live provider benchmarks, evaluation-framework integration, budget enforcement, and production chat routing remain pending.

Stage 3.5 adds offline provider-failure classification and replay eligibility. It reuses the existing normalized provider errors: rate-limit, timeout, connection and server failures are potentially retryable; authentication, invalid-request, capability, protocol and base provider failures are not. Validated Retry-After seconds are preserved, including zero; no delay is invented. A replay decision also requires an uncommitted gateway response and explicit replay permission. Eligibility authorizes only later policy checks, never another call by itself. Receiving a provider chunk internally is not response commitment; once response start is sent, transparent retry or fallback is blocked. Cancellation is not a retryable provider error. A timeout may already have produced billable provider usage, so future attempts may duplicate usage and cost. At Stage 3.5, attempt limits, deadlines, backoff, budget reservations, scheduling, circuit breakers, fallback and production integration remained future work.

Stage 3.6 adds offline full-jitter backoff and deadline-aware scheduling consideration. The default policy permits three total attempts, including the original, with a 0.5-second base and 4-second local cap; configured bounds are 1-32 attempts, a 0.001-60-second base, and a cap no greater than 3600 seconds. Retry one follows the original call. The ceiling is `min(max_backoff, base * 2 ** (retry_number - 1))`; an injected zero-to-one sample multiplies it without reading global randomness. Scheduling uses the greater of this jittered delay and the provider's existing Retry-After minimum, which is not shortened by the local cap or deadline. It declines when the effective delay equals or exceeds the supplied remaining time. A future executor must derive remaining time from a monotonic deadline and recheck cancellation, response commitment and budget before sending. The positive result permits further checks only; no sleep, provider call, retry loop or production integration occurs here.

Stage 3.7 adds an in-memory circuit breaker per registered provider. CLOSED tracks consecutive rate-limit, timeout, connection and server failures; OPEN blocks until a monotonic cooldown expires; HALF_OPEN admits one recovery probe. A successful probe closes the circuit, while a failed, neutral or abandoned probe starts a fresh cooldown. Atomic admission issues identity-checked permits, and generation changes invalidate stale outcomes. Defaults are five failures, 30 seconds and 1024 live permits per provider; bounds are documented in `DECISIONS.md`. Stage 3.10 uses one shared breaker per application process. Distributed deployment still needs atomic shared state and permit leases.

Stage 3.8 adds a resilience executor over an authorized ranked plan. It checks concrete registered targets and capabilities, makes one provider call at a time, retries transient failures under the existing backoff and circuit rules, then considers a different provider for fallback. Stage 3.10 connects it to routed ChatService requests; registered explicit models stay pinned, while unknown IDs are normalized to `auto` in a trusted internal copy before execution. A trusted async authorization callback approves every invocation; this is not budget accounting. Defaults are four total attempts and a 30-second overall deadline. The first streamed chunk handed to the caller ends transparent replay. Attempt metadata is separate from OpenAI responses and contains only safe identifiers and outcomes. Durable budgets and distributed resilience remain future work.

Stage 3.9 adds a request-local chaos directive. The exact organizer header `X-Tomato-Chaos: fail-provider=gemini` can be parsed only for a registered provider and requires enabled evaluation configuration plus an authenticated team present in the trusted evaluation policy store. The executor skips that provider without making a provider call or changing shared circuit health, then may use an already authorized alternative. Synthetic evidence stays separate from real attempt records; explicit model requests never gain a substitute. Stage 3.10 connects the trusted header and identity boundary to HTTP execution.

Production PostgreSQL authentication and routing-policy persistence, distributed revocation and circuit state, real model metadata, health filtering, budget and rpm enforcement, durable observability, cache, guardrails, workers, frontend, and deployment remain future work. The complete M1 and M2 milestones require live provider and deployed verification.
