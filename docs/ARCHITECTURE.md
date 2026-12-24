# Architecture

The monorepo will contain independently runnable gateway, control plane, trace worker, evaluation worker, refund agent, and React admin frontend. Gateway bootstrap, provider adapters, internal team-key authentication, and a chat endpoint with JSON and SSE responses exist. Production routing and the other services remain pending. Future locations may include `services/control_plane/`, `workers/trace/`, `workers/evaluation/`, `agents/refund/`, and `frontend/`; no empty modules are generated for them now.

## Boundaries and communication

- Gateway handles team auth, routing, provider adapters, budgets, rate limits, cache, guardrails, prompt resolution, and telemetry. It reads cached policy/configuration, so requests do not require synchronous control-plane HTTP calls.
- Control plane manages durable team settings, credentials metadata, prompt versions, and admin operations. It publishes versioned configuration changes.
- Trace worker consumes versioned sanitized trace events asynchronously. Secrets and raw sensitive payloads must not enter telemetry.
- Evaluation worker calls the authenticated gateway with explicit model and prompt version, controlled cache bypass, and no silent model substitution.
- Refund agent calls LLM providers only through the gateway. It must not contain provider credentials.
- React frontend talks to control-plane admin APIs.

## Data ownership

PostgreSQL with pgvector is planned for durable records and vectors; Redis for operational state and asynchronous queues. Each service owns its schema/tables and migrations. Gateway operational state is distinct from control-plane durable settings, trace storage, and evaluation results. Cross-service data is exchanged through APIs or versioned events, not shared table writes. Exact table mapping remains a later design task.

## Future full request lifecycle

Authenticate team key; resolve policy and prompt; apply rate/budget checks and guardrails; select model/provider; check team-isolated cache; call provider with bounded retry/fallback policy; validate output; account for actual usage; emit sanitized versioned trace event; return OpenAI-compatible response or SSE stream. Stage 2.6 implements only authentication, deterministic model selection, capability validation, one provider completion, and response serialization.

## Stage 3.1 routing contracts and candidate boundary

`services.gateway.routing` is an offline planning package. `RoutingPolicy` records one trusted team strategy identifier (`cheapest`, `fastest`, or `quality`) and an optional immutable allowed-provider set. No policy-management HTTP route exists. `InMemoryRoutingPolicyRepository` stores separate per-team policies behind an async lock; records disappear on restart and are not shared across processes. Missing policy fails closed as an empty `RoutingPlan` with `policy=None`. An explicitly empty allowed-provider set also yields no candidates.

`ModelProfile` reuses `ResolvedTarget` and stores optional exact `Decimal` prices in INR per million input/output tokens, optional estimated latency in milliseconds, optional quality score on the inclusive 0–100 scale, and required provenance whenever a metric is present. `None` means unknown and is distinct from Decimal zero. No actual provider price, latency, quality, or live capability is inferred. `RoutingCandidate` pairs a profile with existing `ModelCapabilities`; `RoutingPlan` holds an immutable tuple with unique targets in lexical provider/model order. The lexical order is stable discovery order, not a ranking result.

`CandidateDiscovery` takes registered adapters and trusted team policy, then excludes providers outside the allowed set and individual models that fail the existing capability validator. A different eligible model remains available when another is unsupported. It makes no provider call and performs no health filtering. The eligibility loop is the boundary where a future health snapshot can filter candidates before ranking; health tracking is not implemented. The package is not connected to `ChatService` or `ModelResolver`, so current explicit and unknown-model behavior is unchanged. Ranking, retries, circuit breakers, fallback, and request-scoped chaos injection belong to later Stage 3 work.

## Stage 3.2 standalone cheapest ranking

The token-count bounds below are software contracts, not provider context windows. The input estimate is neither an exact tokenizer nor a guaranteed conservative budget bound. The output limit is an estimation input, not proof of the provider's actual generation limit or length. Ranked cost is not a billing record. Tool choice and aliased JSON Schema fields are included in the model-facing estimate.

Cost calculation uses a fresh 64-digit, round-half-even Decimal context with exponent limits -100 to 100 and an `Inexact` trap, independent of caller context. Nonzero ranking prices must have at most 18 fractional digits; zero prices may carry any exponent and are normalized before arithmetic. Generic `ModelProfile` values permit any finite nonnegative Decimal, while ranking applies its documented magnitude and scale bounds.

`TokenEstimate` holds a nonnegative heuristic input count and an output-token **limit**, each capped at one billion. `estimate_tokens()` serializes only model-facing message, tool and response-format fields with stable JSON ordering and UTF-8, counts one token per four bytes rounded up, then adds four tokens per message and two per request. It includes system/user/assistant history, tool definitions and parameters, assistant tool-call arguments, tool responses, and JSON Schema response formats. It omits transport and authentication fields. The output bound comes from `max_tokens`, `max_completion_tokens`, or a configurable positive default of 256. The heuristic is deterministic and Unicode-aware but not an exact provider tokenizer or predicted output usage.

`estimate_cost_inr()` computes `(input_tokens × input_inr_per_million_tokens + output_limit × output_inr_per_million_tokens) / 1,000,000` using Decimal with an inexact-arithmetic trap. Supported ranking prices are zero through INR 1,000,000,000 per million tokens with at most 18 fractional digits for nonzero prices; out-of-range metadata raises a configuration error instead of silently rounding. Missing input or output price makes a candidate unrankable; Decimal zero remains valid. The amount is a request-size estimate using an output limit, not actual billing or a Stage 4 budget debit.

`rank_cheapest()` accepts only a `cheapest` discovery plan, prices each eligible candidate, excludes incomplete pricing, then sorts by exact estimated cost and lexical provider/model ties. It returns an immutable `RankedPlan` that retains the original lexical `RoutingPlan`; an all-unpriced or empty discovery plan yields an empty ranked tuple. The generic ranked contract carries strategy-specific scores; Stage 3.3 fastest ranking is documented below, while quality ranking remains deferred. The code makes no provider request and is not connected to `ChatService`; retries, fallback, circuit breakers, health tracking, chaos injection, and actual budget accounting remain deferred.

## Stage 3.3 standalone fastest ranking

`rank_fastest(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan` accepts only a discovery plan with a `fastest` policy. It retains eligible candidates whose `ModelProfile.latency_estimate_ms` is present, including Decimal zero, and sorts by ascending estimated milliseconds with lexical provider/model ties. The original discovery plan remains lexical and unchanged. A valid plan with no measured candidates yields an empty ranked tuple; a missing policy is rejected, matching cheapest ranking. The generic `RankedCandidate.score` is estimated INR cost for cheapest and estimated latency milliseconds for fastest; quality ranking remains deferred.

Each fastest-ranked candidate carries optional `estimated_cost_inr` from `estimate_cost_inr()`. Missing input or output pricing leaves cost `None` and does not affect latency eligibility. Unsupported supplied prices raise the existing configuration error; they are not ignored. Cost does not break latency ties and is not a billing record or budget debit. Latency metadata requires provenance, but a provenance string alone does not establish comparability. Profiles must use comparable measurement definitions and workload assumptions for meaningful ordering. Estimated latency is distinct from observed runtime latency. No real provider measurements, live probes, EWMA, rolling percentiles, adaptive routing, observability pipeline, production chat wiring, or Stage 4 budget enforcement is implemented.

## Organizer API contracts to preserve

| Contract | Required future behavior |
| --- | --- |
| `POST /v1/chat/completions` | Text-only OpenAI-compatible subset with JSON and SSE responses. Bearer team API key required. Tools are transported but not executed. Unknown models use a configured team default. Full team policy is pending. |
| `POST /api/eval/team` | Environment-gated; optional `rpm`, `budget_inr`, `blocked_topics`; returns `api_key`. |
| `GET /api/eval/providers` | Environment-gated discovery; names match chaos identifiers. |
| `X-Tomato-Chaos: fail-provider=provider_name` | Request-scoped simulated provider failure. |

The chat and two environment-gated evaluation endpoints are implemented gateway routes. Chaos injection and fallback remain future work. The retained brief does not define exact evaluation defaults, response envelopes, status codes, or an additional authentication requirement; the Stage 2.9 choices below are local assumptions pending organizer confirmation.

## Team authentication foundation (Stage 2.5)

The gateway has an internal authentication service, an async repository contract, and a reusable FastAPI dependency. A generated team credential uses 32 cryptographically random bytes and a `tomato_` prefix. Only an HMAC-SHA256 digest is stored with key and team metadata; hashing is not encryption. `API_KEY_PEPPER` is required for auth service construction and must contain at least 32 bytes of protected material generated with a cryptographically secure source. Bootstrap health routes do not require it. No default pepper, development key, or auth cache exists. The only public issuance route is the gated Stage 2.9 evaluation hook.

Authentication validates one Bearer header, looks up the digest, checks revocation and team status, and returns identity exclusively from server-side records. Unknown, malformed, revoked, and disabled-team credentials share a generic HTTP 401 error with `WWW-Authenticate: Bearer`. Missing configuration or repository failure produces HTTP 503. Both use the OpenAI-shaped `error` envelope. The chat route uses this dependency. Stage 2.9 uses the same AuthService for evaluation key issuance.

## Stage 2.6 chat endpoint

At startup, the application creates one reusable HTTPX client, authentication repository and service, provider registry, model resolver, and chat service. The client has finite connection/read/write/pool timeouts and does not follow redirects. The application closes its own client on shutdown or partial startup failure; externally injected clients remain the injector's responsibility. No startup provider request occurs. Health readiness remains bootstrap-only.

The default application registers a provider only when its key, model ID, and complete explicit model capability declaration are present. The declaration may come from trusted environment JSON or direct `create_app` injection. Invalid or partial environment declarations leave the provider unregistered without a provider request. Capabilities are provisional until account-specific live verification. Existing team defaults are injected trusted configuration keyed by authenticated team ID; the evaluation default may come from `EVAL_DEFAULT_PROVIDER` and `EVAL_DEFAULT_MODEL`. An explicit registered model selects its provider. `auto` or an unknown model uses that team's default; a missing default returns 503. Ambiguous model IDs and invalid injected defaults are rejected at configuration time. This static resolver is not intelligent routing, allowed-provider policy enforcement, or cost/latency/quality selection; those belong to Stage 3.

`POST /v1/chat/completions` validates the existing request schema and team credential, resolves one concrete target, checks model-specific capabilities, calls exactly one adapter, and serializes the normalized response with wire aliases. Assistant `content: null` with tool calls, actual finish reason, and actual usage are retained. Missing usage remains absent. Tool declarations and tool-call responses pass through; the gateway does not execute tools. Stage 2.6 implemented non-streaming JSON; Stage 2.7 adds gateway SSE.

## Stage 2.7 SSE response lifecycle

For `stream=true`, ChatService validates the selected model's streaming capabilities and owns the delegated adapter generator. The HTTP layer prefetches and revalidates the first normalized chunk before sending response headers. Empty or invalid first chunks and initial provider errors therefore use the existing safe HTTP error mappings. Once HTTP 200 is committed, each subsequent normalized chunk is serialized as UTF-8 `data: {JSON}\n\n` with external aliases, partial tool arguments, explicit nulls, and actual usage. A successful stream requires a finish reason and ends with exactly one `data: [DONE]\n\n`. A truncated stream produces an error event. A usage-only chunk has empty `choices` and actual usage; empty `choices` without usage is invalid.

The response and application ASGI boundary close the owned generator on completion, cancellation, disconnection, send failure, and response abandonment. The adapter and shared transport close their nested generators and HTTP response; the application-owned HTTPX client remains open. Starlette's receive-side disconnection behavior and send-side disconnect behavior were checked with direct ASGI tests. Consumption is incremental, without an intermediate queue or artificial delay. An upstream failure after headers sends a gateway-specific `event: error` containing a sanitized top-level `error` envelope if the connection is writable; it does not send `[DONE]` or another HTTP response start. Clients need verification of this error convention. Deployment-level buffering and compression remain unverified, as does live Gemini/Groq stream compatibility. Overall deadlines and production concurrency limits remain future work.

Errors use a top-level OpenAI-style `error` envelope with fixed safe diagnostics. Invalid schema and unsupported capabilities return 400; provider rate limits 429 with bounded `Retry-After`; provider timeouts 504; provider connection, server, authentication, protocol, and unclassified request rejection 502; unavailable auth/chat configuration 503; unexpected failures generic 500. Provider authentication failures never become team-authentication 401. No raw provider body, credential, message, or tool argument is included in an error.

## Stage 2.8 tool transport boundary

The gateway validates and transports function names, descriptions, JSON Schema parameters, `tool_choice`, assistant `tool_calls`, and application-authored tool result messages. An assistant tool call carries an ID and an argument string. The consuming application owns argument parsing, business validation, function execution, and the next request; it includes the returned assistant tool-call message and a `tool` message with the same `tool_call_id` for each result. The gateway does not import functions, execute model-generated code, repair argument strings, or initiate payments. Structural request validation does not impose provider-specific conversation restrictions without a documented compatibility requirement.

For streaming, normalized tool-call deltas retain each index, ID, function name, and partial argument fragment in arrival order. Fragments may be incomplete JSON. The gateway SSE layer forwards them incrementally and emits `[DONE]` only after successful upstream completion. Deterministic authenticated tests with the real Gemini and Groq adapters use mock HTTP transports to verify two-turn calls, multiple tool calls, interleaved streamed fragments, and sanitized failures. These tests do not establish live model support, provider-specific `tool_choice` behavior, or comprehensive PII protection. Live provider verification and later guardrails remain pending.

The in-memory repository is only for deterministic tests and local development. It is instance-scoped and serialized with an async lock, but loses records on restart and does not coordinate processes. Production authentication requires PostgreSQL-enforced unique identifiers and digests, foreign keys, transactional issuance and revocation, secure pepper operations, and a pepper rotation/migration procedure. Indexed digest lookup is not constant-time; `hmac.compare_digest` is used for direct digest comparison. Distributed revocation races and broader timing side channels remain outside Stage 2.5.

## Stage 2.9 evaluation hook boundary

`ENABLE_EVAL_HOOKS` conditionally registers the two organizer routes at application creation; disabled routes are 404 and absent from OpenAPI. A restricted evaluation deployment must supply a pepper, a registered provider with explicit capability declaration, and a trusted default target from `EVAL_DEFAULT_PROVIDER` plus `EVAL_DEFAULT_MODEL` or `create_app(eval_default_target=...)`. Provisioning creates a generated `eval_` team ID, stores a bounded policy in an application-local store, registers that team's trusted default target, and issues an independent key through AuthService. Failure or cancellation before the credential body is accepted triggers bounded compensation: disable the team, remove local policy/default state, and revoke a known issued key if disabling fails. Compensation failure can leave active records; this in-memory flow is not atomic. The credential response carries `Cache-Control: no-store`; only its HMAC digest is retained. The in-memory repository and policy store have no cross-process coordination or restart durability.

The proposed request defaults are 60 rpm, INR 1,000 and no blocked topics. Valid bounds are 1–10,000 rpm, INR 0–1,000,000 with two decimal places, and at most 32 nonblank topic strings of length at most 100. Zero budget is a valid explicit value. The policy is recorded in integer paise but not enforced. Provisioning returns HTTP 200 with `{"api_key":"..."}`; discovery returns HTTP 200 with `{"providers":[...]}` sorted from the actual registry. These exact envelopes, defaults and status codes are assumptions pending confirmation against the organizer contract. Provider discovery is configuration metadata, not a live health check.

The evaluation provisioning route has no additional authentication requirement in the retained contract. Enable it only behind restricted evaluation access, then disable it outside the evaluation window. Normal chat authentication still applies. `X-Tomato-Chaos: fail-provider=<name>` is documented but inert in Stage 2.9. Stage 3 should validate the name against configured providers and apply a request-scoped synthetic failure immediately before provider dispatch, inside the routing executor, without global provider state mutation. No fallback exists yet.

## Deployment profiles (proposed)

Local: separate Python processes for logical services, React dev server, PostgreSQL/pgvector, and Redis. Docker may help but is not needed for Stage 1.6. Cloud: independently deployable services and managed PostgreSQL/Redis; a combined service profile may be considered for low-cost hosting, subject to organizer acceptance and resource verification. Neither profile is deployed or verified.

