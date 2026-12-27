# Architecture

The monorepo will contain independently runnable gateway, control plane, trace worker, evaluation worker, refund agent, and React admin frontend. Gateway bootstrap, provider adapters, internal team-key authentication, and a chat endpoint with JSON and SSE responses exist. Stage 3.10 integrates trusted routing and resilience; Stages 4.10 and 5.10 add opt-in accounting and guardrail/cache integration. Normal public enforcement is disabled by default. Durable production state and live provider verification remain pending. Future locations may include `services/control_plane/`, `workers/trace/`, `workers/evaluation/`, `agents/refund/`, and `frontend/`; no empty modules are generated for them now.

Stage 6.1 proposes [observability architecture and contracts](OBSERVABILITY_ARCHITECTURE.md). Stage 6.7 adds bounded token and modeled-expenditure observation without modifying Redis financial authority or public endpoints. Stage 6.8 adds opt-in bounded cache and guardrail operation metrics; gateway invalidation telemetry awaits an actual gateway invalidation path. Stage 6.9 adds authenticated tenant-scoped retrieval from the existing trace database. Stage 6.2–6.4 add correlation, event schemas, actual-attempt identity and an opt-in bounded in-memory trace queue. Stage 6.5 adds opt-in SQLite persistence and a bounded supervised worker. Stage 6.6 adds opt-in provider attempt metrics and minimal trusted provider trace-event production. Stage 6.10 connects opted-in gateway event producers to the queue, worker and retrieval path. No public metrics endpoint exists. The original organizer statement and an authoritative Stage 6 substage roadmap are not available in this checkout.

Stage 6.2 adds server-owned request and trace UUID4 identities at the outer HTTP ASGI boundary. Trusted authentication binds the team; request-local `ContextVar` and ASGI state carry the immutable context across JSON and SSE execution, with token reset after owned-stream cleanup. Stage 6.3 adds separate executor-owned actual-attempt identity and version 1 structural trace-event schemas. RPM admission and financial reservations retain separate identities. No runtime event producer, queue, worker, storage, metrics, or retrieval is added.

Stage 4.1 proposes the separate [M3 budget and rate-limiting architecture](BUDGET_ARCHITECTURE.md). Stage 4.2 adds optional application-scoped Redis connectivity, versioned key builders and bounded trusted Lua execution. Stage 4.3 adds atomic per-key RPM admission. Stage 4.4 adds exact modeled and actual INR cost arithmetic. Stages 4.5–4.8 add Redis-backed reservation, attempt authorization, settlement, uncertain liability and streaming accounting. Stage 4.9 provisions evaluation policy and budget state; Stage 4.10 connects optional authenticated chat RPM and financial enforcement. Normal public enforcement is still disabled by default.

Stage 6.10 integrates explicitly opted-in chat traces across outer ASGI
correlation, trusted auth and RPM admission, cache and guardrail operations,
actual provider attempts, circuit decisions, confirmed accounting outcomes,
stream completion, the bounded queue, SQLite persistence and authenticated
tenant retrieval. Optional telemetry failure does not change provider or Redis
financial decisions. Version-1 event fields remain fixed; the cache and
guardrail outcome vocabulary grows additively. Trace persistence remains best
effort, with no complete-ledger or exactly-once guarantee.

## Stage 7 control-plane request boundary

The current control-plane integration is explicitly composed into the gateway;
it is not a remote control-plane service. An immutable validated snapshot is
held by an application-scoped repository. Authentication runs before tenant
resolution, and one request captures one snapshot for team configuration,
provider eligibility, prompt binding, and budget policy. Later activation is
visible to subsequent requests; it does not mutate a captured request context.
Snapshot compare-and-swap is atomic only within one repository instance and
process. There is no distributed activation protocol or cross-component
transaction.

The prompt registry resolves the exact `PromptIdentity` in a team's pinned
`PromptBinding`; it does not infer the newest version. The
`PromptVersionManager` is a separate bounded, process-local lifecycle
administrative facility. Its active pointer does not rewrite a binding or
activate a repository snapshot. The public `history` property spans tenants and
is for trusted internal administration only. Never make it tenant-facing
without a separately approved authorization contract.

Budget policy is captured with the request and reconciled against the
team-owned Redis ledger. The exact immutable identity is passed to reservation
authorization, where Redis checks the expected limit and generation atomically.
This does not make snapshot activation, prompt lifecycle, provider execution,
cache, trace persistence, and Redis one atomic operation. Cache and trace
failures remain independent of mandatory financial authorization.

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

Authenticate team key; apply optional RPM admission; check original input topics and protect input; resolve trusted routing and streaming compatibility; check eligible team-isolated cache; on miss or bypass, execute bounded provider attempts with circuit and financial authorization, then reconcile usage; protect output before delivery and populate eligible cache entries. A cache hit receives current output protection but no new provider expenditure. Stages 4.10 and 5.10 implement this composition only when trusted dependencies explicitly enable it. Stage 6.10 observes this flow only when the application explicitly composes trace persistence.

## Stage 3.1 routing contracts and candidate boundary

`services.gateway.routing` is an offline planning package. `RoutingPolicy` records one trusted team strategy identifier (`cheapest`, `fastest`, or `quality`) and an optional immutable allowed-provider set. No policy-management HTTP route exists. `InMemoryRoutingPolicyRepository` stores separate per-team policies behind an async lock; records disappear on restart and are not shared across processes. Missing policy fails closed as an empty `RoutingPlan` with `policy=None`. An explicitly empty allowed-provider set also yields no candidates.

`ModelProfile` reuses `ResolvedTarget` and stores optional exact `Decimal` prices in INR per million input/output tokens, optional estimated latency in milliseconds, optional quality score on the inclusive 0–100 scale, and required provenance whenever a metric is present. `None` means unknown and is distinct from Decimal zero. No actual provider price, latency, quality, or live capability is inferred. `RoutingCandidate` pairs a profile with existing `ModelCapabilities`; `RoutingPlan` holds an immutable tuple with unique targets in lexical provider/model order. The lexical order is stable discovery order, not a ranking result.

`CandidateDiscovery` takes registered adapters and trusted team policy, then excludes providers outside the allowed set and individual models that fail the existing capability validator. A different eligible model remains available when another is unsupported. It makes no provider call and performs no health filtering. The eligibility loop is the boundary where a future health snapshot can filter candidates before ranking; health tracking is not implemented. The package is not connected to `ChatService` or `ModelResolver`, so current explicit and unknown-model behavior is unchanged. Ranking, retries, circuit breakers, fallback, and request-scoped chaos injection belong to later Stage 3 work.

## Stage 3.2 standalone cheapest ranking

The token-count bounds below are software contracts, not provider context windows. The input estimate is neither an exact tokenizer nor a guaranteed conservative budget bound. The output limit is an estimation input, not proof of the provider's actual generation limit or length. Ranked cost is not a billing record. Tool choice and aliased JSON Schema fields are included in the model-facing estimate.

Cost calculation uses a fresh 64-digit, round-half-even Decimal context with exponent limits -100 to 100 and an `Inexact` trap, independent of caller context. Nonzero ranking prices must have at most 18 fractional digits; zero prices may carry any exponent and are normalized before arithmetic. Generic `ModelProfile` values permit any finite nonnegative Decimal, while ranking applies its documented magnitude and scale bounds.

`TokenEstimate` holds a nonnegative heuristic input count and an output-token **limit**, each capped at one billion. `estimate_tokens()` serializes only model-facing message, tool and response-format fields with stable JSON ordering and UTF-8, counts one token per four bytes rounded up, then adds four tokens per message and two per request. It includes system/user/assistant history, tool definitions and parameters, assistant tool-call arguments, tool responses, and JSON Schema response formats. It omits transport and authentication fields. The output bound comes from `max_tokens`, `max_completion_tokens`, or a configurable positive default of 256. The heuristic is deterministic and Unicode-aware but not an exact provider tokenizer or predicted output usage.

`estimate_cost_inr()` computes `(input_tokens × input_inr_per_million_tokens + output_limit × output_inr_per_million_tokens) / 1,000,000` using Decimal with an inexact-arithmetic trap. Supported ranking prices are zero through INR 1,000,000,000 per million tokens with at most 18 fractional digits for nonzero prices; out-of-range metadata raises a configuration error instead of silently rounding. Missing input or output price makes a candidate unrankable; Decimal zero remains valid. The amount is a request-size estimate using an output limit, not actual billing or a Stage 4 budget debit.

`rank_cheapest()` accepts only a `cheapest` discovery plan, prices each eligible candidate, excludes incomplete pricing, then sorts by exact estimated cost and lexical provider/model ties. It returns an immutable `RankedPlan` that retains the original lexical `RoutingPlan`; an all-unpriced or empty discovery plan yields an empty ranked tuple. The generic ranked contract carries strategy-specific scores; Stage 3.3 fastest and Stage 3.4 quality ranking are documented below. The code makes no provider request and is not connected to `ChatService`; retries, fallback, circuit breakers, health tracking, chaos injection, and actual budget accounting remain deferred.

## Stage 3.3 standalone fastest ranking

`rank_fastest(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan` accepts only a discovery plan with a `fastest` policy. It retains eligible candidates whose `ModelProfile.latency_estimate_ms` is present, including Decimal zero, and sorts by ascending estimated milliseconds with lexical provider/model ties. The original discovery plan remains lexical and unchanged. A valid plan with no measured candidates yields an empty ranked tuple; a missing policy is rejected, matching cheapest ranking. The generic `RankedCandidate.score` is estimated INR cost for cheapest and estimated latency milliseconds for fastest; Stage 3.4 quality ranking is documented below.

Each fastest-ranked candidate carries optional `estimated_cost_inr` from `estimate_cost_inr()`. Missing input or output pricing leaves cost `None` and does not affect latency eligibility. Unsupported supplied prices raise the existing configuration error; they are not ignored. Cost does not break latency ties and is not a billing record or budget debit. Latency metadata requires provenance, but a provenance string alone does not establish comparability. Profiles must use comparable measurement definitions and workload assumptions for meaningful ordering. Estimated latency is distinct from observed runtime latency. No real provider measurements, live probes, EWMA, rolling percentiles, adaptive routing, observability pipeline, production chat wiring, or Stage 4 budget enforcement is implemented.

## Stage 3.4 standalone quality ranking

`rank_quality(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan` accepts only a quality-policy discovery plan. It excludes candidates without `ModelProfile.quality_score`, retains legitimate zero and maximum 100, and sorts by descending exact Decimal score with ascending lexical provider/model ties. It uses `score.copy_negate()` for the descending sort key because unary Decimal negation can round under a restrictive caller context. The original lexical discovery plan, candidate identities, and immutable ranked tuple remain unchanged. A valid plan with no scored candidates returns an empty ranked tuple; a missing or different policy is rejected.

`RankedCandidate.score` means estimated INR cost ascending for cheapest, estimated latency milliseconds ascending for fastest, and quality on the inclusive 0-100 scale descending for quality. Quality-ranked candidates carry optional estimated INR cost from the existing exact calculator; missing pricing yields `None`, zero pricing yields zero, and unsupported supplied pricing raises before any ranked plan is returned. Neither cost nor latency breaks quality ties. Scores require provenance, but comparable rankings also require consistent evaluation methodology, datasets, workload assumptions, and scoring definitions. Provenance alone does not establish comparability, and static quality metadata cannot guarantee superior responses. No real provider benchmarks, live measurement, evaluation-framework integration, production chat routing, or Stage 4 budget enforcement is implemented.

## Stage 3.5 standalone provider failure and replay contracts

`classify_failure(error: ProviderError) -> RetryClassification` recognizes the nine existing normalized provider error types, returning a fixed safe category, their existing potential retryability and optional validated `retry_after_seconds`. Rate-limit, timeout, connection and server errors are potentially retryable; base, authentication, invalid-request, capability and protocol errors are not. Unknown provider subclasses fail closed to the base category; unrelated programming errors and cancellation are rejected. The classifier reads no exception message or provider response body. The transport continues to map 429 to rate limit, 401/403 to authentication, 5xx to server, other 4xx to invalid request and unexpected non-200 statuses to protocol errors. It alone parses HTTP Retry-After; the classifier neither parses nor invents a delay.

`evaluate_retry(classification: RetryClassification, *, response_committed: bool, replay_permitted: bool) -> RetryDecision` returns only whether a later policy may consider replay and a safe reason. Retryability, an uncommitted gateway response and explicit replay permission are all required. A provider chunk received during prefetch is internal data, not gateway response commitment. Once the gateway sends response start, transparent retry and fallback are blocked; cancellation and disconnection propagate outside provider error classification. The gateway's current public mapping remains capability 400, rate limit 429, timeout 504 and other provider failures 502. For 429 it emits a rounded Retry-After header only when the delay is at most 3600 seconds, while classification preserves the original valid value, including zero. A timeout does not prove the provider did not process or bill the request; another attempt can duplicate provider usage and cost. No retry loop, sleep, network call, attempt limit, overall deadline, backoff, budget reservation, circuit breaker, fallback or production chat integration is added here.

## Stage 3.6 standalone backoff and scheduling

`RetryPolicy(max_attempts=3, base_delay_seconds=0.5, max_backoff_seconds=4.0)` is immutable. `max_attempts` counts the original execution, so one permits no retry. Supported bounds are 1-32 attempts, a positive 0.001-60-second base and a local cap from the base through 3600 seconds. These operational limits bound configuration and arithmetic while permitting millisecond-scale starts and up to an hour of local backoff. `calculate_backoff_delay(policy, *, retry_number, jitter_sample)` computes `min(max_backoff, base * 2 ** (retry_number - 1)) * jitter_sample`. Retry one follows the original call; the caller injects a finite built-in sample from zero through one. A bounded number of doublings safely saturates the largest supported local cap without calculating an unbounded exponent. The calculation reads no random or wall-clock state.

`schedule_retry(classification, decision, policy, *, attempts_made, remaining_seconds, jitter_sample)` validates inputs, then rejects in this order: non-retryable failure, replay-ineligible decision, exhausted attempts, no remaining time, and effective delay at or beyond remaining time. Effective delay is the maximum of full jitter and a present provider Retry-After minimum; absent metadata stays absent and zero stays zero. The local backoff cap does not cap provider Retry-After, and the scheduler does not shorten that minimum to fit a deadline. Remaining seconds must come from a future executor's overall monotonic deadline. Even a positive immutable `RetrySchedule` authorizes no provider execution and cannot guarantee completion before the deadline. After any future wait, the executor must recheck the deadline, cancellation, downstream response commitment and budget before another request. No sleeps, provider calls, retry loops, circuit breakers, fallback, budget reservations or production chat integration are implemented here.

## Stage 3.7 standalone provider circuit breaker

`InMemoryCircuitBreaker(registry, policy=None, *, clock=time.monotonic)` snapshots up to 128 trusted registered providers. It owns independent per-provider state and one short-held async lock. `acquire(provider)` is the only admission path; `snapshot(provider)` is immutable observation, not permission. In CLOSED, valid outcomes are processed in lock acceptance order: rate-limit, timeout, connection and server `RetryClassification` categories increment consecutive failures; success resets them; neutral classification or abandonment leaves them unchanged. Authentication, invalid-request, capability, protocol and base or unknown failures are neutral. Cancellation and synthetic chaos must not be presented as health failures. This explicit health policy does not infer health from retry eligibility.

At the threshold, CLOSED becomes OPEN and blocks admission until `now >= cooldown_until`. The first atomic acquisition at that boundary changes OPEN to HALF_OPEN and receives the sole recovery-probe permit; concurrent requests are rejected. Probe success returns to CLOSED and resets failures. Probe qualifying failure, neutral result or abandonment reopens with a fresh cooldown. Neutral and abandonment do not add a failure; the historical CLOSED count stays at threshold until recovery. The clock is an injected, finite, nondecreasing built-in monotonic float source; no wall clock or sleep is used. Invalid clock observations and nonfinite or non-advancing rounded cooldown deadlines fail before a transition.

`CircuitBreakerPolicy` defaults to threshold 5, cooldown 30 seconds and a maximum of 1024 live permits per provider. Supported bounds are threshold 1-100, positive cooldown 0.001-3600 seconds and capacity 1-10000. These are operational safeguards, not measured production recommendations. Every admitted attempt receives an immutable provider, generation, unique ID and probe permit. Completion or abandonment retires it; generation changes invalidate all outstanding older permits and release their capacity. Exact object identity prevents copied or forged permits from changing state; duplicate and stale outcomes return false. Capacity exhaustion rejects admission with a fixed reason. This limit bounds tracked valid permits, not physical provider calls: invalidated calls may still be running. The future executor must reliably record or abandon permits during cancellation and cleanup and enforce any physical concurrency limit separately. The breaker does not observe cancellation on its own and holds no lock across provider work.

Final Stage 3.7 review confirmed that only OPEN admission and cooldown creation read the injected clock. Invalid, backward or throwing clocks leave circuit state and permits intact; ordinary callback exceptions become fixed safe diagnostics and cancellation propagates. OPEN and HALF_OPEN snapshots require a prior failure, zero or one live permit respectively, and a correct probe flag. Large built-in identity and count fields remain accessible on immutable contracts without being formatted into their diagnostic representations.

Provider-wide health assumes one shared credential and quota scope for that provider. This in-memory state is local to one process and is lost on restart. Multi-process use needs a future Redis-backed atomic design with generation fencing and bounded leases. The breaker is not connected to `ChatService`, transport, production routing, retry scheduling, fallback or chaos injection.

## Stage 3.9 request-scoped chaos injection

The organizer header is exactly `X-Tomato-Chaos: fail-provider=<registered-provider>`, with `gemini` as the required example. `parse_chaos_header(raw_headers, registry)` returns one immutable `ChaosDirective` or `None`. Header names are case-insensitive but not whitespace-normalized: a whitespace-padded chaos name is malformed. It rejects duplicate headers, combined instructions, value whitespace, unsupported commands, wildcard or malformed IDs, unknown providers and values over 96 bytes with fixed errors. Parsing uses raw ASGI header pairs to retain duplicate detection. It does not enable chaos by itself.

`authorize_chaos_header` is the separate trusted boundary. A directive requires `ENABLE_EVAL_HOOKS=true`, the authenticated team identity from the existing credential dependency, and a matching entry in the application-owned `EvaluationPolicyStore` created by organizer provisioning. The store is the explicit authorization marker; a team ID prefix, request model or header cannot establish membership. With no directive, normal execution is unchanged. Stage 3.10 must call this boundary from the public route using the actual ASGI headers and authenticated identity. Proposed HTTP mapping is malformed/unknown directive 400, missing authentication the existing 401 behavior, and disabled or unauthorized chaos 403; none is publicly wired yet. Restricted deployment access remains required for enabled evaluation provisioning.

The standalone `ResilienceExecutor` accepts an optional trusted directive. After normal candidate preflight and within the overall deadline, it skips the named provider across all its ranked models. This is synthetic unavailability: no adapter invocation, authorization or budget reservation, retry wait, circuit permit or shared health update occurs. A single `ChaosEvidence` with a fixed outcome is separate from actual `AttemptRecord` values. Results and streams expose it; an optional trusted request-local observer receives the event even if a later provider error ends execution. Ordinary observer exceptions are logged with a fixed event and isolated so they cannot replace a provider failure; cancellation propagates, and the deadline is rechecked after observation. Direct stream evidence snapshots validate their element type and one-event bound. A provider absent from the authorized plan, or present only after an earlier successful candidate, is never visited and produces no synthetic event. The first actual alternative is attempt one and has no retry or fallback flag. Explicit registered model pinning still forbids substitution. After any actual failed invocation, existing replay and downstream commitment checks govern further traversal; a skip before any invocation is not replay. Independent provider quotas and provider-wide unavailability are provisional assumptions.

Streaming uses the same skip and returns evidence through the owned `ExecutionStream`; prefetch, closure, cancellation and post-yield no-switch rules remain in force. The directive, evidence, request and plan are request-local. The existing ChatService and HTTP endpoint do not pass chaos into the executor. Stage 3.10 must connect authentication, parsing, trusted ranked-plan construction, execution authorization, response commitment and safe HTTP error mapping; Stage 4 must add real budget reservation and reconciliation. No global fault switch, upstream fault, public integration or durable chaos audit exists.

## Stage 3.8 standalone resilience executor

`ResilienceExecutor.complete()` and `.stream()` consume a trusted `RankedPlan` without changing its order. Preflight rejects more than 256 candidates, unregistered targets, providers excluded by the discovery policy, and models incompatible with the request. A registered explicit model ID is restricted to its exact sole target; an unknown model ID may use one trusted team default, as in `ModelResolver`; `auto` may use a trusted multi-provider plan. The caller owns team authorization and construction of that plan. No provider request is made while validating it.

`ExecutionPolicy` defaults to the existing three-total-attempt `RetryPolicy`, four total provider invocations across candidates, and a 30-second overall timeout. It accepts 1-32 total invocations and 0.001-3600 seconds. Every actual provider invocation first requires a trusted async authorization decision and a fresh circuit permit. Skipped circuit admissions and denied guards do not count as invocations. On a classified transient failure, retry of the same candidate takes precedence if replay is permitted, downstream remains uncommitted, per-candidate and overall capacity remain, and Stage 3.6 schedules a delay strictly inside the deadline. The permit is retired before waiting; after the wait the executor rechecks commitment, authorization, deadline and circuit admission, then checks commitment again before provider I/O and abandons any permit if it changed. If retry is unavailable, fallback may consider the next different provider. Every previously failed provider is excluded from later model fallback to avoid bypassing shared quota or Retry-After scope, including in interleaved ranked plans. Non-retryable provider failures terminate. No attempts are concurrent.

The overall deadline uses injected monotonic time and defaults to `asyncio.wait_for` for awaited ranked-plan preflight, authorization, admission, provider work and retry waiting. It begins when `complete()` runs or on the first iteration of a streaming result. The deadline is rechecked after each awaited operation and before each new invocation. Executor deadline expiration has a fixed error distinct from normalized provider timeout. Cooperative cancellation is required for bounded provider work; Python cannot forcibly stop a dependency that ignores cancellation. Circuit permit finalization and upstream stream closure use bounded, shielded joins and fixed safe cleanup logs. A failed or cancelled attempt abandons or classifies its permit; a successful attempt records success. An expiry before the provider invocation begins abandons the permit without creating a provider attempt record. The circuit's live-permit cap is not a physical provider concurrency bound after generation invalidation.

Streaming prefetch may retry or fall back only while the supplied commitment callback says downstream remains uncommitted and explicit replay permission exists. Replay permission is a strict boolean or a trusted callback that returns a strict boolean; use the callback when permission can change during authorization or retry waiting. Once the first chunk is yielded to the executor caller, transparent switching stops, even though the gateway's ASGI response may not yet have started. The executor does not buffer whole streams, mix chunks from attempts, emit a DONE marker, or replace the existing gateway SSE ownership boundary. The caller must close an abandoned `ExecutionStream`; it owns its attempt ledger and exposes immutable tuple snapshots. Concurrent iteration and closure are rejected while the async generator is active; the caller must finish or cancel that iteration before closing. `ExecutionResult` similarly separates safe metadata from the unchanged normalized completion response. Actual usage is neither fabricated nor combined. The async authorization callback is a future budget-integration seam, not a reservation; durable reservation, reconciliation of actual usage and ambiguous provider timeouts remain Stage 4 work. ChatService and production routing do not use this executor yet.

## Organizer API contracts to preserve

| Contract | Required future behavior |
| --- | --- |
| `POST /v1/chat/completions` | Text-only OpenAI-compatible subset with JSON and SSE responses. Bearer team API key required. Tools are transported but not executed. Unknown models use a configured team default. Full team policy is pending. |
| `POST /api/eval/team` | Environment-gated; requires `ADMIN_API_KEY` bearer auth; optional `rpm`, `budget_inr`, `blocked_topics`; returns `api_key` once with no-store. |
| `GET /api/eval/providers` | Environment-gated discovery; names match chaos identifiers. |
| `X-Tomato-Chaos: fail-provider=provider_name` | Request-scoped simulated provider failure. |

The chat and two environment-gated evaluation endpoints are implemented gateway routes. Chaos injection and fallback remain future work. The retained brief does not define exact evaluation defaults, response envelopes, status codes, or an additional authentication requirement; the Stage 2.9 choices below are local assumptions pending organizer confirmation.

Stage 5.1 is architecture-only. [The proposed guardrail and cache architecture](GUARDRAIL_CACHE_ARCHITECTURE.md) preserves authentication, team isolation, RPM, routing, accounting and SSE ownership. It proposes deterministic normalized blocked-topic matching, local PII policy, output validation and exact-match team-isolated caching. No organizer-approved Stage 5 policy semantics, cache TTL or activation mechanism exists yet. Production guarded streaming remains unsupported until a complete-output versus incremental-delivery contract is approved.

The proposed Stage 5.1 lifecycle performs RPM admission after authentication and request/chaos validation, before input guardrails. Cache lookup follows prompt/routing and guardrail policy resolution. A trusted evaluation cache bypass skips cache lookup and population only; it does not bypass authentication, RPM, guardrails or required financial authorization.

Stage 5.3 adds a standalone text-only blocked-topic evaluator. It evaluates system/user/assistant/tool message content plus tool call names/arguments and tool declarations. It performs no provider, RPM or accounting side effects. Public enforcement remains Stage 5.10.

Stage 5.4 adds standalone PII detection and protection contracts. It supports synthetic email, explicitly supported phone formats, Luhn-valid payment-card candidates and Verhoeff-valid Aadhaar-like candidates. MASK permits free-text message masking; detected PII in structured provider-bound content, including tool-call IDs, tool-result `tool_call_id` and named tool-choice names, is rejected rather than rewritten. Overlapping spans are merged per field, and the final reconstructed request is schema-validated and rescanned against every policy-enabled category. Results retain an immutable serialized request snapshot and return defensive validated copies. The async team-bound PII resolver is separate from Stage 5.2 policy. Limits are 256 messages, 64 KiB combined supported text and 64 KiB tool text by UTF-8 bytes; initial HTTP parsing is outside these limits. No PII gateway activation, cache integration or provider side effect exists.

Stage 5.5 adds standalone non-streaming output PII protection over the normalized `ChatCompletionResponse`, using a trusted team-bound PII policy and the validated request context. It scans every choice and its assistant content, tool-call IDs/names/arguments, finish reason, response ID and model; it preserves usage and other validated metadata. Only ordinary free-text content may be masked. Tool-call fields and structured JSON/schema-constrained content reject rather than transform. Duplicate JSON object keys, nonstandard/non-finite JSON numbers and malformed JSON-shaped text fail closed; JSON object mode requires an object root, but no general inner JSON Schema validation is performed. The request context uses Stage 5.4's 256-message, 64 KiB aggregate-text and 64 KiB tool-text bounds, and both request context and response are snapshotted before asynchronous policy resolution. The future gateway must supply the actual request associated with the response; transport overrides `request.model` with a trusted resolved-model argument, and standalone validation cannot prove provider provenance. The outer response is schema-validated, stored as a bounded immutable serialized snapshot, returned through defensive copies and rescanned after masking. Provisional standalone output bounds are 64 choices, 256 total tool calls, 64 KiB aggregate UTF-8 text, 32 KiB tool text and 128 KiB serialized response. Initial provider response parsing/buffering is outside the bounds.

The existing `EvaluationPolicy.blocked_topics` contract authorizes input evaluation only. No output-topic policy or authorization was found; Stage 5.5 does not evaluate output topics or claim semantic moderation. It does not modify ChatService, provider invocation, usage settlement, RPM, Redis, cache, public HTTP mappings, SSE or bootstrap. Provider expenditure remains independent of output rejection, which must not trigger provider replay or fallback. Guarded streaming must be gated before provider execution until a safe delivery contract exists. Rejected/failed output, PII findings and output protection on cache hits remain proposed cache rules, not implemented behavior.

Stage 5.6 adds a standalone `CacheIdentity` builder, not a cache lifecycle. It requires a trusted authenticated team, explicit `PromptIdentity`, resolved target, routing policy, allowed input guardrail decision/snapshot, clean Stage 5.4 PII result and Stage 5.5 PII policy. The identity covers the current routing strategy/allowed-provider set (the contract has no routing version field), exact provider/model target, requested model, canonical payload from the shared `build_payload()` used by Gemini and Groq, prompt identity and all applicable protection identities. `build_payload()` semantics have an explicit identity version; any serialization behavior change requires a version bump. A non-`auto` request model must match the resolved target. Credentials, API-key IDs and raw prompt text are excluded.

The identity builder rejects missing, invalid, blocked, cross-team or mismatched context, input PII findings, streaming, nonempty tool definitions/call history, any tool choice and tool-result messages. Explicit empty tool arrays remain serialized and affect identity. It re-evaluates the exact effective request against the supplied blocked-topic policy using Stage 5.3's existing extraction, normalization and literal-match primitives. This prevents pairing an allowed decision with different blocked content, but `GuardrailInputDecision` has no request fingerprint; the recheck proves current content/policy consistency, not which request was evaluated historically. Canonicalization uses sorted object keys, ordered arrays, exact text/Unicode, strict UTF-8 and finite JSON numbers; integers and floats remain distinct, as do negative and positive zero. Omitted and explicit-null optional fields collapse under the shared transport's `exclude_none`, while explicit empty arrays remain. It rejects unsupported/cyclic/deep/oversized values without truncation. Its limits are 512 KiB canonical JSON, depth 128 and 131,072 nodes, alongside Stage 5.4's 256-message and 64 KiB aggregate/tool-text bounds. Stage 5.6 proposed `<validated namespace>:cache:{team:<team_id>}:completion:<sha256>` but did not admit it to `RedisKey` or perform Redis operations; Stage 5.7 adds the exact resource and standalone storage. SHA-256 is not encryption or authorization.

Standalone identity creation neither authorizes cache use nor proves runtime provider provenance; it cannot infer personalized or evaluation workloads. A lookup needs an eligible pinned target; after fallback, population must bind the successful actual attempt. Output PII findings, final output acceptance, failures/incomplete responses, cache ownership, output protection on hits, TTL and entry validation remain future lifecycle requirements. No provider, ChatService, Redis, RPM, accounting or public gateway behavior is changed; public accounting remains disabled.

Stage 5.7 adds standalone `CacheEntry` serialization and `RedisCompletionCache` storage over the existing `RedisFoundation`; it does not connect the cache to request handling. A write accepts only a same-team `CacheIdentity`, trusted `ResolvedTarget` and clean `OutputProtectionResult`, then validates and snapshots a normalized `ChatCompletionResponse`. The deterministic JSON envelope binds schema version, tenant, identity/version, fresh per-put UUID generation, provider/model, clean output-protection status/identity and response. Its complete serialized form is capped at 64 KiB UTF-8; parsing rejects duplicate keys, non-finite numbers, malformed Unicode, depth above 64, more than 16,384 nodes and invalid response schemas. Responses are returned as defensive validated copies. Only normal construction from a clean output result receives the nonserialized seal accepted by `put()`; `from_bytes()` creates an unsealed read candidate. Because `CacheIdentity` is opaque, storage cannot prove that the output policy attached to the result is the same policy incorporated in identity derivation; the population caller must pair identity, response protection and policy from the same effective request. These checks do not prove that the caller-supplied target is the actual successful provider attempt or that the response was generated by it; a future trusted lifecycle must establish provenance.

The shared key builder accepts only `<namespace>:cache:{team:<team_id>}:completion:<64-lowercase-hex-digest>`. The tenant hash tag supports Redis Cluster slot co-location, while the cache resource remains distinct from financial/RPM resources. One-key trusted scripts atomically perform `SET ... EX` with a default 300-second TTL (trusted internal range 1–300 seconds), and check type, `PTTL` and serialized size on reads. Entries without TTL or with remaining TTL beyond 300 seconds are unsafe; reads do not refresh expiry. Writes are last-writer-wins and receive new generations. Ambiguous writes are reported as uncertain and not replayed. Cleanup compares exact observed bytes atomically and is attempted only when a valid generation can be parsed. Malformed or oversized data without safe cleanup evidence remains to expire.

The cache is optional and shares the existing 128 MiB `noeviction` Redis service with financial/RPM state. `noeviction` prevents automatic removal but does not reserve memory for financial writes; cache data may contribute to pressure that causes later Redis writes to fail. The implementation changes no eviction policy, financial TTL, accounting/RPM path, provider behavior or bootstrap setting. Retrieval checks output-policy identity but does not rescan output content; Redis `clean` metadata is not proof of protection. Storage hits are candidates only, not delivery authorization. Future lifecycle integration must establish actual successful-attempt provenance, re-protect every hit before delivery and isolate capacity/operational monitoring. Stage 5.8 adds standalone eligibility and invalidation helpers, but no public gateway lookup/population or cache-hit delivery is implemented.

Stage 5.8 adds explicit standalone `CachePermissionPolicy`/resolver and
`CacheReuseAssessment` contracts with no defaults. Only an enabled same-team
permission and explicitly `reusable` workload can pass request eligibility;
personalized, time-sensitive, external-state, evaluation and unknown contexts
fail closed. The code does not infer cache permission from authentication,
evaluation access, absence of PII, or a cache hit. No production permission
provisioner, prompt registry or authoritative reusable-context classifier
exists.

`evaluate_cache_response()` requires an in-process sealed `ExecutionResult`
from the real `ResilienceExecutor` completion path with trusted
`AuthenticatedTeam` context. Before awaiting the adapter, the executor bounds,
deep-copies and fingerprints the request snapshot it supplies to that adapter
using shared `build_payload()` semantics. The evidence binds the team ID,
request fingerprint, final successful provider/model attempt and bounded
normalized response fingerprint. Missing team context or out-of-bound
evidence leaves completion successful but cache-ineligible. Directly
constructed, copied or replaced results are not evidence. The executor's
public return type and accounting lifecycle are unchanged. This is
non-cryptographic in-process provenance; provider adapters remain trusted to
honor the existing non-mutation contract, and arbitrary code in-process is
outside the guarantee. Cache population rechecks the permission snapshot and
requires current output protection to return a clean response with no PII
findings. After awaiting output protection, it rechecks both permission and
the bound execution result before issuing population eligibility. Cache
candidates remain untrusted: the standalone re-protection
helper validates current ownership/identity/target/permission and re-runs
output protection before returning a clean or masked response. Neither helper
is connected to `ChatService`.

The Stage 5.7 low-level `RedisCompletionCache.put()` remains a storage
primitive and does not itself enforce cache permission or successful
execution provenance. Future lifecycle writers must use the eligibility-gated
population helper.

`RedisCompletionCache.invalidate()` accepts a validated observed hit and
atomically compare-deletes its exact canonical bytes for the same team,
identity and resolved target. A concurrent replacement is preserved; stale
or expired observations are `not_current`, and lost acknowledgements are
`uncertain`. No scans or broad deletes are performed. The current async
permission resolver boundary is distinct from synchronous `EvaluationPolicy`;
that policy has no cache field. These standalone contracts do not change
public lookup/population, routing, provider calls, Redis financial/RPM state,
or `accounting_enforcement_active=False`.

The requested model, trusted resolved model and provider-reported `ChatCompletionResponse.model` are separate values. `build_payload()` sends the resolved target, while `normalize_completion()` preserves the provider-returned model string. The provider contract does not guarantee exact string equality; cache entries validate the resolved target separately and do not impose equality with the provider-reported model.

Stage 5.9 adds standalone `StreamingProtectionRequirement` and
`StreamingCompatibilityDecision` contracts. A trusted team-bound resolver must
explicitly return `mandatory` output protection with a Stage 5.5 PII policy,
or `not_required`; missing, invalid, unavailable and cross-team context fails
closed. Complete non-streaming responses remain compatible with the existing
protector. Streaming with mandatory output protection is incompatible because
the current protector validates complete normalized responses, not partial
chunks. The standalone check does not buffer, inspect or mask SSE chunks.

`evaluate_cache_bypass(...)` produces a sealed decision with matching cache
lookup and population bypass flags. Streaming, evaluation, non-reusable,
unknown, missing, invalid and cross-team workload classifications bypass both.
This result is not cache permission. `CacheReuseAssessment` remains the
injected workload classifier; `EvaluationPolicy` and its synchronous store
do not establish evaluation execution, and no production evaluation
authority exists. The assessment is team-bound but not request-bound: trusted
composition must derive it afresh from the exact current request. The
request-bound bypass decision cannot prove that association. These contracts
are not connected to `ChatService`, SSE,
provider execution, cache storage, financial accounting or RPM. Existing
canonical request snapshot limits (512 KiB, depth 128, 131,072 nodes) apply;
initial HTTP parsing is outside the standalone check.

Stage 5.2 now provides immutable team-bound guardrail snapshots, validated policy versions and resolver contracts. It does not activate enforcement or cache behavior. The existing evaluation policy store remains process-local and is not a durable policy identity authority.

Stage 4.10 source integration accepts trusted injected RPM and accounting dependencies. Authentication precedes one RPM admission; provider retries and fallbacks use independent attempt accounting but no additional client RPM slot. Production bootstrap remains disabled. Missing policy, missing financial state or missing provider/model eligibility fails closed when enforcement is active, and static chat execution is rejected rather than silently bypassing accounting.

Stage 4.9 validates the existing RPM/INR request policy and creates a new Redis budget state before key issuance, using exact integer conversion from paise. Initialization collisions or unavailable/ambiguous Redis outcomes prevent credential delivery. Compensation disables the new team and removes only local policy/routing state; it never deletes possibly initialized financial state. The restricted deployment ingress is the approved external provisioning trust boundary, but the application does not authenticate the provisioner or verify that ingress restriction. Authentication and evaluation policy remain process-local by default. The chat route does not consume the provisioned RPM policy or check its INR budget; provisioning is not request-time enforcement. No token limit or automatic budget period is provisioned because the existing request contract defines neither.

## Stage 5.10 opt-in complete gateway integration

Verified actual-Redis integration evidence now covers miss/hit RPM and settlement, output-rejection settlement, fallback target identity, evaluation bypass accounting, compatible streaming accounting, cross-team cache isolation and cache-write uncertainty. Output protection semantics are versioned as `output-v3+strict-json-v3+placeholder-prefix-v1`.

`GuardrailGatewayIntegration` is an application-factory composition object; normal `create_app()` bootstrap leaves it absent. When injected, `ChatService` snapshots the original request, resolves same-team guardrail and input PII policy, evaluates blocked topics before masking, creates the effective protected request, resolves output PII policy and evaluates streaming compatibility. Custom `ChatService` instances must carry the exact integration object or application composition rejects them.

The request lifecycle remains authentication, request/RPM admission, original guardrails, input PII, routing, effective-request cache eligibility and lookup, executor/provider work, complete-response output protection, and gated population. Cache hits use exact tenant, provider, model, prompt, policy and payload identity and re-protect every candidate. Cache misses do not reserve money for lookup. PII-masked and streaming requests are cache-ineligible; evaluation and non-reusable workload classifications bypass cache lookup/population.

Fallback population records the actual successful executor target. Provider accounting, retry, settlement, uncertain liability, circuit cleanup and deadline behavior remain owned by `ResilienceExecutor` and `ProviderAttemptAccounting`. Output rejection never reverses or replays incurred provider expenditure. Cache storage failure does not replay provider work.

The implementation does not provide production prompt, reuse, cache-permission or evaluation-execution authorities. Policy/Redis rechecks are not atomic with Redis writes or client delivery. The public mappings are source implementation decisions, not evidence of external organizer approval.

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

# Stage 3.10 integrated request path

The module-level `app = create_app()` reads `ROUTING_CONFIG_FILE` through `Settings`. When set, a bounded, strict UTF-8 JSON parser constructs trusted team policies, an evaluation policy and exact Decimal model profiles before application startup. Startup validates provider allowlists and profile targets against actual registration. The application still owns its normal lifespan resources; no adapter is called at import or startup. The default without a routing file remains static for non-evaluation traffic. Evaluation provisioning requires a trusted routing policy unless explicit `legacy_eval_compat=True` is used by a local Stage 2 fixture. The sample file contains synthetic demonstration metadata only.

The operator file is limited to 64 KiB and has fixed top-level keys: `evaluation_policy`, `team_policies`, and `profiles`. Each policy names a strategy and an explicit provider list; empty means deny all. Each profile names a registered provider/model and all four optional metrics as decimal strings or `null`, plus provenance when a metric is supplied. Duplicate keys, targets or allowlist names, JSON numbers, unknown fields, BOM and null bytes fail with a fixed configuration error. File and direct policy/profile injection cannot be combined. A trusted file is read from the gateway process's working directory when its path is relative.

The existing authenticated `POST /v1/chat/completions` route resolves team identity, parses any raw chaos header through the trusted evaluation boundary, and calls the same `ChatService` for JSON or SSE. In routed mode, the service reads the team's trusted policy, discovers capability-compatible registered targets, estimates request tokens, ranks by the policy's cheapest, fastest or quality metric, and passes the resulting trusted plan to the application-scoped `ResilienceExecutor`. Registered explicit model selection is pinned to one eligible target; unknown model IDs are normalized to `auto` in an internal copy so the team policy chooses the target. No numeric profile data or provider restriction comes from the client.

Lifespan owns one provider registry, pooled HTTPX client, routing repository, candidate discovery, circuit breaker, resilience executor, evaluation policy store when enabled, budget reservation service when Redis is configured, and chat service per application. The executor obtains a permit and checks trusted team authorization for each real invocation, then applies bounded retry, backoff, deadline and different-provider fallback rules. The circuit and default repositories are process-local. Team activity and exact policy equality are reread before each call; this is neither a budget reservation nor distributed revocation. Stage 4.9 uses the budget service only during evaluation provisioning; request execution remains unchanged. The executor deadline starts after authentication and plan construction. Key revocation after authentication cannot be rechecked through the current repository contract, and local authorization can change between the check and invocation.

For SSE, first-chunk prefetch occurs before HTTP response start. The executor prohibits provider switching after its first yielded chunk, and the ASGI boundary marks commitment no later than attempting response start. Owned response and generator cleanup preserve the shared client's lifespan. A post-commit provider failure yields a sanitized SSE error event and no `[DONE]`. The public route sends no attempt or chaos evidence; request-local successful and failed JSON attempt snapshots and finalized-stream snapshots can inform future telemetry. Durable tracing is pending.

Evaluation provisioning checks that its generated routing-policy slot is empty before installation, marks the slot for compensation before awaiting the store, and removes only an installation it began. This protects pre-existing routing state and handles a store that persists before failing or being cancelled. The check and set are not one atomic transaction, so another writer can still race between them. A failed disable or routing removal can leave orphaned in-memory state; a durable transactional provisioning design is still needed.

Public chaos authorization requires evaluation hooks, authenticated team identity and trusted evaluation policy membership. A synthetic provider skip is request-local and never updates actual attempt counts or circuit state. Evaluation provisioning can install a trusted routing policy before credential issue and compensates by disabling the team and removing local state if issuance or delivery fails. These stores have no atomic transaction across them. Bootstrap readiness remains a bootstrap-only statement. Mock provider tests and a local loopback Uvicorn test do not establish live provider or deployment behavior; see `docs/M2_ACCEPTANCE.md`.

## Stage 8 evaluation architecture

Stage 8.4 runner output is converted by the Stage 8.5 adapter into scored case
results and a run summary. Stage 8.6 persistence stores that summary and
tenant-owned case evidence in dedicated SQLite tables. Run identity and case
order are deterministic and raw scoring output is not retained.

Authenticated evaluation run routes execute only through the existing gateway
chat HTTP path. They do not call provider adapters or ChatService directly.
Active tasks are process-local and bounded. Cancellation affects local owned
tasks only; remote receipt and liability evidence remain uncertain unless the
existing accounting records confirm otherwise.

