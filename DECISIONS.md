# Architecture decisions

## Stage 6.10 integrated trace ownership

- Keep ordinary bootstrap unchanged. Request-level events activate only when
  a bounded trace queue and its SQLite worker are explicitly composed. The
  outer ASGI owner emits ingress and one terminal chat outcome; trusted auth
  and RPM boundaries emit their decisions. The streaming response distinguishes
  completion from post-start error and disconnection. HTTP 200 alone is not
  streaming success.
- The executor emits financial events only from confirmed accounting decisions.
  Optional trace submission cannot authorize, settle or release a reservation.
  Issued held amounts and confirmed settlement records supply exact `10^-24`
  INR units; missing or ambiguous evidence is not inferred from provider usage.
  Circuit decisions and synthetic skips remain separate from adapter attempts.
- Extend only the permitted outcome vocabulary of version-1 cache and guardrail
  events. Preserve existing field sets and meanings for stored events. Unsafe
  cache evidence is distinct from backend unavailability; write success,
  write failure and cancellation have fixed outcomes. Gateway cache invalidation
  remains absent because the gateway has no invalidation operation. Add a
  fixed version-1 `routing_decision` event type for a trusted ranked plan.
  Its first target and heuristic token estimate are planning results, never
  proof of adapter invocation or validated provider usage.
- Bounded queue offers and worker persistence are best effort. Queue rejection,
  process crash and SQLite failure can leave incomplete traces. Tenant retrieval
  excludes unbound ingress and failed-authentication events.

## Stage 6.9 tenant-scoped trace retrieval

- `GET /v1/traces/{trace_id}` uses the existing authenticated team-key
  dependency. All active team keys may read only their own trace events; the
  repository SQL filters by trusted team ID and trace ID before materializing
  rows. Trace ID, cursor, headers and query parameters are never authorization.
  Foreign and unknown traces receive the same 404 envelope. Unowned events
  are excluded. No administrative cross-team permission model is introduced.
- Reuse the Stage 6.5 SQLite file and version 1 canonical event parser. A
  separate bounded read-only executor opens per-read `mode=ro` connections;
  it cannot create a missing database. Existing writer startup adds a compatible
  composite tenant/trace/order index without changing schema version or data.
  Indexed metadata, digest and payload must agree or retrieval fails with a
  fixed corruption response. SQL selects only the stored BLOB length and at
  most 2049 payload bytes before Python materialization; oversized records
  fail closed. Selected indexed text fields are likewise bounded in SQL before
  Python receives them. Database paths and raw payloads are never returned.
- Default pages contain up to 10 events; maximum requested page size is 50.
  Each query fetches at most 51 rows, each bounded by the 2048-byte event
  contract. Responses are capped at 64 KiB by default and may return fewer
  than requested events with a continuation cursor. Ordering is by UTC event
  timestamp and unique event ID. Cursor scope includes team and trace; it is
  not a credential or snapshot marker. New later-key events may appear on
  subsequent pages; earlier-key arrivals may be missed.
- Default read execution permits two concurrent jobs and no queued jobs,
  with a 50 ms SQLite busy timeout, two-second request timeout and two-second
  shutdown deadline. A canceled or timed-out waiter retains capacity until
  its SQLite thread finishes. A blocked SQLite thread cannot be forcibly
  terminated. Retrieval failures are isolated from chat, persistence, cache,
  guardrails, provider execution and Redis accounting.

## Stage 6.8 cache and guardrail telemetry

- Observe actual cache `get`/`put` calls and actual topic, PII and streaming
  evaluations. Count intentional bypasses separately. The cache hit-rate
  denominator is storage hits plus misses; bypass, unsafe evidence and backend
  errors are excluded. A zero denominator yields `None`.
- Keep eight fixed operation dimensions and 35 fixed outcome cells. Retain at
  most 128 active operations and 128 latency samples per operation by default;
  total retained samples are at most 1024. Counters saturate at signed 64-bit
  maximum. Duplicate, foreign and invalid completions cannot consume valid
  operation ownership. Latency uses monotonic nanoseconds and nearest-rank
  P50/P95 over the retained count window, not lifetime latency history. Bypass
  decisions have no operation latency. The hit rate becomes unavailable if
  either denominator counter reaches saturation.
- Treat telemetry as optional. Classification, clock and queue failures do not
  change cache/guardrail results or cancellation. Event submission requires
  trusted bound team/request correlation, uses fixed sanitized outcomes and
  does no synchronous SQLite I/O. Aggregate metrics have no tenant, request or
  trace labels. This does not promise exactly-once telemetry or durable traces.
- A custom `ChatService` must carry exactly the application's injected
  `DecisionMetrics` instance, including the disabled `None` case. This prevents
  an unclaimed metrics instance from entering an application through custom
  service composition.
- The gateway currently performs no cache invalidation. Its standalone cache
  invalidation method may be wrapped by the observer; gateway invalidation
  telemetry remains deferred until a real gateway invalidation path exists.
  Version 1 traces omit unsafe cache evidence and cancellation rather than
  calling either backend unavailability. Cache telemetry does not infer
  financial savings or modify accounting.

## Stage 6.7 token and expenditure telemetry

- Provider usage is accepted only as exact validated prompt, completion and
  matching total token counts. Missing usage is unknown and inconsistent or
  malformed usage is invalid. Response text is never used to infer usage.
- Modeled expenditure uses `PricingSnapshot` and `actual_cost()` with exact
  integer `10^-24` INR units. It is observational and never changes
  reservation, settlement or uncertain liability state in Redis.
- Usage and expenditure have separate 1024-entry historical ownership bounds.
  Duplicate and foreign actual-attempt evidence is rejected. Counter and
  monetary aggregate saturation is explicit and snapshots remain immutable.

## Stage 6.7 token and expenditure telemetry

- Usage is provider-reported `prompt_tokens`, `completion_tokens`, and
  `total_tokens`; no response text or estimate is substituted for missing usage.
  Known zero differs from unknown and malformed usage.
- Actual-cost telemetry uses the existing exact `10^-24` INR representation and
  the immutable pricing snapshot from the attempt. It is modeled observational
  evidence, not provider billing, and does not change Redis state or settlement.
- Usage and expenditure have separate bounded historical ownership sets capped
  at 1024 entries. Duplicate or foreign observations are rejected. Counters
  saturate and monetary aggregates stop at `10^60-1` units.
- Estimated, validated, reserved, settled, uncertain and unavailable expenditure
  remain distinct categories. Reservations are not settled spending, and
  uncertain liability is not confirmed billing.

## Stage 6.6 provider measurement ownership

- Count provider attempts only after executor-issued `ActualAttemptEvidence` at
  the JSON adapter call or first lazy stream pull. Count retries and fallbacks
  from that evidence; in the accepted executor, retry is local attempt greater
  than one and fallback is the first attempt on a later provider. The executor
  conditions are mutually exclusive: a fallback attempt is `retry=False, fallback=True`,
  while later local attempts on that provider are `retry=True, fallback=False`.
  `ActualAttemptEvidence` permits independent booleans and remains a sequence
  contract, but this executor never emits both flags together. Pre-invocation
  denials and cache hits create no measurements.
- Use process-local lifetime saturating counters and separate count-window
  latency samples. Success/failure reliability rates divide by known successful
  plus normalized-provider-failed terminal attempts. Cancellation, unknown and
  active attempts are separate and excluded from that denominator. Retry and
  fallback rates divide by actual invocations. Empty denominators are unavailable.
- Use integer monotonic nanoseconds and nearest-rank quantiles before converting
  to milliseconds. A maximum of 32 trusted provider/model series, 1024 active
  leases, 256 samples per series per latency kind and 4096 total retained samples
  bounds observations, not total Python process memory. Evict oldest samples.
- Optional provider trace start/terminal events retain executor attempt identity
  and bound team correlation. Event queue failure cannot cause replay or alter
  Redis financial state. Unknown and cancelled terminal metrics remain distinct
  even though version 1 trace events encode both as `abandoned`. No public
  metrics endpoint or general gateway event producer is enabled.

## Stage 6.5 recovered persistence ownership

- Preserve one dedicated SQLite writer thread and one outstanding write. The
  outstanding counter follows the underlying concurrent future, not a cancelled
  awaiting coroutine. An active write retains its queue leases and encoded bytes;
  initialization and closure each use a guarded control job, so concurrent calls
  cannot build an unbounded writer backlog and cancellation retains job ownership.
  a loop-thread callback discards them once the writer actually finishes. If the
  event loop ends before a blocked writer, those bounded in-process resources
  remain unresolved until process exit. No asyncio cancellation is claimed to
  terminate a synchronous SQLite operation.
- Worker failure closes optional queue admission and retains fixed sanitized
  diagnostics. Invalid store result vectors are failures, never successful empty
  batches. Transient lock outcomes may retry only within the configured attempt
  bound; stable event IDs make ambiguous retries idempotent at the primary key.
  Queue requeue validates ownership and capacity before mutation and moves an
  older lease to the FIFO head. Lease release requires the exact acquired object;
  copied or stale lease values are rejected. Multiple requeues must occur in
  reverse acquisition order to preserve FIFO. In-flight byte pressure does not
  reorder events. A malformed or contradictory persistence result cannot
  acknowledge a lease; unsupported schema and capacity failures are permanent.
- Worker drain and store closure share one absolute shutdown deadline. The store
  refuses closure while writes remain active. `max_page_count` bounds the SQLite
  main file after checking the effective setting against an existing database;
  pre/post size checks and WAL checkpoint/journal settings are best-effort sidecar
  controls, not a hard aggregate disk quota. No silent event deletion or
  retention policy is introduced. WAL with synchronous=NORMAL can lose recently
  acknowledged commits after sudden power loss. Injected queue and store objects
  have one application lifespan owner and cannot be shared across applications.
  Local SQLite telemetry is not Redis accounting.

## Stage 6.3 trace-event and actual-attempt boundary

- Mint one canonical UUID4 `ActualAttemptId` immediately before the executor calls `adapter.complete()` or first pulls the lazy `adapter.stream()` iterator, after circuit, deadline, replay and accounting gates. Preserve the ID in the terminal `AttemptRecord`. Standalone execution may have no request correlation; it must not fabricate one. Attempt identity is observation evidence, not a financial or provider-delivery permit. A failure to construct identity before invocation fails closed for availability and follows existing cleanup and financial uncertainty paths; it does not authorize replay.
- `EventId` is independent of request, trace and attempt identity and remains stable across serialization. Version 1 immutable event types allow only bounded fixed fields and outcomes; the constructor and parser return fixed sanitized errors. Canonical JSON with exact field sets and a 2048-byte UTF-8 limit is the worker-facing representation. Parsing does not confer trusted provenance, and stable IDs alone do not imply durable or exactly-once delivery.
- Request-scope cache, guardrail, circuit and accounting decisions cannot claim actual attempt identity except settled/uncertain accounting outcomes explicitly correlated to an actual attempt. Validated `UsageSnapshot` distinguishes known zero from unknown; confirmed settlement cost and uncertain held liability are separate. Trace values never mutate the Redis financial ledger. Current Stage 6.3 provides schemas and executor evidence only; owner-specific producers and optional failure isolation belong to later integration.

## Stage 6.2 independent ownership review

- The reusable auth dependency binds correlation only when a gateway owner exists. The outer gateway marks correlation as required, so missing or contradictory scope/ContextVar state is an internal failure rather than a silent standalone-auth path.
- Scope cleanup validates the exact owner token and current immutable snapshot before reset. The outer gateway retains that token and uses it for fixed-diagnostic fallback cleanup after internal scope damage, preserving an earlier response-send error or cancellation.
- ContextVar installation precedes scope publication; a failed installation cannot leave a published partial context. Child tasks inherit creation-time snapshots, including a pre-authentication unbound snapshot if created early. They must be joined under their owning lifecycle; later telemetry workers receive sanitized event values instead of live request context.

## Stage 6.2 request-local correlation boundary

- Separate canonical UUID4 `RequestId` and `TraceId` values are minted by the outer HTTP ASGI owner. A `RequestCorrelation` begins unbound and is bound only after trusted `AuthService.authenticate()` returns an `AuthenticatedTeam`; cross-team rebinding fails. Client-supplied identifiers cannot establish authority.
- A request-local `ContextVar` and matching ASGI scope state carry immutable context across JSON and SSE work. The outer owner resets its token after stream cleanup, including cancellation. Child tasks inherit a context snapshot, so later background telemetry must receive sanitized values and must not retain request context in detached tasks.
- Correlation is never authentication, tenant access, RPM idempotency, financial authorization, or provider-attempt evidence. The RPM ID and accounting reservation IDs remain independent. Current executor records lack a universal attempt-start ID; future instrumentation needs a separate executor-owned seam.

## Stage 6.1 independent review refinements

- The current execution callbacks are observation seams, not complete request, attempt-start, streaming-delivery, circuit, or financial event producers. Future hooks must be installed at each owner and isolate optional observer failures without masking cancellation or mandatory accounting outcomes.
- A queue event-count cap alone is insufficient: proposed submission also caps immutable encoded event bytes and aggregate queued/in-flight bytes, with a tested process-memory budget. A stable event ID and storage uniqueness constrain duplicate persistence; drops still make aggregates incomplete.
- SQLite remains provisional. A lifespan-owned controlled writer, bounded transactions, finite lock waits, disk/WAL limits, retention, and verified nonblocking offload are prerequisites. Asyncio timeouts do not terminate synchronous SQLite operations or threads; bounded shutdown cannot be claimed without proving writer termination.
- Cancellation propagates while accounting cleanup remains bounded best effort and unresolved financial liability stays conservative. Optional telemetry cannot guarantee settlement, repair ambiguous Redis mutations, or become an authoritative expenditure ledger.

## Stage 6.1 proposed observability boundaries

- [Observability architecture](docs/OBSERVABILITY_ARCHITECTURE.md) proposes server-owned request/trace IDs, immutable bounded versioned events, and distinct request-level versus actual provider-attempt evidence. Trusted executor records establish the successful provider target; untrusted response metadata does not.
- Telemetry is optional and best effort. A future bounded nonblocking queue drops new events when full, counts drops, and uses a lifespan-owned worker with bounded persistence and shutdown. Queue or storage failure cannot change authentication, RPM, guardrails, cache isolation, provider replay, streaming commitment, or financial liability. The Redis financial ledger remains authoritative.
- SQLite is the preferred zero-cost first local trace-store candidate, subject to original organizer requirements and approved retention/capacity limits. Redis telemetry must not share mandatory accounting capacity without isolation analysis. Neither storage nor worker is implemented in Stage 6.1.
- Metric populations must distinguish admitted requests, actual adapter invocations, circuit decisions, cache lookups, confirmed settlement, unknown usage, and dropped telemetry. No raw prompts, responses, tool arguments, credentials, detected PII, arbitrary exception text, or high-cardinality IDs are approved for telemetry.
- No original hackathon problem-statement file or authoritative Stage 6 substage roadmap was found in the checkout. The 6.1–6.10 sequence is provisional project planning, not an organizer requirement.

## Stage 5.10 opt-in gateway guardrail and cache integration

- Targeted verification preserves one RPM slot for each HTTP request, independent cache-hit no-expenditure behavior, successful miss settlement, output-rejection expenditure retention, Groq-only fallback population, evaluation and streaming accounting, cross-team cache isolation, and cache-write-failure no-replay behavior.

- Stage 5.10 is implemented as one injected `GuardrailGatewayIntegration`; the default application has `guardrail_integration=None` and activates no public enforcement.
- The integration freezes the same guardrail, input-Pii, output-Pii and streaming policy snapshots for one effective request. Custom `ChatService` instances cannot be composed with enabled integration unless they carry the exact integration object.
- HTTP mappings are: `400/blocked_topic`, `400/pii_rejected`, `503/guardrail_unavailable`, `502/output_rejected`, and `400/streaming_protection_unsupported`.
- Cache lookup is performed only for clean input PII and exact strict-routing candidates. PII-masked requests are cache-ineligible. Cache hits perform no provider call or attempt accounting and are re-protected before delivery.
- Cache misses use the existing resilience executor and financial lifecycle. Population rebinds to the actual successful fallback target and uses `evaluate_cache_response()` plus `store_cache_population()` only. Cache write failure never retries the provider.
- Output PII rejection is independent of financial reconciliation: incurred provider expenditure remains settled or uncertain as established by the executor.
- No public bypass field, evaluation inference, production prompt registry, production cache/reuse authority, or streaming chunk PII engine was added.

| Decision | Reason and trade-off |
| --- | --- |
| Monorepo with independently runnable logical services | Shared contracts and simple solo development; service boundaries must remain explicit. |
| Gateway owns auth, routing, providers, budgets, rate limits, caching, guardrails, prompt resolution, telemetry | One request path and policy enforcement point; gateway may become a scaling hotspot. |
| Gateway uses local/cached control-plane state per request | Avoid synchronous control-plane HTTP dependency on every request; policy propagation is eventually consistent. |
| Refund agent accesses providers only through gateway | Consistent controls and accounting; agent depends on gateway availability. |
| Evaluation worker sends authenticated gateway requests with explicit model/prompt, cache bypass, no silent substitution | Reproducible evaluations; less routing flexibility. |
| PostgreSQL/pgvector for durable data; Redis for operational state and asynchronous queues | Clear roles; two systems to operate. Neither is integrated yet. |
| Each service owns its tables and migrations; cross-service access through contracts | Limits coupling; adds contract work. Exact schema ownership remains to be designed. |
| Asynchronous trace processing with versioned events and sanitized telemetry | Keeps request latency low and limits secret exposure; requires eventual consistency and failure handling. |

These are design commitments, not implemented production behavior. Deployment and provider assumptions remain unresolved in [PROJECT_STATUS.md](PROJECT_STATUS.md).

## Stage 6.5 SQLite trace persistence
- SQLite persistence is opt-in and application-owned. Normal bootstrap creates
  neither a database nor a worker.
- Schema 1 uses stable event IDs and canonical payload BLOBs. Identical
  duplicates are replayed; conflicting IDs fail explicitly.
- SQLite connection and work execute on one dedicated writer thread; the event
  loop tracks at most one outstanding write. Cancellation may leave an underlying
  write running until the writer completes or shutdown closes it.
- Worker retry is bounded to three attempts for transient lock and uncertain
  commit outcomes. Permanent, invalid, capacity and conflict outcomes discard
  owned leases under the fixed worker policy.
- Shutdown is deadline-bounded. Queued work may be drained, outstanding work
  remains explicitly tracked, and process termination or blocked I/O is not
  promised to be lossless or hard-stoppable.

## Stage 6.4 bounded asynchronous trace queue
- Queue retention is application-local memory with exact count and serialized-byte
  limits. It is no durable or exactly-once transport.
- Provisional defaults are 4096 events, 8 MiB queued bytes, 2048 bytes per event,
  64 in-flight events and 64 KiB in-flight bytes.
- Submission is drop-newest and nonblocking. It uses same-event-loop
  `asyncio.Queue` operations only; cross-thread submission is unsupported.
- Consumer leases preserve exact in-flight ownership and resource subtraction.
- Closure rejects submissions but retains already accepted queued events.
- Queue failure is optional telemetry behavior and cannot change mandatory
  gateway or financial decisions. No runtime producer or Stage 6.5 worker is
  activated.

## Stage 5.9 standalone streaming compatibility and evaluation cache bypass

- `StreamingProtectionRequirement` is an explicit trusted, team-bound injection with version 1 and either `mandatory` output protection (a same-team `PIIProtectionPolicy` is required) or explicit `not_required` protection. Missing context never means protection is disabled. `StaticStreamingProtectionRequirementResolver` snapshots its input mapping and is for tests/composition only; no production authority or public request field exists.
- `evaluate_streaming_compatibility(*, team, request, resolver)` returns a sealed decision bound to the exact team and canonical request snapshot. Complete non-streaming responses remain compatible with the existing Stage 5.5 protector. Streaming with mandatory protection is incompatible; streaming with an explicit trusted `not_required` requirement is compatible. This decision does not protect output, authorize provider work or change route behavior.
- The Stage 5.5 protector validates complete normalized responses. It cannot safely protect sensitive values split across separate chunks, nor partial tool-call JSON. Stage 5.9 does not inspect, buffer, redact or reject chunks, and does not claim complete streaming PII detection. Production protected streaming remains unsupported until a complete-output or incremental protocol and bounded delivery/failure contract are approved.
- Resolver failures have fixed sanitized reason codes; cancellation propagates. Compatibility snapshots reuse canonical JSON validation bounded at 512 KiB, depth 128 and 131,072 nodes. HTTP body parsing precedes the standalone evaluator. The decision version is strict; semantics changes require an explicit contract version update.
- `evaluate_cache_bypass(*, team, request, reuse, streaming_compatibility=None)` returns a sealed `CacheBypassDecision` whose lookup/population bypass flags are always identical. Streaming, evaluation, missing/invalid/cross-team classifications, non-reusable workloads, invalid requests and a supplied incompatible/mismatched streaming decision bypass both operations. A no-bypass-needed result is not cache authorization; existing permission, prompt, output-protection, execution provenance and lifecycle gates still apply.
- Evaluation classification uses the existing injected `CacheReuseAssessment`; no asynchronous resolver, durable evaluation runner, policy provisioning, route inference or adaptation from `EvaluationPolicy` is added. `EvaluationPolicy`/`EvaluationPolicyStore` remain synchronous and do not establish that a request is executing an evaluation. The cache-bypass contract cannot be inferred from `enable_eval_hooks`, an API key, client content or a header.
- `CacheReuseAssessment` is team-bound but not request-bound. Trusted composition must derive it from the exact current request for each decision. `CacheBypassDecision` binds to the request but cannot prove the assessment's provenance; this remains a production integration constraint.
- `evaluate_cache_request(...)` rejects a streaming request before resolving cache permission. `CacheIdentity.derive()` already rejects streaming, while Stage 5.8 rejects non-reusable/evaluation classifications and rechecks the exact reuse assessment before population and candidate authorization. Low-level `RedisCompletionCache.get()`/`put()` remain storage primitives; no cache lifecycle or cache identity change is activated.
- No `ChatService`, SSE, provider, accounting, RPM, Redis, public gateway, HTTP error mapping, output protection, budget or reservation behavior changes. Cache bypass is not provider or financial authorization and may skip only cache lookup/population. The ordinary bootstrap keeps `accounting_enforcement_active=False`.
- Future lifecycle ordering must evaluate original-input blocked topics before any masking, protect later prompt-introduced content, use the final protected request for provider serialization and financial estimation, and make PII-bearing requests cache-ineligible under the proposed baseline. Rejected input must not reach provider invocation or financial reservation. Output protection remains Stage 5.5's complete-response contract; no Stage 5.10 activation is implied.

## Stage 5.8 standalone cache eligibility and invalidation

- Cache permission is a required trusted team-bound injection, not a client request field, evaluation-policy inference or normal-team default. The static resolver is only a development/test implementation; no production permission source exists.
- Cache reuse requires an explicit server-side `CacheReuseAssessment` classified exactly `reusable`. Personalized, time-sensitive, external-state, evaluation and unknown workloads fail closed. No prompt registry or authoritative classifier exists, so production callers must establish this authority before any lifecycle activation.
- Population requires a nonserialized in-process seal issued only from the actual `ResilienceExecutor.complete()` success path with trusted `AuthenticatedTeam` context. Before the adapter is awaited, the executor bounds, deep-copies and fingerprints the request snapshot it supplies to that adapter using shared `build_payload()` semantics. The seal binds the team ID, request fingerprint, final successful provider/model attempt and normalized response snapshot; copied/replaced results do not carry valid evidence. If team context or bounded evidence is unavailable, completion still succeeds but is not cache-eligible. Public `ExecutionResult` return type and financial lifecycle remain unchanged.
- Population re-resolves permission and stores only an output-protected clean response with no PII findings. A cache hit remains an untrusted candidate and must be re-protected against current request and output policy before any later delivery. PII found in a candidate may be masked for a downstream trusted consumer but is not eligible for repopulation.
- The Stage 5.7 low-level `RedisCompletionCache.put()` remains a storage primitive and does not itself enforce the Stage 5.8 permission/provenance gate. Any future lifecycle population path must use `store_cache_population(...)`.
- Invalidation is tenant/identity/target-bound and compare-deletes exact observed canonical bytes atomically. Stale generations are preserved; ambiguous acknowledgements are not replayed. No key scans or broad deletes are permitted.
- The permission resolver is async, matching guardrail/PII resolver boundaries. `EvaluationPolicy` remains synchronous and has no cache field; no adapter or production provisioning is implied. These contracts remain standalone and do not activate gateway caching, evaluation bypass, Stage 5.9 streaming, provider behavior, financial accounting or RPM changes. The seal is in-process provenance, not cryptographic authentication or a defense against arbitrary code running in the process. Provider adapters remain trusted to honor the existing request non-mutation contract, and policy rechecks cannot be atomic with Redis mutation or later delivery.
- After asynchronous output protection, population rechecks both permission and the original execution evidence before constructing an eligible storage candidate. These checks reduce mutation/revocation windows but do not make policy resolution atomic with Redis writes or later delivery.

## Stage 5.6 standalone exact-match cache identity

- `CacheIdentity.derive()` requires explicit `PromptIdentity` and caller-supplied trusted contexts; it does not invent a prompt version or resolve policies. The shared `RoutingPolicy` currently has no version field, so its effective strategy and sorted allowed-provider set are included directly. If a versioned routing source is added, its version must also be bound.
- The identity covers authenticated team ID, prompt identity, requested routing model, routing policy fields, exact resolved provider/model, the canonical payload produced by `providers.transport.build_payload()`, allowed input guardrail policy version, clean input PII policy identity and `OutputProtectionIdentity`. Provider serialization semantics have a named version that must change when `build_payload()` semantics change.
- A non-`auto` request model must match the resolved model exactly; Gemini and Groq use the same shared transport builder, with no adapter-specific request transformation found. The request schema's effective fields are `model`, ordered `messages`, `temperature`, `top_p`, `max_tokens`, `max_completion_tokens`, `stream`, `stream_options`, `tools`, `tool_choice` and `response_format`; this identity rejects streaming and tool-bearing requests, but preserves explicit empty arrays. Unknown fields (including `n`, `stop`, `seed` and penalties) are rejected by the strict schema.
- `GuardrailInputDecision` has no request fingerprint. To prevent combining an allowed decision for request A with blocked request B, identity derivation re-evaluates the exact clean effective request using Stage 5.3's existing extraction, normalization and literal-match primitives against the supplied snapshot. This proves content satisfies that policy snapshot, not that a particular historical evaluation ran on the same request.
- Canonical JSON uses sorted object keys, ordered arrays and exact text/Unicode, with strict UTF-8, finite-number, cycle, node, depth and encoded-byte checks. Integer/float representations remain distinct (`1` vs `1.0`), as do `-0.0` and `0.0`. The shared transport's `exclude_none` behavior collapses omitted and explicit-null optional values; explicit empty arrays remain. Stage 5.4's request-bound extraction is revalidated; no truncation occurs.
- Missing, invalid, unavailable-as-absent, cross-team or mismatched context fails closed. Only an allowed input decision and `clean` PII result with no findings can produce an identity. Masked/PII-bearing input, streaming, nonempty tool definitions/call history, any tool choice, tool-result messages and a target disallowed by routing policy are ineligible. Personalized requests and evaluation workloads remain lifecycle exclusions that this API cannot infer or enforce.
- Stage 5.6 proposed `<validated namespace>:cache:{team:<team_id>}:completion:<sha256>`; at that stage `key_for_namespace()` constructed only a string and no Redis operation occurred. Stage 5.7 subsequently added the exact key shape to the `RedisKey` allowlist and implemented standalone storage without gateway activation.
- Identity derivation is not cache authorization or eligibility. It cannot prove the trusted target's runtime provenance; lookup must use a pinned eligible target, while a population after fallback must use the successful attempt's actual provider/model. Output PII findings, guarded output acceptance, failed/incomplete responses and cache-hit re-protection require a future lifecycle gate.
- The standalone SHA-256 identity does not encrypt prompts or establish authorization. No cache source activation, gateway integration, provider call, Redis mutation, RPM/financial behavior change or production bootstrap change is included. The normal bootstrap remains with accounting enforcement disabled.

## Stage 5.7 standalone Redis cache storage

- `RedisKeys.cache_completion(team_id, identity_digest)` adds only `cache:{team:<team_id>}:completion:<64-lowercase-hex>` to the trusted Redis resource allowlist and preserves Stage 5.6's logical key string. `{team:<team_id>}` is a Redis Cluster hash tag, the same tenant slot used by team budget keys; every cache script operates on one key. No arbitrary key input or RPM/financial key format change is introduced.
- `CacheEntry` serializes schema version, owner, identity and identity version, fresh UUID generation, resolved provider/model, clean output-protection status/identity and a normalized `ChatCompletionResponse`. It does not contain prompts, credentials, response headers, or the canonical material used to derive identity. The public constructor requires a clean `OutputProtectionResult`, which validates the response against its policy and request context; only this in-process construction receives the nonserialized seal accepted by `put()`. `from_bytes()` produces an unsealed read candidate and cannot be replayed as write-time protection evidence. Because `CacheIdentity` is opaque, storage cannot prove that the output policy used for the entry is the same policy included in identity derivation; the trusted caller must ensure both came from the same effective request and policy snapshot.
- The complete serialized envelope—not only response content—is bounded at 64 KiB of UTF-8 bytes. JSON is deterministic (sorted object keys, compact separators, exact Unicode), strict UTF-8, and rejects duplicate keys, non-finite numbers, invalid Unicode, unsupported values, depth above 64 and more than 16,384 nodes. Reads validate the strict response schema; chunks and unknown fields are unsupported. No truncation occurs.
- TTL defaults to 300 seconds and the trusted internal constructor accepts only strict integer seconds in `[1, 300]`; there is no client-controlled TTL. A single trusted Lua script issues `SET key value EX ttl`. Read scripts atomically check `PTTL`, Redis string type/size and value; persistent entries and remaining TTL above 300 seconds are unsafe, and reads never refresh expiration. Redis server TTL semantics determine expiry.
- Concurrent valid writers use simple atomic last-writer-wins replacement, with a new UUID generation for each put. Cache writes are never blindly replayed; a timeout or ambiguous acknowledgement returns `uncertain`, not confirmed persistence. Optional cache failure does not trigger provider retries or financial mutation.
- Corruption cleanup is one atomic exact-observed-value compare-and-delete, attempted only for bounded entries with a parseable valid generation. Malformed JSON without a trustworthy generation and oversized values are left for expiration. Cleanup acknowledgement ambiguity is ignored as cache cleanup is non-authoritative; a subsequent read still validates the current value.
- A hit is only a validated candidate: storage does not establish trusted identity derivation, actual provider attempt provenance, request eligibility, response completeness, or authorization to deliver. Stage 5.8/5.10 callers must supply the actual successful target, same-team validated identity, current output policy and accepted protected response, and must re-protect candidates before delivery. No gateway, invalidation, semantic cache, prompt registry, streaming, or evaluation bypass is implemented.
- The cache shares the configured 128 MiB Redis instance with financial and RPM state under `noeviction`. Cache keys are resource-separated and cache writes alone receive TTL; financial and RPM data retain existing representation and persistence. `noeviction` does not reserve memory for financial writes: cache data can contribute to pressure that causes later financial or cache writes to fail. Future capacity isolation and monitoring remain required. No financial reservation, settlement, reconciliation, RPM, provider or bootstrap behavior changes.

## Stage 5.5 standalone non-streaming output protection

- The standalone `protect_response()` path uses a trusted authenticated team and the existing team-bound `PIIProtectionPolicy` resolver. It requires the validated non-streaming request as trusted context and a normalized `ChatCompletionResponse`; it does not add client-controlled policy fields or bypasses.
- Response choices remain separate. The evaluator inspects supported assistant text, tool-call IDs/names/arguments, finish reasons, response ID and model. Numeric choice indexes and usage are preserved; provider-only refusal/extra fields are discarded by the existing normalizer and are not part of the client response schema.
- MASK is limited to ordinary free text. Tool-call data and JSON/schema-constrained content are protected by rejection, not rewriting. Parseable JSON is conservatively considered structured even without a JSON response-format request. Duplicate object keys, nonstandard/non-finite JSON numbers, malformed tool arguments, malformed requested JSON and malformed JSON-shaped text fail closed. JSON object format requires an object root; general inner JSON Schema validation is not implemented.
- Request context is revalidated within Stage 5.4's resource bounds and snapshotted with the response before asynchronous policy resolution. A future gateway must supply the actual request associated with the provider response; transport may override the request model with the trusted resolved model, and the standalone evaluator does not prove response provenance.
- A protected result owns a bounded serialized snapshot and returns a newly validated response copy. Final output is rescanned against all policy categories. Rejected/failed results expose no deliverable response; no raw match values or response bodies are included in diagnostics.
- Provisional output-only development limits are 64 choices, 256 total tool calls, 64 KiB aggregate UTF-8 text, 32 KiB tool text and 128 KiB serialized response. The revalidated request context uses Stage 5.4's limits of 256 messages, 64 KiB aggregate text and 64 KiB tool text. These are standalone bounds, not provider transport limits; initial HTTP/provider parsing and buffering precede this evaluator.
- No approved output-topic authorization exists. `EvaluationPolicy.blocked_topics` is consumed by input evaluation only, so Stage 5.5 does not extend it to generated output. Restricted-topic and semantic moderation behavior remains unresolved.
- Output protection does not recalculate or invoke accounting, release liabilities, retry/fallback providers, mutate RPM/Redis/cache state or integrate with `ChatService`. Provider usage evidence is copied unchanged. Rejection occurs after provider expenditure and cannot erase it.
- Streaming delivery, public enforcement/error mappings, cache decisions and lifecycle ordering remain future integration work. Guarded streaming must be gated before provider execution until safe delivery is defined. The proposed conservative cache rules are: rejected/failed results cannot populate; only accepted protected responses may be considered; PII findings make a response cache-ineligible; cache hits require output protection; and the output protection identity must participate in future cache identity. No cache code is added.

## Stage 5.4 standalone PII protection

- Email, telephone, Luhn-valid payment-card candidates and Verhoeff-valid Aadhaar-like identifiers are supported synthetically.
- Valid format or checksum does not prove real identity.
- Masking is allowed only for free-text message content.
- Structured provider-bound text, including model/tool identifiers, assistant tool-call IDs, tool-result `tool_call_id`, named tool choice, tool definitions/arguments and response-format schemas, rejects rather than masks when PII is detected.
- Findings retain category, source-bounded original spans, validated safe field location and source length; connected overlapping intervals are merged to protect the full covered union.
- MASK and REJECT protection modes are trusted immutable policy options.
- PII policy resolution is team-bound and uses the existing asynchronous resolver boundary; its policy type remains separate from Stage 5.2. The Stage 5.2 evaluation adapter wraps its synchronous process-local store read.
- Processing limits are 256 messages, 64 KiB combined supported text and 64 KiB tool text by UTF-8 bytes; initial HTTP parsing is outside these limits.
- The versioned SHA-256 identity binds configuration plus detector/masking semantics version. A semantics or placeholder change requires a version bump. It is not cache identity integration or authorization. Output PII protection is available as a standalone Stage 5.5 evaluator; PII cache ineligibility remains a future lifecycle requirement.
- Results own an immutable serialized request snapshot and return schema-validated defensive copies. Clean/masked results are rechecked against all categories in their attached policy; post-mask byte growth or residual findings fail closed.
- The implementation is standalone and has no provider, Redis, financial or public HTTP activation.

## Proposed Stage 5.1 guardrail and cache architecture

- Stage 5.1 is architecture-only. It does not implement moderation, PII, cache storage or cache invalidation.
- The proposed initial policy is deterministic normalized literal matching over immutable `EvaluationPolicy.blocked_topics`. It is not comprehensive semantic moderation.
- A proposed local PII detector may reject or mask input/output, but masking and rejection actions require organizer approval.
- Input guardrail rejection must precede provider I/O, accounting reservation and cache population.
- Output rejection preserves provider expenditure and never erases uncertain liability.
- Cache identity must include team, prompt/model/provider, generation parameters, prompt/routing/guardrail versions and a cache format version.
- The initial cache is exact-match and excludes streaming, tools, evaluation-bypass requests, PII-sensitive requests, failed or uncertain results and requests with missing versions.
- A 300-second TTL and 64 KiB entry bound are proposed engineering recommendations, not approved defaults.
- Guarded streaming is unsupported until buffering, incremental inspection or an approved alternate contract is selected.
- Stage 5.3 adds only a standalone deterministic text evaluator. It extracts message content, tool call names/arguments and tool declarations; it does not evaluate provider response content or unsupported content parts.
- Message boundaries remain separate. Literal phrase matching does not concatenate unrelated messages.
- Oversized input fails with a fixed internal reason rather than silent truncation.
- Stage 5.2 implemented immutable `GuardrailPolicySnapshot`, validated `GuardrailPolicyVersion`, normalized topic tuples and server-side resolver contracts only.
- `EvaluationGuardrailPolicyResolver` adapts the existing process-local `EvaluationPolicyStore`; its process-local state is not durable cache-policy provenance.
- Policy identity is derived from team, source version, normalization mode and effective normalized restrictions; it changes when restrictions change and deduplicates equivalent normalized topics.
- RPM precedes input guardrails for authenticated, schema-valid requests; later guardrail rejection remains RPM-neutral from the provider-accounting perspective.
- A trusted evaluation cache bypass skips lookup and population but never bypasses authentication, RPM, guardrails or financial authorization.

## Stage 4.4 exact modeled attempt costs

- Final review confirmed that direct construction of `EstimatedRequestCost` needs strict field-type and output-source validation. The constructor now rejects invalid objects with a fixed safe error; only `estimate_request_cost()` derives a result from request, estimate and snapshot together. A direct caller can still supply a semantically unrelated but valid cost because the result does not store its pricing snapshot; future financial integration must use the factory and bind the snapshot to the actual invoked target and durable price version.
- `AttemptCost` is a nonnegative, bounded modeled cost for one attempt in integer `10^-24` INR units. Storage accepts at most 38 canonical ASCII digits without signs, leading zeros, or scientific notation; exact Decimal input permits at most 128 coefficient digits before integer conversion. Negative zero and float monetary inputs fail. Signed cumulative team balances and deficits remain separate future ledger contracts and must not inherit the per-attempt cap.
- Existing routing contracts permit at most 1 billion estimated input tokens, 1 billion estimated output tokens, INR 1 billion per million tokens per price, and 18 fractional price digits. One token at `10^-18` INR per million costs exactly one `10^-24` INR unit. The maximum estimated attempt is `2 × 10^36` units (INR 2 trillion). Coefficient/exponent conversion and integer multiplication avoid caller Decimal context and implicit rounding.
- Normalized `TokenUsage` has no upper bound or total-equals-parts requirement. Stage 4.4 separately supports at most 10 billion reported prompt and 10 billion completion tokens, with total exactly their sum and at most 20 billion. This accounting-specific software cap yields maximum modeled actual attempt cost `2 × 10^37` units (INR 20 trillion); out-of-range or inconsistent evidence fails without truncation. It is not a provider context-window or billing guarantee.
- `PricingSnapshot` requires both exact nonnegative prices, a target and nonblank provenance. Missing differs from zero. Provenance is not an immutable tariff version or proof of provider billing semantics. Estimated cost uses the existing heuristic and an output allowance that may be defaulted; that default is not forwarded as a hard provider limit. Actual modeled cost uses prompt and completion counts separately. Missing usage, hidden tokens and inconsistent total-token semantics require future verification and reconciliation.
- No Redis financial mutation, signed team balance, reservation, settlement, provider lifecycle hook or public budget enforcement is added. Future CAS accounting must bind price identity and use a separate cumulative balance representation. Real Redis verification remains outstanding because Docker's Linux engine was unavailable.

## Stage 4.7 standalone usage reconciliation and Stage 4.6 ownership correction

- The Stage 4.6 independent review reproduced authorization reconstruction: `dataclasses.replace()` reset the receipt's local used flag, and a configured accounting dependency could return it for another invocation. Trusted `BudgetAttemptAccounting` now issues only from a confirmed `NEW` IN_FLIGHT transition. An identity-keyed weak issuance table and synchronous lock consume the exact issued object once. Copies, reconstruction, direct construction and concurrent reuse fail; consumed entries are removed. The trust boundary is the accounting implementation and its internal issuance method, not arbitrary code executing in the Python process.
- Stage 4.7 stores the original price provenance separately from reconciliation provenance and retains transition and prior UNCERTAIN evidence. Validated provider usage is captured before settlement so caller mutation cannot alter the charged amount. The immutable original pricing snapshot, target, team, generation, attempt and operation identities must match. Python calculates exact cost; the Redis Lua script compares canonical strings and atomically updates held, settled, version and record fields without monetary arithmetic.
- SETTLED removes the original hold and adds the full actual cost once, including a deficit if actual charges exceed the reservation or budget. A negative available balance denies further reservations. UNCERTAIN keeps the hold. Late trusted evidence can settle UNCERTAIN, and conflicting evidence fails closed. Lost mutation replies return AMBIGUOUS without automatic replay; later read or trusted invoice evidence is required for recovery. A present validated zero is distinct from absent or malformed usage. Provider usage is not final billing proof.
- Full-state validation now rechecks SETTLED actual cost against captured usage and original per-token price evidence, preserves the 20-billion total-token software bound and validates reconciliation provenance and lifecycle identities. The standalone adapter derives stable settlement and UNCERTAIN evidence identities for replay, requires that a receipt was actually consumed for provider invocation before reconciliation, and rejects direct or reconstructed receipt misuse.
- Executor reconciliation uses its separate bounded five-second cooperative cleanup allowance after provider activity, including when the provider execution deadline has expired. Failed reconciliation preserves possible liability and uses fixed safe diagnostics; for provider failures, an unconfirmed UNCERTAIN transition stops retry and fallback and surfaces `ExecutionAccountingError`. Cancellation and deadline outcomes still propagate distinctly. No guarantee is made for an uncooperative dependency or Redis outage. The 1,024 historical-record cap still requires a durable archival design. Stage 4.8 adds standalone executor-level streaming accounting; public gateway budget enforcement and evaluation provisioning remain outside Stage 4.7.

## Stage 4.8 standalone streaming accounting

- The standalone resilience executor requests usage internally when needed, without mutating the caller's request, and hides internally added usage-only chunks. It settles only one complete usage-only chunk following a finish marker and clean provider termination. Missing, partial, inline, pre-terminal, duplicate, malformed or unsupported usage remains UNCERTAIN; repeated cumulative snapshots are never summed.
- Gemini and Groq share the same SSE normalizer. Mocked transport tests establish normalization behavior, not live provider usage or billing guarantees. Provider-reported usage is modeled evidence, not invoice proof. SSE `[DONE]` means stream completion and is not a settlement receipt.
- Streaming authorization precedes lazy provider iteration; each actual retry or fallback needs independent confirmed authorization. Cancellation, deadlines, ambiguous writes and generation replacement retain liability and prevent unauthorized replay. Financial state has no TTL and retains a 1,024-record cap.
- Accounting remains standalone and is not enabled in public gateway bootstrap or public SSE. Stage 4.9 adds evaluation budget-state provisioning only; public chat RPM/budget enforcement and public accounting remain future work.
## Stage 4.9 evaluation policy provisioning

- Evaluation provisioning remains environment-gated, but `ENABLE_EVAL_HOOKS` is route enablement, not provisioner authentication. The accepted trust boundary is restricted deployment ingress; public exposure of the unauthenticated route is unsafe and the source does not claim to authenticate organizer calls.
- Stage 4.9 validates `rpm`, paise-exact `budget_inr`, and bounded `blocked_topics`, stores an immutable version-1 process-local policy, and create-only initializes a Redis team-budget hash before issuing the API key. No client-supplied team identity, cross-team target, token cap or budget period is accepted.
- Collision, missing Redis, Redis timeout/connection failure and lost initialization replies prevent credential delivery. Existing Redis financial state is never overwritten or deleted as compensation.
- Cancellation or partial failure disables the team, revokes an already-issued key when possible, and removes only local routing/evaluation installations. An initialized budget state remains for reconciliation; it is not used as proof of a usable key unless initialization was confirmed and key issuance succeeds.
- Public chat RPM admission, public budget reservation/checking, accounting failure mapping and `accounting_enforcement_active=true` are not added in Stage 4.9. Evaluation provisioning is distinct from request-time financial enforcement and must not be reported as such.

## Stage 4.10 source integration

- Stage 4.10 integrates trusted injected RPM and accounting dependencies after authentication. Production bootstrap keeps `accounting_enforcement_active=False`.
- RPM admission occurs once per authenticated request and is keyed by `AuthenticatedTeam.key_id`; retries and fallbacks do not add another client admission.
- Missing policy, missing state, Redis failure and ambiguous accounting fail closed. When enforcement is active, static chat execution cannot silently bypass the routed accounting executor.
- No normal-team policy, unlimited budget, provider/model acceptance field or environment activation flag is invented. Operational activation remains externally gated.
- Insufficient modeled budget internally remains `INSUFFICIENT` and is temporarily exposed through the existing safe `503/accounting_unavailable` mapping. A dedicated `402/budget_exhausted` contract is not invented and remains organizer-confirmation pending.

## Stage 4.6 standalone provider-attempt accounting

- Stage 4.6 adds only RESERVED -> IN_FLIGHT and RESERVED -> RELEASED transitions. IN_FLIGHT means a newly confirmed ownership-safe execution authorization, not proof of provider receipt or billing. Existing IN_FLIGHT evidence does not authorize provider invocation, and the same transition ID is retained across retries.
- `BudgetAttemptAccounting` requires an authenticated team, actual selected provider/model, matching pricing snapshot and modeled attempt cost. It reserves one independent attempt and operation identity, then confirms IN_FLIGHT through the existing generation-fenced CAS. Missing pricing, mismatched pricing, insufficient funds and ambiguous outcomes return deny/ambiguous decisions and never invoke a provider.
- `ResilienceExecutor` consumes the explicit accounting dependency only after routing authorization and a circuit permit. Accounting failures are distinct from provider failures and do not modify circuit health. Circuit-open candidates and synthetic chaos never reserve funds. Accounting latency is inside the existing overall deadline.
- Cancellation or timeout after reservation does not release IN_FLIGHT liability. Safe release is permitted only for a confirmed RESERVED record using trusted non-invocation proof, the original identities and generation, and exact held reduction. Historical reservation evidence remains in Redis; the 1,024 limit remains a live active-record bound, not premature record retirement.
- Accounting-enabled streaming is explicitly rejected. Public gateway bootstrap remains intentionally accounting-free. Usage settlement and UNCERTAIN reconciliation were deferred from Stage 4.6 to Stage 4.7.

## Stage 4.5 standalone budget reservation

- Final source review reproduced three defects: a confirmed CAS conflict could follow a replacement generation, mutated nested cost/pricing could pass request construction and reach a financial write, and malformed duplicate record fields in the Lua arguments could overwrite a reservation record inside the single `HSET`. The service now snapshots and revalidates nested values before its first network suspension, pins the first observed generation across retries, and validates Lua field shapes and bounded arguments before mutation. Direct record serialization validates generation, version and size. Deterministic regressions cover these cases; actual Lua execution remains unverified while Docker is unavailable.
- One team-scoped Redis hash holds canonical state and immutable RESERVED records. A bounded CAS script compares the entire state identity and writes version, held total, count, attempt record and operation mapping with one `HSET`. Monetary arithmetic stays in Python integers; Lua never converts money to numbers. Three total CAS attempts bound contention, using the same server-generated identities throughout.
- Cumulative nonnegative monetary fields support `0..10^60-1` units, independent of the smaller per-attempt bound. Available balance is signed and may be negative. Version stops at `10^18-1`; 1,024 live RESERVED records cap local hash growth without expiring or deleting liabilities. A zero-cost reservation requires nonnegative availability. The 1,024-record cap is provisional and cannot imply production throughput; future lifecycle stages must retain durable idempotency evidence when they retire active records.
- Explicit trusted initialization can create an absent hash, but Redis absence cannot prove first provisioning. Without an external durable authority, reinitialization after state loss could reset liability; the gateway does not call this initializer automatically. Lost mutation replies remain ambiguous and cannot authorize execution. The Stage 4.5 service is disconnected from provider calls, public HTTP and evaluation provisioning. Local AOF is not a production ledger.

## Stage 4.3 per-key RPM admission decisions

Final source review found that the Lua script did not check its exact key/argument counts, could understate fractional-score Retry-After when Redis converted a Lua number to an integer reply, and did not inspect `EXPIRE` after inserting a member. It now validates counts and bounded integer Redis time before writes, fails closed on a pre-existing set above 10,000 members, rounds the millisecond delay upward in Lua, and treats a failed TTL result as an invalid admission. Wrong-type keys error before mutation. Negative or expired scores are pruned; active fractional scores remain counted, with a ceiling delay when used as the denial boundary. A future-dated newest score stops before pruning. These source corrections have opt-in actual-Lua regressions, but Docker was unavailable during review, so their behavior on Redis remains unverified. A deterministic repository regression separately reproduced acceptance of an otherwise valid admission carrying a different RPM than the requested policy; the repository now rejects that mismatch with a fixed invalid-response error.

`ZREMRANGEBYSCORE` is the first write. Subsequent `ZSCORE`, `ZCARD` and `ZRANGE` are reads; `ZADD` can insert one member, followed by `EXPIRE`. A script error or unsuccessful expiration after `ZADD` can leave that member without an idle TTL because Lua does not roll back earlier writes. The wrapper returns a safe failure, so downstream work must not proceed; the member remains conservatively counted by later admissions until pruned, while an idle orphan key can persist. There is no single Redis sorted-set command that also sets the key TTL. A 65-second TTL is refreshed only after a successful new admission. Per-key 10,000-member protection does not cap memory across unlimited distinct key IDs.

- Internal `RatePolicy` accepts only integer RPM 1–10,000, matching the evaluation policy bound. `RateLimitService` uses `AuthenticatedTeam.key_id`, not team ID, plaintext credential or digest. `RateRequestId.new()` generates a 32-character lowercase hex identity; callers retain it across any confirmation attempt. No public request can supply this identity or policy.
- One Redis sorted set per key stores admitted request IDs at Redis `TIME` in integer milliseconds. The active boundary is `score > now - 60000`; a score exactly at the cutoff expires. The Lua script validates arguments and checks future-dated members before writing, removes expired members, checks duplicates, then either adds one member and sets a 65-second idle TTL or denies without adding a member. Lua atomicity serializes concurrent admissions but does not roll back writes if a later command errors.
- A duplicate active request ID reports admitted with `duplicate=True`, the current active count and remaining capacity, even after RPM is lowered below that count. It does not move the score, extend TTL, consume another slot, or permit a second downstream invocation. Idempotency ends when history expires. A denied request has `duplicate=False`; Retry-After is the ceiling in seconds of the expiration of the member at sorted index `active_count - rpm`, so a lower policy waits for enough members to leave.
- New admissions are bounded by RPM at 10,000 members per key; lowering RPM can leave a previously valid count above the new limit. Denied and duplicate operations add no member. An ambiguous timeout or connection failure is never replayed by the foundation or rate service and must block downstream work unless the original identity is authoritatively confirmed by a future integration. Redis history loss is allowed for operational RPM but is not a model for financial-accounting recovery. Clock rollback with future scores fails closed; a large forward jump can shorten effective elapsed history. Redis Cluster and live script behavior remain unverified until a real Redis run.
- Stage 4.3 adds an internal service and repository only. Chat execution, evaluation provisioning, auth, routing, retries, SSE, budget reservation and public HTTP mappings are unchanged. Future 429/503 mappings require explicit gateway integration and a trusted per-key RPM policy source.

## Stage 4.2 Redis infrastructure decisions

Final review of installed `redis-py 7.4.1` found that async connections call their retry object's async `call_with_retry`. The initial foundation supplied `redis.retry.Retry` (synchronous), so the effective pool had the wrong retry class; it is corrected to `redis.asyncio.retry.Retry(NoBackoff(), 0)`. The effective connection was inspected and a deterministic failure executed once. `retry_on_timeout=False` alone is insufficient evidence because redis-py can also retry connection failures; the explicit async zero-retry policy covers the underlying command. Wrapper-level code separately retries `EVALSHA` once only after a definite `NOSCRIPT`.

Final review also reproduced invalid direct `RedisOptions` construction, malformed activation input appearing in Pydantic error text, oversized UTF-8 script arguments accepted by character count, and direct `RedisKey` construction accepting unknown resource layouts. Direct options now validate the same URL, namespace, pool and timeout bounds as settings; settings errors hide supplied input; script arguments are bounded by encoded bytes; and direct keys accept only the reserved resource shapes. Script source encoding failures use fixed validation errors. A Lua runtime error does not roll back earlier writes in that script; future mutating scripts must validate before their first write and use idempotent operation IDs where needed.

- Use `redis-py` 7.x `redis.asyncio` with a single application-owned client, bounded pool (1–128), 0.05–10 second connection and operation timeouts, RESP2 and explicit zero retry policy. Construction occurs in lifespan; enabling the foundation requires validated `REDIS_URL` and successful startup `PING`. Default bootstrap remains Redis-free. A connected foundation does not enforce accounting.
- Keep URL credentials in `SecretStr`, exclude the URL from option/key/script representations, and map Redis connectivity, timeout, invalid response and configuration failures to fixed messages. External clients are never closed. Cancellation propagates. A storage failure is distinct from a future CAS conflict.
- Reserve versioned namespace `tomato:m3:v1` and validated internal identifiers. Rate keys carry a key-ID hash tag; team state, attempts, liabilities and operation IDs share a team-ID hash tag. This prepares single-slot team scripts without claiming Redis Cluster support. No key contains a plaintext API credential or digest.
- Execute bounded trusted Lua by `EVALSHA`. A definite `NOSCRIPT` may load that exact script and retry once; timeout, connection loss and cancellation never trigger replay. Future financial mutations require operation-specific idempotency and must not use Lua arithmetic on large monetary integers. No accounting scripts or CAS state machine are implemented here.
- The optional local Redis 7.4 Compose service binds to localhost, has `noeviction`, 128 MiB Redis and 256 MiB container limits, and persistent AOF `everysec` data. This persistence can lose recent writes and is not a durable financial ledger. Redis startup connectivity, availability and future accounting enforcement are separate states. The local Docker daemon was unavailable during implementation, so real Redis behavior remains unverified.

## Stage 4.1 proposed accounting decisions

- [M3 budget architecture](docs/BUDGET_ARCHITECTURE.md) is a design checkpoint. No Redis dependency, production accounting module, rate-limit route hook, financial reservation, or usage debit is implemented. The 752-test accepted Stage 3 baseline remains the behavior to preserve.
- Per-key RPM uses the trusted `AuthenticatedTeam.key_id`; per-team INR and optional token limits use `team_id`. The provisional rate choice is a strict rolling 60-second Redis sorted-set admission using server time and one atomic script. Valid authenticated requests consume one RPM after syntax/chaos validation, regardless of later budget or provider failure; provider retries do not. The exact organizer treatment of invalid requests remains unconfirmed.
- Nano-INR as a 64-bit Redis/Lua counter cannot represent the accepted maximum single-attempt cost. Proposed modeled amounts use canonical decimal-string integers at 10^-24 INR precision, with exact Python arithmetic and a versioned Redis compare-and-swap script that never converts money to Lua numbers. The current input/output price scale yields exact modeled cost without rounding. Actual provider invoices and unsupported usage remain separate evidence.
- Proposed accounting retains `Available = Limit - Settled - Held`, permits negative available balance when real validated liability exceeds a hold, and blocks new exposure. `RESERVED`, `IN_FLIGHT`, `SETTLED`, `RELEASED`, and `UNCERTAIN` are proposed idempotent states. A timeout, cancellation, missing usage, or storage ambiguity after possible invocation retains a hold; it cannot be released by TTL. No hard spending guarantee follows from heuristic token estimates or unverified provider output limits.
- The current boolean `authorize(target, sequence)` and best-effort `on_attempt` callback lack financial ownership and failure semantics. Future executor integration needs explicit attempt/reservation IDs, pre-invocation `IN_FLIGHT`, authoritative settlement, and uncertain-liability handling per actual retry/fallback. Redis state loss must fail closed until restored from trusted durable records; local AOF alone is not a production financial ledger.

## Stage 3.9 final chaos engineering review

- Focused pre-correction regressions reproduced three defects: an ordinary evidence-observer exception replaced an earlier normalized provider failure; observer work could expire the deadline and still yield a no-candidate error; and a malformed chaos header name with surrounding whitespace was treated as absent. The observer now logs one fixed event and continues after an ordinary exception, while cancellation still propagates. The executor rechecks its deadline immediately after observation. Header names are case-insensitive only; surrounding whitespace on a chaos header name is rejected rather than normalized.
- Direct `ExecutionStream` construction also reproduced unsafe synthetic metadata when its factory inserted an arbitrary item into the internal evidence list. The public `synthetic_failures` snapshot now validates the one-event bound and exact `ChaosEvidence` type before returning it. `ChaosEvidence` itself still validates a bounded lowercase provider ID and the sole supported fixed outcome. This is a trusted factory boundary; Python private attributes are not an isolation mechanism against malicious in-process code.
- Observer failures are isolated because evidence reporting is secondary to the provider result. Fixed logging omits observer exception text, credentials and raw request data. A synchronous observer that never returns cannot be forcibly stopped by the executor; trusted integration must keep it bounded and nonblocking. The observer is called at most once per injected provider per execution. A provider failure remains the primary error if it preceded a synthetic skip.

## Stage 3.9 request-scoped chaos decisions

- `X-Tomato-Chaos: fail-provider=gemini` is the sole supported directive shape. Parsing inspects raw ASGI header pairs, accepts header-name case differences, rejects duplicate or whitespace-padded chaos names, commas, extra commands, value whitespace, unknown providers, non-ASCII provider IDs and values above 96 bytes, and accepts only registered lowercase provider IDs of at most 64 characters. Errors have fixed messages and never echo the header. No header means no directive.
- `authorize_chaos_header` requires the evaluation flag, an `AuthenticatedTeam` produced by trusted authentication, and membership in the application-owned `EvaluationPolicyStore` populated by organizer provisioning. A client-supplied team ID or `eval_` prefix does not prove authorization. This is a standalone boundary: Stage 3.10 must pass the real authenticated identity and application policy store, map malformed input to HTTP 400, use the existing authentication failure response for missing identity, and deny disabled or non-evaluation teams with a fixed HTTP 403. Evaluation routes and chaos remain disabled by default.
- `ChaosDirective` is immutable and passed only by a trusted caller into `ResilienceExecutor`. A matching provider is skipped once across all its models without adapter I/O, authorization callback, circuit permit, backoff, real provider-failure classification or actual-attempt count. `ChaosEvidence` records a single fixed synthetic-unavailability outcome separately from `AttemptRecord`. Results and streams expose that evidence; an optional trusted request-local observer can receive it even when a later provider error is propagated. A registered provider absent from or unvisited in the authorized ranked plan produces no evidence and changes no candidate. The first real alternative remains sequence one and is neither retry nor fallback from a nonexistent call.
- Candidate preflight, explicit model pinning, request capability checks, ranked order and the overall deadline still apply. A synthetic skip can move to an already authorized alternative even when replay permission is false if no upstream invocation has occurred; after a real attempt, commitment and replay checks remain required. Each real alternative still needs authorization and circuit admission. A pinned explicit target has no substitute. Provider-wide synthetic skipping assumes the provider's models share an unavailability domain; different providers are assumed independent for this test.
- The directive and evidence live only in one execution or stream. The shared registry, ranked plan, request, evaluation policy and breaker state are never mutated. Streaming exposes evidence through its owned iterator and never mixes provider chunks or changes the existing post-yield commitment rule. This is offline executor behavior, not public chat endpoint enforcement or full M2 acceptance. Budget reservation, durable audit emission and distributed chaos controls remain future work.

## Stage 3.8 final resilience executor review

- Deterministic pre-correction regressions reproduced an overall-deadline gap during awaited ranked-plan preflight, stale replay permission during retry waiting and fallback admission, externally mutable direct `ExecutionStream` attempt records, inconsistent direct `ExecutionResult` sequences, impossible retry/fallback flags on a first attempt, and an attempt record when the deadline expired before `adapter.complete()` began. The executor now starts its deadline before preflight, owns stream records, validates attempt/result contracts, and records a non-streaming attempt only after provider invocation begins. The first stream iteration starts its deadline; constructing an unopened stream does not.
- Replay permission may be a strict boolean or a trusted zero-argument callback returning a strict boolean. The executor checks current permission before an additional attempt, after retry waiting, after admission, and when evaluating replay; an ordinary callback error becomes a fixed safe validation error and cancellation propagates. A static boolean cannot reflect later revocation. The executor still trusts the supplied commitment and replay state: future production integration must recheck current response commitment, cancellation, deadline and budget at its own execution boundary.
- Direct `ExecutionResult` requires a contiguous sequence beginning at one and exactly one final success. An `ExecutionStream` creates its own attempt ledger and exposes an immutable tuple snapshot. Concurrent `anext()` or `aclose()` while iteration is active raises the underlying async-generator runtime error; the owner must cancel or finish the active iteration and then close it. Deterministic tests confirm permit release after cancellation and repeated closure. These contracts do not make an abandoned stream self-closing.
- The deadline also covers awaited candidate validation. Authorization expiry starts no provider call, and pre-invocation expiry after circuit admission releases the permit without inventing a provider attempt. Cleanup remains bounded for cooperative dependencies; a dependency that ignores cancellation cannot be forcibly stopped. This standalone implementation does not guarantee a physical provider concurrency cap or production budget accounting.

## Stage 3.8 standalone resilience executor decisions

- `ResilienceExecutor` consumes a trusted `RankedPlan` in its existing order; it does not discover, rerank or authorize new candidates. Preflight checks registered provider/model identity, the plan's allowed-provider restriction and declared request capabilities before provider I/O. A registered explicit model ID is pinned to its exact provider/model; an unknown model ID may use only one trusted default target, matching the existing resolver contract. A trusted caller must build an authorized fallback plan for `model="auto"`; this standalone executor does not infer team policy. Traversal is capped at 256 ranked candidates.
- Immutable `ExecutionPolicy` defaults to the existing `RetryPolicy`, four total provider invocations and a 30-second overall timeout. Supported total attempts are 1-32 and timeout is 0.001-3600 seconds. These operational bounds are provisional. Circuit denials and authorization denials are not provider invocations. Each actual retry or fallback consumes both its local and overall capacity. Attempts are sequential; no hedging occurs.
- Each candidate is retried before a different provider is considered. Only normalized transient provider failures can replay, and Stage 3.5 decision plus explicit replay permission and current downstream commitment govern that choice. Stage 3.6 schedules an injected full-jitter delay; after waiting, commitment, authorization, deadline and circuit admission are checked again. A declined same-target retry may fall back to another registered provider. Another model on the failed provider is skipped because the provider's credential/quota scope is shared; this prevents bypassing its Retry-After minimum. Authentication, invalid-request, capability and protocol errors terminate rather than silently fall back. Circuit-blocked candidates are skipped before invocation.
- An injected monotonic float clock sets an overall deadline. The default timeout runner uses Python 3.11 `asyncio.wait_for` around ranked-plan preflight, authorization, circuit admission, provider execution and retry waiting, so a cooperative provider call cannot run indefinitely under the configured deadline. Deadline expiration is a fixed executor error, separate from normalized provider timeouts. A clock that is invalid, backwards or too large to represent a later deadline is rejected. A future executor integration must account for noncooperative cancellation limitations.
- Every provider invocation first passes an explicit trusted async authorization callback. This is a decision boundary, not a budget reservation. Stage 4 must replace or extend it with durable reservation, actual-usage reconciliation and handling for ambiguous timeouts that may have incurred provider charges. A denied decision starts no provider I/O and retains no permit.
- One circuit permit is acquired per invocation, held across provider work and retired as success, classified failure or abandonment. Cleanup uses a bounded, cancellation-aware join for cooperative operations. Cleanup errors use fixed log events and do not replace an original provider failure or cancellation. A reproduced streaming-cleanup regression showed cancellation during upstream closure was suppressed; closure now propagates it after permit finalization. The breaker cap counts tracked permits, not all physical provider calls invalidated by earlier generations.
- Streaming remains a standalone caller-owned iterator. Before the first chunk is handed to its caller, classified transient prefetch failures may retry or fall back when replay is authorized and downstream remains uncommitted. After that first yield, no transparent provider switch occurs. The permit remains active through stream termination or closure, and an early close abandons it. Chunks from different attempts are never combined. Production ASGI commitment handling remains unchanged and must be integrated separately.
- `ExecutionResult` and `ExecutionStream.attempts` expose bounded immutable attempt records separately from the OpenAI response/chunks. Records use safe fixed outcomes and omit prompt, credentials, bodies, tool arguments and exception messages. No actual usage or cost is fabricated. Regressions reproduced fallback after downstream commitment changed during retry waiting, a return to an earlier failed provider after an interleaved candidate, rejection of a trusted single default for an unknown model ID, and replay after commitment changed during fallback authorization. The loop rechecks commitment before and after admission, retires a permit if commitment changed, tracks all failed provider IDs, and preserves the resolver's unknown-model default semantics. A stale permit result cannot turn a successful provider response into a provider failure.

## Stage 3.7 final circuit breaker review decisions

- Pre-correction regressions reproduced four Stage 3.7 defects: CLOSED and HALF_OPEN admissions read a clock they did not need; exceptions from the injected clock exposed their raw messages; direct snapshots accepted impossible OPEN/HALF_OPEN combinations; and `repr()` of a permit or snapshot with an extremely large valid built-in counter raised an integer-conversion error. Minimal corrections read the clock only for OPEN admission and cooldown creation, convert ordinary clock callback exceptions to a fixed safe `ValueError` while preserving cancellation, reject impossible snapshot combinations, and omit unbounded identity/count fields from diagnostic representations.
- Clock validation or a non-advancing cooldown fails before changing circuit state, generation, failure counter or live permits. This holds for initial opening and qualifying, neutral and abandoned recovery probes. A clock that moves backwards is rejected when time is next required; operations that need no time do not read it. The injected callback is trusted to provide a monotonic sequence of finite built-in floats.
- Permit capacity bounds currently tracked, valid permits per provider. Opening or recovery invalidates earlier generations and releases their tracked capacity even if those provider operations are still physically running. It is therefore not a bound on all physical in-flight provider requests. A future executor must separately own cancellation-safe finalization and any actual network concurrency limit.
- Deterministic tests confirm one half-open probe under concurrent admission, at most one accepted terminal outcome under concurrent success/abandon, stale-probe fencing across recovery cycles, independent provider capacities, and no stale permit accumulation across repeated cycles. No existing provider, chat, streaming, retry or backoff implementation changed.

## Stage 3.7 standalone concurrent circuit breaker decisions

- `InMemoryCircuitBreaker` snapshots at most 128 trusted `ProviderRegistry` names at construction; later registrations require a new breaker. Each provider has independent CLOSED, OPEN and HALF_OPEN state. Provider-wide state assumes its models share one credential and quota scope; credential-specific and model-specific health remain unresolved. One `asyncio.Lock` protects all state transitions and permit bookkeeping, with no provider operation or wait under that lock.
- A deterministic clock-resolution regression reproduced an immediate-expiry OPEN state when a very large finite clock value made `now + positive_cooldown` round back to `now`. Opening now fails before state or permit mutation if its deadline is nonfinite or not strictly later than the observed time. The injected clock must therefore have enough floating-point resolution for the configured cooldown.
- Immutable `CircuitBreakerPolicy` defaults to five consecutive qualifying CLOSED failures, a 30-second cooldown and 1024 live permits per provider. Supported bounds are threshold 1-100, cooldown 0.001-3600 seconds and capacity 1-10000. These are operational memory and arithmetic limits, not benchmarked production settings. The injected clock must return finite built-in floats that do not go backwards between observed calls; production defaults to `time.monotonic`. At the exact cooldown deadline, one atomic admission changes OPEN to HALF_OPEN and issues the sole probe. A snapshot cannot trigger this transition or authorize execution.
- Only normalized rate-limit, timeout, connection and server categories affect breaker health. Authentication, invalid-request, capability, protocol and base or unknown categories are neutral. Cancellation and synthetic chaos must be abandoned or otherwise reported as neutral by a future executor, never reclassified as provider health failure. Health classification is deliberately separate from replay eligibility and does not parse HTTP or schedule retries.
- Every admitted attempt receives an immutable permit with provider, generation, unique attempt ID and probe flag. Outcome methods accept only the exact issued object identity; forged, copied, duplicate and stale permits return false without mutation. Completed and abandoned permits are removed. OPEN and recovery transitions increment generation and invalidate outstanding prior-generation permits, freeing their capacity. The per-provider live-permit cap rejects extra CLOSED admissions with a fixed safe reason.
- CLOSED counts qualifying failures by accepted completion order; a success resets the count and neutral or abandoned outcomes leave it unchanged. Threshold failure opens the circuit. A valid HALF_OPEN success closes and resets it. A qualifying failed probe, neutral probe or abandoned probe reopens with a fresh cooldown; neutral and abandonment do not add a provider failure. The historical CLOSED failure count remains at threshold while OPEN. Cancellation while awaiting the lock propagates. The future executor must finalize or abandon every permit during cleanup and cancellation; this standalone breaker cannot observe provider cancellation itself.
- This state is local to one process and disappears on restart. Multi-process deployment will require a Redis-backed atomic state machine or equivalent with generation fencing and bounded lease semantics. No production chat integration, retry execution, fallback, chaos injection, sleep, or provider call occurs in this stage.

## Stage 3.6 standalone backoff and scheduling decisions

- Final review reproduced an `OverflowError` when provider-error or classification validation passed a very large finite built-in integer Retry-After to `math.isfinite()`. Both boundaries now require built-in `int` or `float`, check finiteness only for floats, and reject subclasses before diagnostic representation. This retains exact integer provider minima and the Stage 3.5 subclass safety rule. Focused regressions failed before the correction and pass afterward; no provider execution, HTTP normalization, or streaming code changed.
- Immutable `RetryPolicy` defaults to three total attempts, including the original, 0.5-second base delay and 4-second local backoff cap. Operational bounds are 1-32 total attempts, 0.001-60 seconds for the positive base and a maximum local cap of 3600 seconds that must be at least the base. These bounds limit work and delay configuration while allowing millisecond-scale starts and up to one hour of local exponential backoff. One total attempt disables retry scheduling.
- `calculate_backoff_delay(policy, *, retry_number, jitter_sample)` uses `min(max_backoff, base * 2 ** (retry_number - 1)) * sample`, with retry number one immediately after the original attempt. The caller supplies a finite built-in sample in the inclusive zero-to-one range; no global random state is read. At most 32 doublings are computed. Given the minimum base and maximum local cap, this already exceeds the largest possible cap, so even an extreme retry number saturates without constructing an unbounded exponent.
- `schedule_retry()` consumes the existing classification and replay decision. After strict input validation, rejection precedence is non-retryable classification, replay-ineligible decision, exhausted attempts, zero remaining time, then an effective delay that equals or exceeds remaining time. The effective delay is the greater of full jitter and an existing provider Retry-After minimum. The local cap applies only to exponential backoff; provider Retry-After is neither capped nor shortened to fit a deadline. Remaining time is supplied explicitly; a future executor must derive it from an overall monotonic deadline.
- A positive immutable `RetrySchedule` means eligible for later execution checks, not authority to call a provider. The scheduler trusts its supplied replay-state decision and cannot independently observe downstream response commitment. It does not promise the next attempt can finish before the deadline. An executor must recheck the current replay state, deadline, cancellation and budget after waiting and before sending. This stage adds no clock read, sleep, network call, retry loop, circuit breaker, fallback, budget reservation or production routing integration. A repeated attempt can duplicate provider usage and cost.

## Stage 3.5 provider failure and replay decisions

- Final review reproduced a diagnostic leak in `RetryClassification`: a `float` or `int` subclass with a custom representation could pass Retry-After validation and place a synthetic sensitive marker in the immutable contract's `repr`, both through direct construction and a normalized provider error. The minimal correction accepts only built-in numeric types at this contract boundary; it does not change provider error construction or HTTP Retry-After parsing. Focused tests failed before the correction and now pass. Instance-mutated retryability, code, message and provider metadata cannot change classification; unknown subclasses, including subclasses of retryable errors, fail closed.
- The complete three-input replay truth table confirms that only a potentially retryable failure with no committed response and explicit replay permission is eligible for later checks. `classify_failure()` rejects asyncio and AnyIO cancellation. A future executor must conservatively treat the response as committed no later than attempting downstream `http.response.start`, including ambiguous send failures; internal prefetch of a provider chunk is not commitment. The standalone classifier does not observe ASGI sends or authorize another provider attempt.
- Existing provider classification, HTTP status mapping, Retry-After parsing and streaming cancellation behavior were inspected without reproducing a defect; those production files were not changed. Thirty-three new offline tests cover every normalized error category, metadata validation and preservation, replay gates, cancellation rejection, safe immutable contracts and an unknown provider subtype that fails closed. The full existing gateway and ranking suite remains passing.
- Standalone `classify_failure()` recognizes the nine existing normalized `ProviderError` classes by exact type. Its safe category is the provider error's fixed code; retryability comes from the existing class attribute. Rate-limit, timeout, connection and server failures are potentially retryable. Base, authentication, invalid-request, capability and protocol failures are not. Unknown provider subclasses fail closed to a non-retryable base category; other exceptions, including cancellation, are rejected rather than normalized. No exception message, request body, credential or raw provider response is retained.
- Immutable `RetryClassification` preserves validated `retry_after_seconds`, including zero and missing values, without inventing or capping a delay. The transport remains responsible for parsing the HTTP header. Existing transport mappings remain: 429 rate limit, 401/403 authentication, 5xx server, other 4xx invalid request and other unexpected non-200 statuses protocol. Existing gateway mappings remain: capability 400, rate limit 429, timeout 504 and other provider errors 502. The gateway emits a rounded `Retry-After` header only for a rate-limit delay from zero through 3600 seconds; the classification keeps the original validated metadata.
- `evaluate_retry()` separately requires a potentially retryable classification, no committed gateway response and explicit replay permission. Its `eligible` flag means only eligible for later policy checks, not permission to execute. Receiving a provider chunk during prefetch does not itself commit the gateway response. Once the gateway has sent response start, transparent retry or fallback is blocked. Cancellation and disconnection remain outside provider failure classification. A timeout does not prove the provider did not process or bill the request; another attempt can duplicate usage and cost. At Stage 3.5, attempt limits, overall deadlines, backoff, budget reservations, scheduling, circuit breakers and fallback remained future work.

## Stage 3.4 deterministic quality routing decisions

- Final review reproduced no defect in the implemented `rank_quality()`. Before implementation, an isolated Decimal probe showed that unary negation can round a high-precision score under a restrictive caller context. Production ranking already uses context-independent `copy_negate()`; a new regression also passes with caller rounding, exponent limits, and `Inexact`, `Rounded`, and `Overflow` traps. This probe is evidence for the design choice, not a production defect. Quality scores are configured evaluation metadata, not guarantees of response correctness.
- Existing regressions confirm quality-zero and 100 bounds, missing-score exclusion, strategy validation, immutable candidate identity and discovery order, and different selections for cheapest, fastest, and quality over the same synthetic profiles. Missing pricing remains `None`, zero pricing yields zero, and invalid supplied pricing on a scored candidate fails the whole plan. An unscored candidate is skipped before cost calculation. No provider call or production chat integration occurs.
- `rank_quality(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan` consumes the existing eligible lexical discovery plan and requires a `quality` policy. It excludes missing quality, accepts exact Decimal scores from 0 through 100, sorts highest score first and breaks equal scores by ascending provider/model identifier. `Decimal.copy_negate()` produces a descending sort key without caller-context rounding; unary Decimal negation would round high-precision values. The original candidate objects and discovery order remain intact.
- `RankedCandidate.score` is strategy-specific: estimated INR cost ascending for cheapest, estimated latency milliseconds ascending for fastest, and quality from 0 through 100 descending for quality. Quality ranking reuses `estimate_cost_inr()` only for optional cost metadata. Missing pricing yields `None` without excluding a scored candidate; zero pricing remains valid. Unsupported supplied pricing for a quality-rankable candidate raises and prevents the entire ranked plan from returning. Cost and latency never break quality ties.
- Quality metrics require provenance, but comparable scores also require consistent evaluation methodology, datasets, workload assumptions, and scoring definitions. Synthetic test scores are not Gemini or Groq benchmarks. Static metadata cannot guarantee superior responses. Evaluation-framework integration, live measurements, adaptive routing, budget enforcement, and production chat wiring remain future work.

## Stage 3.3 deterministic fastest routing decisions

- Final review found no fastest-ranking source defect. Focused regressions confirm that sub-precision Decimal latency differences survive a restrictive caller context and that equal-latency models from one provider retain lexical model order. When a latency-eligible candidate has unsupported supplied pricing, `estimate_cost_inr()` raises before a `RankedPlan` is returned, even if another candidate is valid. This is deliberate fail-closed configuration behavior; the error is not converted into a partial plan. Static estimates cannot guarantee the fastest observed response.
- `rank_fastest(plan, estimate)` consumes only a Stage 3.1 eligible discovery plan and the existing token estimate. It requires the `fastest` strategy, excludes candidates with unknown latency, preserves Decimal zero, and sorts ascending estimated milliseconds with lexical provider/model ties. A valid empty fastest plan yields an empty ranked tuple; a missing policy is rejected, as in cheapest ranking. It retains each original candidate and the lexical discovery plan.
- `RankedCandidate.score` is strategy-specific: estimated INR cost for cheapest and estimated latency in milliseconds for fastest. Fastest ranking optionally populates `estimated_cost_inr` using the existing exact calculator. Missing either price leaves this field `None` without excluding the latency-ranked candidate. Unsupported supplied prices raise the existing ranking validation error; no configuration or arithmetic failure is silently ignored. Cost never breaks latency ties.
- Latency metrics require nonblank provenance, but provenance alone does not prove that measurements are comparable. Fastest selection assumes matching measurement definitions and workload conditions across candidate profiles. The stored latency is an estimate, not observed runtime latency. No live Gemini or Groq measurements, adaptive updates, observability pipeline, budget enforcement, or production chat integration were added.

## Stage 3.2 request-aware cheapest routing decisions

- Final review reproduced caller-context-dependent overflow for a valid maximum-bound cost. `estimate_cost_inr()` now uses a fresh 64-digit, round-half-even Decimal context with exponent limits -100 to 100 and traps `Inexact`; zero-price exponents are normalized before arithmetic. The general `ModelProfile` contract permits finite nonnegative Decimal metadata; the tighter magnitude and nonzero scale bounds apply when ranking.
- Final regressions confirm ranked candidates match discovery candidates including metadata, duplicate targets and invalid scores fail, caller-owned candidate lists cannot mutate plans, and cheapest scores equal estimated costs. Model-facing tool choice and aliased JSON Schema data affect the input heuristic. The heuristic is not an exact tokenizer or guaranteed conservative context-window bound; output limits are estimation inputs, not proof of provider enforcement or actual generation length.

- A standalone immutable `TokenEstimate` distinguishes input heuristic from output token limit. The estimator serializes model-facing messages, tool definitions/calls/results and response-format data as canonical UTF-8 JSON, counts ceil(bytes/4), and adds four tokens per message plus two per request. It excludes transport flags, credentials and sampling controls. Explicit `max_tokens` or `max_completion_tokens` wins over a configurable default of 256. Counts are bounded at one billion; the result is not exact tokenizer output or predicted actual usage.
- Cheapest ranking consumes Stage 3.1's lexical eligible plan without mutating it. It excludes candidates missing either price, accepts legitimate Decimal zero, computes exact INR estimated cost with a 64-digit context and inexact trap, and sorts by cost with provider/model lexical ties. Supported prices are zero through INR one billion per million tokens with no more than 18 fractional digits for nonzero prices; unsupported bounds raise rather than silently round. `RankedPlan` stores a separate immutable policy-ordered candidate tuple and retains the discovery plan.
- No real Gemini or Groq pricing was introduced; tests use synthetic Decimal metadata. Cheapest ranking remains offline and disconnected from production `ChatService` and `ModelResolver`. At Stage 3.2, fastest and quality ranking, fallback execution, health tracking, and Stage 4 accounting from actual provider usage remained separate work.

## Stage 3.1 final routing contract review

- No provider restriction defect was reproduced. `allowed_providers=None` means all registered providers remain eligible for capability checks; an explicit empty collection means none. Unknown but syntactically valid provider names remain in a trusted policy but match no registry entry and cannot add candidates. A missing team policy also yields an empty plan, with `policy=None` to distinguish it from an explicit empty restriction.
- No cross-model metadata defect was reproduced. `CandidateDiscovery` validates profile-map keys against their `ModelProfile.target` and the registry, snapshots the map, and looks up exact `ResolvedTarget` values. A streamed request with two models retained only the streaming model's price and capabilities. `RoutingPlan` rejects duplicate targets and out-of-order candidate tuples. Standalone `ModelProfile` and `RoutingCandidate` values do not have a registry reference; registration is guaranteed only for candidates emitted by `CandidateDiscovery`.
- Frozen contracts and tuple/frozenset snapshots prevented caller-owned policy/profile collections from changing stored plans or repository records. Added regressions reject boolean monetary, latency, and quality inputs, invalid or absent metric provenance, negative/nonfinite values, and quality outside the inclusive 0–100 range. Decimal zero remains distinct from missing metadata.
- Candidate discovery still excludes a `ProviderCapabilityError` for one model without discarding other eligible models. A synthetic unexpected `RuntimeError` from capability validation propagates instead of being treated as an ordinary mismatch. Existing offline adapters record zero complete/stream calls. No production routing source change was needed; ranking and execution remain disconnected from chat.

## Stage 3.1 routing foundation decisions

- Routing contracts live in a separate package and are not connected to the production `ChatService` or `ModelResolver`. The chat path still resolves one static target and calls one adapter. This preserves explicit-model and unknown-model behavior while later routing work is developed.
- `RoutingPolicy` accepts only `cheapest`, `fastest`, or `quality` and snapshots an optional trusted allowed-provider set. The in-memory repository validates team IDs, serializes access with an async lock, and returns `None` for a missing policy. No public management route, durable store, cross-process policy propagation, or policy enforcement on chat requests exists yet.
- `ModelProfile` reuses `ResolvedTarget`. Monetary fields are exact Decimal INR per million input or output tokens; latency is an estimated Decimal millisecond value; quality is Decimal on an inclusive 0–100 scale. Metrics must be finite and non-negative, and quality cannot exceed 100. Missing metadata is `None`, distinct from zero. A metric requires nonblank provenance. No actual Gemini/Groq pricing, latency or quality values are supplied.
- `CandidateDiscovery` reads only the registered provider/model map and trusted team policy. It calls the existing capability validator for each model, excludes unsupported models individually, and applies the policy's optional provider restriction. Missing policy or no eligible candidate yields an empty immutable plan. Candidate order is lexical by provider and model; it does not implement cheapest, fastest or quality ranking. No provider network call, health tracking, retry, circuit breaker, fallback or chaos injection occurs. Future health filtering can enter after capability validation and before candidates are appended.

## Stage 2.1 wire-schema decisions

- The schema layer supports a focused OpenAI Chat Completions text subset: system/user/assistant/tool messages, function tools and tool choice, token limits, sampling controls, JSON response modes, non-streaming completions, streaming chunks, usage, and an error envelope. It does not claim full OpenAI API compatibility.
- Unsupported request and response fields are rejected (`extra="forbid"`). Multimodal content, legacy `function_call`, log probabilities, audio, images, and other unspecified options are outside this stage. New fields require deliberate schema and test updates.
- Message roles have specific allowed fields. Assistant `content: null` is valid only with tool calls. Tool messages require textual content and `tool_call_id`. Tool-call arguments remain strings and may contain incomplete or malformed JSON for later handling.
- Missing usage is represented by `None`, distinct from an explicitly reported zero count. The schemas never synthesize usage or costs.
- Streaming deltas allow partial tool names and argument fragments. `[DONE]` is an SSE transport marker, not a chunk model. This stage defines no SSE endpoint or transport.
- Schema validation checks shape and basic constraints. Future routing/provider adapters decide whether a selected model can perform requested tools, streaming, or structured output. Unknown model names remain valid at this layer.
- `JSONSchemaDefinition.schema_` uses the wire alias `schema` to avoid shadowing Pydantic's `schema` attribute. Serialize API payloads with `model_dump(mode="json", by_alias=True)` or `model_dump_json(by_alias=True)` so nested output keeps the OpenAI-compatible field name. Validate incoming payloads using `schema`.

## Stage 2.2 provider adapter decisions

- The ABC separates provider-specific HTTP and response normalization from future routing, policy, and team authorization. Callers use `await adapter.complete(request, model=concrete_model)` or `async for chunk in adapter.stream(request, model=concrete_model)`. The routed model is passed separately; adapters must not mutate the incoming request.
- Capability declarations are immutable per concrete model and cover text, streaming, function tools, streamed tools, JSON object output, JSON Schema output, token usage reporting, and streaming usage reporting. The adapter helper rejects requested features that are not declared. Declarations require live verification and do not promise usage in every response.
- Future concrete adapters should receive a reusable injected HTTPX `AsyncClient`; the service that owns it closes it at shutdown. Creating a client for each request would add unnecessary connection overhead. Provider adapters receive provider credentials through their own configuration, never team credentials.
- Normalized exceptions use fixed safe messages, stable codes, optional HTTP status and retry-after metadata, and retryability classification. Concrete adapters must not attach raw provider responses, request content, headers, or credentials. Retryable describes a failure type; a future policy must separately decide whether a particular request can be replayed.
- Each `ProviderRegistry` instance owns its own provider dictionary. Registration rejects duplicates and invalid names; lookup does not select a provider or make network requests. Names are lowercase identifiers suitable for later provider discovery and chaos identifiers.

## Stage 2.3 Gemini adapter decisions

- Use Google's documented OpenAI-compatible chat-completions URL to reuse the Stage 2.1 transport schemas. This is an integration choice, not a verified claim about a selected Gemini model. No provider-specific parameter translation is currently applied.
- The application injects and owns a reusable HTTPX `AsyncClient`. The adapter builds a direct request with only provider authorization, JSON headers, and finite timeout extensions, then sends it with client-default authentication disabled and redirects disabled. It never closes the shared client.
- Model identifiers and eight capability flags are supplied explicitly at construction. The adapter validates requested features before network I/O and passes the concrete model separately from the immutable request.
- Provider-only response fields are discarded through controlled normalization before strict public-schema validation. Required fields and actual reported usage are preserved; missing usage stays missing, and no counts or costs are fabricated.
- Streaming parses SSE data events incrementally, including multiline data and fragmented delivery. It requires a finish reason and `[DONE]` marker before treating the stream as complete. The HTTP response is closed on completion, failure, cancellation, and generator closure. Actual Gemini termination behavior still needs live confirmation.
- HTTP status, timeout, connection, and malformed-response failures map to fixed-message `ProviderError` subclasses. Valid `Retry-After` values are retained for rate limits. The adapter does not retry or replay streams.

## Stage 2.4 shared transport and Groq decisions

- Gemini and Groq use the same OpenAI-compatible wire subset, so one `ProviderTransport` owns alias-aware request construction, direct HTTPX requests, controlled completion/chunk normalization, safe error classification, `Retry-After` parsing, and incremental SSE parsing. This removes duplicated transport logic without adding another adapter inheritance layer.
- Each adapter retains its provider name, documented endpoint, protected credential, and explicit model capability map. Declared capabilities are configuration, not proof of live support. The two adapters may receive the same application-owned HTTP client while sending only their own provider credential.
- The request schema does not expose `n`; streaming therefore supports exactly one choice at index 0. A usage-only chunk may follow the finished choice, but any later choice is a protocol error. Completion requires both a finish reason and `[DONE]`; live termination behavior remains unverified for both providers.
- The SSE parser counts bytes before appending to an event and rejects events above 64 KiB, including oversized individual lines and unterminated events. The response closes on normal completion, protocol failure, cancellation, and explicit generator closure.
- Adapter stream methods explicitly close the delegated transport async generator with `contextlib.aclosing`. A retained-inner-generator regression test demonstrated that closing the outer adapter generator after one chunk did not otherwise close the HTTP response immediately. The application still owns and closes the shared HTTP client.
- HTTPX connect/read/write/pool timeouts are finite per-operation limits. They do not bound the entire completion; Stage 3 owns end-to-end deadline policy. No retries, fallback, provider-specific parameter translations, or routing were added. Groq's documented handling of `temperature=0` is left to the provider; the adapter preserves the explicit request value.

## Stage 2.5 team authentication decisions

- Team API keys use `tomato_` plus `secrets.token_urlsafe(32)`, providing 32 bytes of cryptographically strong randomness. Credentials contain no team name or sequential identifier. Plaintext is held only in a transient, repr-safe issuance object and can be revealed through an explicit delivery method. No public issuance or revocation endpoint exists yet.
- Persist only HMAC-SHA256 digests and metadata. `API_KEY_PEPPER` is a protected server-side secret and must have at least 32 bytes of material before an auth service can start. Production pepper material must come from a cryptographically secure random source. The gateway bootstrap does not synthesize a pepper. Pepper rotation, key migration, and recovery procedures remain future operational work. HMAC hashing is one-way, not encryption.
- The async repository separates authentication logic from storage. Its in-memory implementation uses an instance-owned lock and unique indexes for local tests; production requires PostgreSQL uniqueness, foreign keys, and transactions. Digest-index lookup is not constant-time, while direct digest equality uses `hmac.compare_digest`.
- Issuance is internal and bounded on duplicate digest/key-ID collisions. Revocation is idempotent and retains its first timestamp; a disabled team blocks all keys. No authentication result is cached, so subsequent checks read current repository state. Multi-process revocation consistency remains a production persistence concern.
- The FastAPI dependency accepts exactly one Bearer header and returns identity only from stored team records. Invalid, missing, unknown, revoked, and disabled-team keys all map to the same 401 envelope. Configuration or storage unavailability maps to 503. A custom handler emits the top-level OpenAI-style `error` object rather than FastAPI's default `detail` wrapper. No provider credential or caller-supplied team ID is an authentication fallback.
- Stage 2.6 attaches this dependency to the chat route; Stage 2.9 will handle environment-gated organizer evaluation key issuance. Stage 2.5 added neither route.

## Stage 2.6 chat endpoint decisions

- `POST /v1/chat/completions` is an authenticated, non-streaming subset of the OpenAI Chat Completions contract. `stream=true` produces a safe 400 error before any provider call; gateway SSE delivery belongs to Stage 2.7. Existing adapter streaming remains available internally.
- `ModelResolver` builds a static, unambiguous map from registered concrete model IDs and a trusted per-team default map. Explicit registered IDs select their provider. `auto` and unknown IDs use the authenticated team's configured default. Missing defaults fail with 503; ambiguous or invalid configured targets fail at startup. No request field can choose a different team.
- `ChatService` validates declared model capabilities, then makes one adapter call. It forwards the validated request and concrete model, not the team identity or Tomato credential. Tool declarations and returned tool calls are transported but never executed by the gateway. Provider-reported usage and finish reasons are preserved; missing usage is not invented.
- Lifespan owns one reusable HTTPX client with finite connect, read, write, and pool timeouts and disabled redirects. It closes an owned client even if startup fails, but leaves an injected client open. Provider adapters are registered only when the matching key, model, and explicit capability declaration exist. Capability declarations are provisional and require live verification; the default app does not invent them.
- Authentication uses the existing in-memory repository only for local development and tests. Without a valid pepper or available auth service, the protected route returns 503. Production requires durable PostgreSQL authentication records, transactional issuance and revocation, and a pepper lifecycle. Bootstrap health remains independent of these dependencies.
- Invalid schema, unsupported capabilities, and unimplemented streaming map to 400; provider rate limits to 429 with bounded `Retry-After`; timeout to 504; provider connection, server, authentication, protocol, and unclassified request rejection to 502; unavailable configuration to 503; unexpected failure to generic 500. A provider 4xx is not assumed caller-correctable. Team authentication 401 retains `WWW-Authenticate: Bearer`.
- Intelligent routing, allowed-provider policy, selection by cost/latency/quality, retries, fallback, budgets, rate limits, cache, guardrails, organizer evaluation routes, and live provider compatibility remain future work.

## Stage 2.6 final documentation and error logging review

- The accepted README was valid UTF-8 with a BOM and no null bytes. Its parent revision contained 22 null bytes, causing Git to classify that historical change as binary. The BOM was removed without changing documentation text; Git now reports a text diff for the current file.
- Starlette's `ServerErrorMiddleware` sends the configured sanitized HTTP 500 response and then re-raises the original exception. Uvicorn's HTTP cycle logs that exception with traceback details. A synthetic marker test reproduced the distinction: the response was safe, but the server traceback contained the marker.
- `GatewayApplication` catches unexpected HTTP exceptions at the outer ASGI boundary after Starlette's response, records only a fixed `internal_error` event, and sends the same safe 500 envelope if no response has started. It does not attach the exception, traceback, path, headers, credentials, request body, or provider response to that log event. Non-HTTP failures and `asyncio.CancelledError` still propagate. Uvicorn error logging remains enabled for other ASGI failures. This focused test does not establish comprehensive sanitization for all future logging paths.

## Stage 2.7 SSE endpoint decisions

- `ChatService.stream` uses the existing resolver and model-specific capability check, then delegates to exactly one adapter stream with explicit close handling. It does not mutate the request, send team metadata, execute tools, retry, or select a fallback.
- The gateway prefetches and revalidates the first normalized chunk before committing HTTP headers. An empty or invalid first chunk is a provider protocol failure. Initial provider errors retain the existing HTTP mapping. The response object owns the prefetched iterator, and the outer gateway ASGI boundary closes it even if the response body never starts.
- SSE serialization uses the existing Pydantic chunk schema and external aliases. Each chunk is one UTF-8 `data: {JSON}\n\n` event. Missing usage remains absent; usage-only chunks require real usage; explicit nulls and partial tool-call arguments are retained. `[DONE]` is emitted once only after a finish reason and successful upstream completion; a truncated or extra-choice stream becomes a safe error event.
- After HTTP 200 has started, an upstream exception produces a gateway-specific sanitized `event: error` with a top-level `error` envelope if the connection is writable. No second response start or `[DONE]` follows. Supported-client handling of this convention remains unverified.
- Direct ASGI tests cover incremental send, receive-side disconnection, send failure, cancellation, and upstream closure. An abandoned-stream cleanup failure is logged with a fixed event rather than an exception traceback. The shared HTTP client remains available. No unbounded queue or detached consumer task is used. Live provider streaming, deployment proxy buffering/compression, overall deadlines, and production concurrency limits remain unverified.

## Stage 2.7 final stream lifecycle review

- Reproduced an interrupted cleanup: the former `OwnedStreamingResponse.aclose` marked closure complete before its awaited upstream close finished. Both direct asyncio cancellation and an AnyIO cancel scope left cleanup incomplete. The response now shares one cleanup task across callers, distinguishes task creation from completion, shields that task from caller cancellation, and joins it before propagating cancellation. A five-second bound cancels and joins cooperative cleanup. A close task that ignores cancellation cannot be forcibly terminated by asyncio; this remains an explicit limitation rather than a claim of unconditional cleanup.
- Reproduced error masking when prefetch validation failed and subsequent close raised. Prefetch, service delegation, response body, and ASGI response paths now preserve the original provider failure or cancellation while recording fixed, sanitized cleanup diagnostics. A close failure before successful `[DONE]` produces a safe terminal error event.
- Reproduced a client disconnect during first-chunk prefetch: Starlette's streaming disconnect listener starts only after the route returns its response. A single request-scoped watcher consumes `http.disconnect` only after FastAPI has parsed the request body and only until prefetch finishes. It cancels the request task and is canceled and joined before Starlette's response listener starts. No detached provider task is created. Direct ASGI tests show upstream closure and no response start for this case.

## Stage 2.10 final integration review

- Focused regressions reproduced two environment-configuration gaps. Blank/whitespace and reserved `auto` model IDs with otherwise complete declarations could abort lifespan startup; an unregistered evaluation default remained in application state until a provisioning request failed. Environment-derived invalid model IDs now leave that provider unregistered with a fixed diagnostic, preserving bootstrap. Whitespace-only provider credentials do not register adapters. An evaluation default is retained only if its provider and model are actually in the registry; invalid targets leave provisioning unavailable without exposing configuration values. Trusted injected invalid configuration retains its explicit startup validation behavior.
- Complete capability JSON requires exactly the eight known keys and actual boolean values. Missing, malformed, incomplete, extra-key and numeric-boolean cases are checked with deterministic tests and fail closed. A synthetic marker in malformed JSON does not appear in startup logs. Operator declarations remain provisional; the gateway cannot infer whether a real account/model actually supports them without separately authorized live evidence.
- The earlier 4096-byte HTTPX request-size removal still delivers the first small SSE event before later upstream bytes arrive. Existing tests enforce the 64 KiB bound, including an oversized event supplied in one chunk, fragmented and multiline events, cancellation, and response closure. A new test splits a multibyte UTF-8 code point across chunks for both adapters. The loopback test now waits on a Uvicorn startup event and a controlled upstream release event, with bounded waits and joined shutdown; no sleep is used to establish incremental delivery.
- The M1 matrix continues to separate implemented behavior, mock integration, loopback HTTP with a mock provider, and live provider evidence. All 12 dry-run smoke checks were `SKIPPED`; live Gemini/Groq and production deployment remain unverified. Full M1 acceptance is pending.

## Stage 2.10 core gateway integration decisions

- The default `services.gateway.main:app` entry point previously could not register any provider using environment settings alone: `create_app` required a Python-injected capability map. Evaluation provisioning likewise required a Python-injected default target. Stage 2.10 accepts a complete eight-boolean capability JSON declaration for each configured provider model and an environment-configured evaluation default provider/model. Missing or malformed declarations leave providers unregistered and provisioning unavailable; no capability is inferred or called live. Explicit `create_app` injection remains available for trusted deployment composition and tests.
- A controlled loopback Uvicorn test found that `response.aiter_bytes(chunk_size=4096)` buffered the first small upstream SSE event until more bytes arrived. This blocked gateway prefetch and delayed HTTP headers. The shared transport now consumes HTTPX's naturally arriving byte chunks; the existing 64 KiB per-event bound remains. The test observes the first event before releasing the second and confirms successful `[DONE]` termination and owned-client shutdown.
- The complete mock workflow exercises configured Gemini and Groq adapters, evaluation discovery and provisioning, authenticated `auto` and explicit model selection, JSON and SSE responses, two-turn tool transport, independent credentials, invalid input, unsupported capability rejection, sanitized provider rate-limit errors, and disabled hooks. This is deterministic mock evidence only. Live account/model compatibility, quotas, price, usage, structured output, proxy behavior, and production deployment remain unverified; no live calls were authorized or made.
- `scripts.provider_smoke` remains an explicit `--execute` utility with separate per-provider/model outcomes for chat, streaming, tool calls, streamed arguments, token usage, and JSON output. It uses finite timeouts, no retries, and fixed diagnostics; valid JSON shape alone stays `UNVERIFIED` for schema enforcement. Stage 3 routing, retries, fallback, policy enforcement, and chaos injection are deferred.

## Stage 2.9 organizer evaluation hook decisions

- `ENABLE_EVAL_HOOKS` defaults to false and controls route registration at application creation. Disabled evaluation routes return 404 and are absent from OpenAPI. Normal chat authentication and bootstrap health behavior are unchanged. No evaluation route is automatically enabled in production.
- The retained organizer brief specifies the two paths, three optional policy fields, an `api_key` response field, configured provider names, environment gating, and a chaos header. It does not specify exact defaults, limits, status codes, response envelopes, or an additional provisioning authentication requirement. The Stage 2.9 choices are proposed assumptions pending organizer confirmation.
- Provisioning accepts strict bounded input: 1–10,000 rpm with default 60; INR 0–1,000,000 in exact paise with default INR 1,000; up to 32 nonblank blocked topics of at most 100 characters, default empty. Explicit zero budget is retained. These values are stored as immutable per-team policy records but are not enforced by chat requests.
- A successful request creates a random `eval_` team ID, stores its policy, registers a trusted configured provider/model default for that team, and issues an independent credential through the existing HMAC-based AuthService. The plaintext key appears only in the HTTP 200 `{"api_key":"..."}` delivery response with `Cache-Control: no-store`; the repository stores its digest. Provisioning cannot select an arbitrary client-supplied team ID, provider credential, or target. Missing auth or target configuration returns a safe 503. If work after team creation fails, the policy and dynamic default are removed and the team is disabled; rollback failure is logged with a fixed diagnostic. The repository and policy store remain in-memory and are not cross-process or restart durable.
- Provider discovery returns HTTP 200 `{"providers":[...]}` from the actual registry in sorted order, including an empty list when none are configured. It reports registration, not live provider availability, and makes no provider request. The response contains no provider credentials.
- The provisioning route is unauthenticated because the retained contract provides no authentication mechanism. Restricted evaluation deployment access is required; exposing this route publicly allows arbitrary key creation. Disable hooks outside the evaluation window. The chaos header remains inert in Stage 2.9; Stage 3 routing should validate it in evaluation mode and inject a request-scoped failure before provider dispatch without changing shared provider state. There is no fallback yet.

## Stage 2.9 final provisioning consistency review

- A controlled repository that persisted a team and then suspended reproduced an active incomplete team on cancellation: the route formerly recorded the candidate ID only after `create_team` returned. The route now records the ID before that await, excludes duplicate IDs from compensation, and compensates on `BaseException` while preserving cancellation.
- A direct ASGI send that cancelled before accepting the credential body reproduced a second gap after the route returned. `EvaluationCredentialResponse` now owns compensation if its ASGI send fails or is cancelled. Once an ASGI server accepts the body, the gateway cannot prove that a remote client received it; network delivery cannot be transactional with team creation.
- Compensation attempts to disable the team first, using an AnyIO cancellation shield and a five-second asyncio timeout in the same task. It removes the model default and policy independently, preserving the original failure and recording only fixed diagnostics for secondary failures. If disabling fails after an issued key is known, it also attempts to revoke that key. A repository that fails both operations, or fails after storing a key but before returning its ID, can still leave active records; the in-memory implementation has no transaction guarantee. Production needs transactional durable provisioning and a recovery process.
- The route converts validated mutable `blocked_topics` input to an immutable tuple in a frozen `EvaluationPolicy`. A focused test mutates the original list and Pydantic request after storage without changing the stored policy; no defensive-copy correction was needed. Concurrent provisioning tests now verify independent IDs, credentials, rpm values and topic tuples.

## Stage 2.8 tool-calling verification decisions

- The existing Stage 2.1 schemas validate function definitions, tool choices, assistant tool calls, and tool result messages. The shared transport preserves JSON Schema parameter objects and argument strings; the adapters normalize tool-call responses and streamed fragments. Stage 2.8 found no production contract defect requiring a source change.
- Tool-call IDs connect the model's assistant message to application-authored `tool` results in the next request. The gateway transports both turns but never executes a function, parses or repairs model-generated arguments, imports business code, or initiates a payment. The future refund application owns those actions and their business validation.
- Request validation rejects duplicate definitions, unknown named choices, malformed tool structures, and missing or empty required IDs. It deliberately does not enforce provider-specific conversation restrictions or cross-message ID matching without a documented compatibility requirement.
- Mock HTTP transport tests exercise authenticated two-turn calls and streamed, interleaved argument fragments through the actual Gemini and Groq adapters. They verify safe errors, capability rejection before provider I/O, and separation of team credentials from provider credentials. Mock success does not verify live model support, provider-specific `tool_choice` behavior, or comprehensive PII protection.

# Stage 3.10 integrated gateway decisions

## Stage 3.10 final deployment and provisioning review

- The ordinary module-level `app = create_app()` originally supplied no routing inputs, so the documented Uvicorn command created routing resources while still executing requests through the static resolver. A strict `ROUTING_CONFIG_FILE` operator JSON path now activates routed execution through that same command. Evaluation policy must include an explicit provider allowlist; profiles carry exact Decimal strings and provenance. The parser bounds file size, rejects duplicate or unexpected fields and unsafe types, and emits only a fixed error for malformed content. The example file contains clearly labeled synthetic demonstration metrics. The existing explicit injection path remains available for tests and trusted embedding.
- Enabled evaluation hooks without an evaluation routing policy now return 503 on provisioning. Stage 2 fixture compatibility requires explicit `create_app(legacy_eval_compat=True)` and is never the module-level default. This avoids issuing evaluation credentials that appear ready for routing while using the static resolver. Normal static routing remains available when no trusted routing configuration exists.
- Provisioning previously overwrote any pre-existing routing policy under a generated evaluation ID. A deterministic collision test reproduced a successful credential response and replaced policy. Provisioning now checks the generated ID's routing slot before installation and compensates only if it began installing that slot. A partial `set()` that persists before raising is still removed. This check is not an atomic cross-repository transaction; a concurrent writer between check and set remains a residual race.
- The executor deadline begins when `ResilienceExecutor.complete()` runs or when the returned `ExecutionStream` is first advanced. HTTP authentication, chaos parsing and `ChatService` plan construction precede it. The application has no end-to-end HTTP deadline. The authorization callback rereads local team active state and policy before each actual invocation; the repository contract cannot look up a key by key ID, so credential revocation after authentication is not continuously rechecked. An unavoidable authorization-to-invocation race remains. No budget or rpm reservation is implied.
- A trusted `on_attempt` observer is synchronous and request-local. Ordinary observer exceptions produce only a fixed log event and do not replace a prior normalized provider error; cancellation propagates. A successful provider result is rechecked against the executor deadline after observation so callback work cannot return a success after expiry. A prior non-retryable provider failure retains precedence if observer work advances the clock. The observer must return promptly because synchronous callbacks cannot be preempted.

- `create_app` accepts trusted in-process routing policy and model-profile mappings. These inputs are operator configuration, never client request fields. No production metrics are invented. When routing configuration is absent, the earlier static team-default resolver remains for compatibility. When routed mode is active, a missing team policy fails with 503 rather than widening provider access. Policy and profile state, breaker state and authorization records are per process and in memory.
- Candidate discovery enforces the team's provider restriction and request capabilities. Registered explicit models are pinned to their exact eligible provider/model target and bypass metric ranking; their `RankedCandidate.score` is a neutral ordering placeholder, not an estimated metric. `auto` and unknown model IDs use the authenticated team's ranked strategy. The unknown ID is normalized only in an internal request copy before the Stage 3.8 executor's trusted `auto` contract; the caller's request remains unchanged. Missing strategy metadata excludes auto candidates; an empty ranked plan produces a safe 503.
- The executor's trusted authorization callback rereads team active state and the exact routing policy before each actual invocation, including retry and fallback, and checks target membership in the original plan. It does not reserve money, enforce rpm or budget, or guarantee immediate cross-process revocation. Policy changes invalidate the current plan rather than silently widening it. Actual attempt and synthetic evidence is request-local and excluded from OpenAI JSON/SSE payloads. Successful and failed JSON execution and finalized streams retain safe attempt snapshots internally; a trusted observer's ordinary failure is isolated behind a fixed diagnostic. Stage 4 accounting and Stage 7 tracing require durable, request-correlated evidence and reconciliation for ambiguous provider failures.

## Stage 7 control-plane boundaries

- Compose the gateway with one validated immutable snapshot and one prompt
  registry per application. Authentication establishes the tenant before
  resolving configuration. Every request pins one snapshot and exact prompt
  binding; activation applies to later requests and does not mutate in-flight
  request context.
- Preserve `PromptIdentity` as the globally unique prompt-ID/version key used
  by the registry and existing cache identity. Prompt-family ownership is
  enforced separately by the registry/lifecycle rules. Do not reinterpret an
  identity collision as a tenant namespace or change cache keys without an
  approved migration.
- Keep prompt lifecycle state process-local and separate from the active
  configuration snapshot. Adoption is explicit, activation is never implicit,
  and lifecycle rollback changes only the manager's active reference. The
  cross-tenant `history` property is an internal administrative view, not a
  tenant read API.
- Treat `PromptLifecycleAuthority` as an in-process capability, not external
  authentication. The exact object must be distributed only through trusted
  application wiring. Reusing that object across managers intentionally
  authorizes the configured capability at each manager; manager-specific
  isolation is not promised when the same object is shared.
- Keep registry, snapshot repository, lifecycle manager, Redis accounting,
  cache, and trace persistence as independent owners. No shared transaction,
  distributed lock, durability, or exactly-once guarantee is implied.
- Snapshot CAS is content-based version/digest comparison, not monotonic
  generation fencing; historical ABA reuse remains possible. Ledger
  provisioning/replacement is out of band. The generation check prevents a
  reservation from using an identity captured before a later replacement, but
  cannot establish preservation of historical liabilities when replacement
  occurred before request capture.
- Prompt lifecycle defaults cap families at 1,024, adopted versions at 10,000,
  and retained history entries at 10,000. History is not evicted. At capacity,
  state-changing activation and rollback fail closed; this can block emergency
  rollback and requires an explicit operator retention/exhaustion decision
  before changing the policy.
- Managed prompt content is not a prompt-injection defense; synthetic adapter
  tests do not certify live provider compatibility or production scale.
  Best-effort observability does not guarantee durable delivery.
- The gateway marks downstream commitment immediately before attempting `http.response.start`; the executor also prevents switching after it has yielded its first chunk, even before HTTP headers. The existing owned stream handles prefetch, closure and cancellation. An error after response start uses a safe SSE error event without `[DONE]`; it cannot change the HTTP status or start a second response. No provider chunks are mixed across attempts.
- `X-Tomato-Chaos` is read from raw ASGI headers after team authentication. It requires enabled evaluation hooks and trusted evaluation policy membership. A malformed or unknown directive maps to 400, a disabled or unauthorized directive to 403, and missing team credentials to 401. A synthetic skip makes no provider invocation, consumes no attempt, and does not change the shared circuit breaker. Enabled, unauthenticated evaluation provisioning must be restricted at deployment ingress.
- Evaluation provisioning may install a trusted routing policy before credential issue and removes it during bounded compensation. The key response remains the point of delivery; local stores have no atomic cross-repository transaction or durable recovery. The configured default target must be registered. `/health/ready` continues to report bootstrap readiness only.
- Safe error mapping adds 503 for no eligible attempt or missing routing configuration, 504 for the overall deadline, 403 for execution authorization failure and chaos denial, and 400 for malformed chaos. Existing normalized provider mappings remain. Provider credentials, prompts, response bodies, raw exception messages and internal attempt objects do not enter public error envelopes. Cancellation remains cancellation.

## Stage 8 evaluation persistence and API

- Evaluation execution remains behind `ENABLE_EVAL_HOOKS=true` and existing
  team-key authentication. Run APIs accept no tenant authority from payloads.
- Run, dataset, case and summary data use a dedicated SQLite database separate
  from the trace database. Accounting values are exact decimal strings.
- The Stage 8.5 summary is authoritative. Cache, token, latency, provider
  attempt and financial fields are not recomputed with competing formulas in
  persistence or API code.
- Active runs are process-local and bounded. Cancellation cancels local
  runner tasks only. It does not claim remote provider or ledger cancellation.

## Stage 9 synthetic refund-agent integration

- The refund reference agent calls providers only through the authenticated
  OpenAI-compatible gateway. It pins the registered `refund-agent:v1` prompt;
  it does not carry provider credentials or call provider SDKs directly.
- The LLM proposes tool arguments but never authorizes a financial action.
  Existing tenant/order ownership checks, strict tool validation,
  deterministic eligibility and decision logic, duplicate prevention,
  idempotency, and bounded execution remain authoritative. Refunds are
  synthetic only.
- Gateway execution and trusted trace evidence retain request/team correlation,
  routing attempt and prompt identity without exposing credentials or raw tool
  arguments. Optional telemetry remains observational and best effort.
- Synthetic evaluation uses the existing authenticated Stage 8 runner, scoring
  and summary contracts, and SQLite persistence. Only sanitized evaluated
  evidence is persisted; it cannot authorize a refund.
- The local controlled-provider demo and Redis-backed evaluation are verified.
  Live provider compatibility, production deployment, public refund endpoints,
  dashboard integration, and production readiness remain unverified or out of
  scope.

