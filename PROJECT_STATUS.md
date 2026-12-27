# Project status

## Stage 9 final closure (current workspace)

- Baseline is `main` at `b3d78cd26af3a0de3dc203ce3d1aaa566cc75ada`; the Stage 8
  acceptance checkpoint recorded below predates this checkout.
- Focused refund, evaluation, gateway and Redis integration selectors passed
  **452 tests**. Redis PING and imports through the project interpreter passed.
- The eight-case synthetic refund evaluation executed through the authenticated
  gateway and pinned `refund-agent:v1` prompt. Six cases scored 10,000 basis
  points; provider timeout and Redis-backed budget denial were recorded as
  infrastructure errors. All eight actual result records and the summary were
  persisted and loaded through the Stage 8 SQLite evaluation store.
- Redis-backed budget denial prevented provider invocation, reservation, and
  synthetic refund execution. The demo completed and verified idempotent replay
  plus prompt identity in the correlated trace.
- The one full Redis-enabled run completed with **2,435 passed, 2 failed,
  0 skipped**, one existing Starlette deprecation warning, duration 106.68
  seconds, and exit code 1. Both failures are dashboard-route tests in the
  concurrently present untracked Stage 10 workspace additions; `/dashboard/`
  returned 404. Dashboard work is out of Stage 9 scope.
- All seven Stage 9 Python files pass `ruff format --check`; repository-wide
  Ruff lint, `pip check`, and `git diff --check` pass. Repository-wide Ruff
  formatting reports one unformatted, concurrently present untracked Stage 10
  file, `scripts/benchmark_gateway.py`; it was left unchanged.
- Live-provider compatibility, deployment readiness, dashboard integration,
  and production readiness are not claimed. Git checkpoint remains an
  operator action.

## Stage 8 final verification

- At the Stage 8 acceptance checkpoint, main HEAD was
  `d31c3177f46eceacb21491742582a4f0fc19214e`.
- Stage 8.4 execution, Stage 8.5 scoring, Stage 8.6 persistence/comparison,
  Stage 8.7 authenticated run API and Stage 8.8 synthetic gate are integrated.
- The mandatory Redis-enabled full suite passed **2413 tests** with no failures
  or skips and one existing `StarletteDeprecationWarning` in 131.65 seconds.
- `pip check`, Ruff format, Ruff lint, Redis PING and `git diff --check` pass.
- No live provider call or live-provider compatibility claim is included.
- The final full-suite result is acceptance evidence for the implementation
  available in this main workspace; commit and push remain operator actions.

## Stage 7.8 final verification (ready for independent review)

- Added focused authenticated HTTP checks for unknown/inactive configured
  teams and exact global prompt delivery, plus a real-Redis two-tenant gateway
  scenario covering in-flight snapshot pinning, later snapshot activation,
  eligible fallback, exact prompt versions, budget identity ownership,
  cache-hit provider suppression, and tenant-scoped trace retrieval.
- The focused additions pass **4 tests** with actual Redis enabled; the
  control-plane/gateway selector group passes **358 tests**.
- The complete Redis-enabled suite passes **1,978 tests, zero failures, and
  zero skips**, with one existing `StarletteDeprecationWarning`. `pip check`,
  Ruff format (285 files), Ruff lint, both fresh-process import orders, Redis
  PING, and `git diff --check` pass.
- The two new test files and four updated documents pass UTF-8, no-BOM,
  no-NUL, trailing-whitespace, and credential-marker checks. No production
  source was modified. Stage 7.8 is ready for independent review; operator
  acceptance remains separate. Stage 7 is not closed pending operator
  approval.

## Stage 6.10 end-to-end observability integration (ready for independent review)

- Explicit SQLite trace-persistence composition now emits bounded request ingress,
  trusted authentication, applicable RPM admission, stream lifecycle and one
  terminal chat event alongside existing actual-attempt and decision events.
  A partial SSE failure is recorded as failed even after an HTTP 200 start.
  Unbound ingress and failed authentication are excluded from tenant retrieval.
- The executor optionally emits circuit and financial outcomes. Actual-attempt
  IDs appear only after invocation identity exists. Financial denial and
  circuit-open skips have no fabricated attempt ID. Authorized held cost comes
  from the issued reservation; settled cost comes from a confirmed accounting
  record. Redis retains financial authority.
- Additive version-1 cache outcomes distinguish unsafe evidence, write success,
  write failure and cancellation from backend unavailability. Guardrail
  cancellation is distinct. Existing version-1 fields and old outcomes remain
  valid; no stored event is reinterpreted. A new fixed `routing_decision` type
  records the first ranked target or an empty plan; it does not claim actual
  invocation or provider success.
- An offline gateway request was enqueued, written by the SQLite worker and
  retrieved through the authenticated route with correlated request, trace and
  actual-attempt identities. A real-Redis HTTP settlement test also verifies
  the retrieved confirmed monetary record. Telemetry rejection and partial
  streaming failure have focused regressions.
- Queue and SQLite delivery remain best effort. No public metrics endpoint,
  normal production bootstrap activation, live-provider verification, global
  retention policy or exactly-once delivery is claimed.
- The source-grounded 60-scenario matrix is in
  `docs/M6_OBSERVABILITY_ACCEPTANCE.md` (58 DIRECT, 2 INDIRECT). The complete
  Redis-enabled regression passed 1614 tests with one existing
  `StarletteDeprecationWarning`; Ruff format (256 files), lint, `pip check`,
  and `git diff --check` passed. No live provider calls were made.

## Stage 6.9 authenticated trace retrieval (ready for independent review)
- Added opt-in `GET /v1/traces/{trace_id}` using the existing bearer-key
  dependency. Team identity comes from authentication; SQL filters by indexed
  `team_id` and `trace_id`. Foreign and unknown traces share one 404 envelope.
- Added bounded read-only SQLite execution against the existing trace database,
  canonical event and indexed-metadata validation, deterministic keyset pages,
  bounded response bytes, cancellation-safe read ownership and an additive
  `(team_id, trace_id, timestamp_utc, event_id)` index.
- A failing-first regression reproduced full oversized BLOB materialization
  before validation. The query now fetches only the original payload length and
  a 2049-byte prefix, rejecting oversized evidence without loading its full
  bytes into a Python row.
- A second failing-first regression reproduced unbounded indexed text
  materialization. SQL now bounds each selected metadata field before Python
  receives it; incompatible rows fail closed as corrupted evidence.
- No public metrics endpoint, cross-team administrator access, new trace-event
  fields or Redis financial changes are included. Focused retrieval,
  persistence, authentication, observability and gateway tests passed 204/204.
  Established real-Redis selectors passed 31/31; cache and guardrail selectors
  passed 19/19. The complete Redis-enabled suite passed 1599 tests with one
  existing `StarletteDeprecationWarning`. Redis `PING`, `pip check`, Ruff format
  (253 files), Ruff lint, fresh import-order checks and `git diff --check`
  passed.

## Stage 6.8 cache and guardrail telemetry (independent source review complete)
- Added opt-in, application-owned `DecisionMetrics` at actual cache lookup/write
  and input/output/streaming guardrail evaluation boundaries. Cache eligibility
  bypasses are separate from misses. A cache hit records a storage lookup, even
  when subsequent output re-protection rejects the cached candidate.
- Added fixed outcome counters, bounded monotonic operation latency windows,
  immutable snapshots and optional sanitized trace submission. No prompts,
  completions, PII values, cache keys or arbitrary exception text are stored.
- Independent review reproduced and corrected two metric interpretation defects:
  bypass decisions no longer create synthetic operation latency, and a lookup
  hit rate becomes unavailable when either denominator counter saturates.
- Independent review also reproduced and closed a custom `ChatService`
  composition gap that could activate an unclaimed metrics instance.
- Unsafe cache evidence and cancellation are retained as distinct metric
  outcomes rather than emitted as misleading version 1 `unavailable` traces.
- `RedisCompletionCache.invalidate()` remains a standalone operation. The new
  observer can wrap it, but the gateway has no invalidation call to instrument.
  No public metrics endpoint, financial-savings estimate or Stage 6.9 behavior
  is included. Focused decision, event, gateway, cache, guardrail, routing and
  accounting tests passed 480/480; established Redis selectors passed 31/31
  and cache/guardrail Redis selectors passed 19/19. The complete Redis-enabled
  suite passed 1581 tests with one existing `StarletteDeprecationWarning`.
  Redis `PING`, `pip check`, Ruff format
  (250 files), Ruff lint and `git diff --check` passed.

## Stage 6.7 token and expenditure telemetry
- Added opt-in process-local usage and modeled-expenditure telemetry to
  `ProviderMetrics`. Valid `TokenUsage` adds prompt/completion/total observations;
  missing usage is unknown and malformed/inconsistent usage is invalid.
- Added separate `UsageExpenditureSnapshot` data with 1024 retained usage and
  expenditure ownership entries, exact modeled `AttemptCost` observations,
  category counters and immutable snapshots.
- JSON and streaming success paths now observe terminal usage. Missing and
  malformed usage remain unknown or invalid; cache hits and pre-invocation
  denials create no usage observation.
- Redis accounting, settlement and uncertain liability are unchanged. Telemetry
  treats validated usage-derived cost as modeled evidence, never provider billing
  or confirmed settlement. Queue and serialization failures remain isolated.
- Focused telemetry/accounting/routing verification passed 255 tests. Redis
  selector groups passed 31 established, 9 cache and 8 guardrail tests. The
  complete Redis-enabled suite passed 1545 tests with one existing
  Starlette warning. Pip check, Ruff format and Ruff lint passed.

## Stage 6.7 token and expenditure telemetry
- Added opt-in process-local usage and modeled-expenditure observation for
  executor-owned actual attempts. Valid `TokenUsage` is aggregated as prompt,
  completion and total tokens; missing usage is unknown and malformed usage is
  invalid. Known zero differs from missing usage.
- Expenditure telemetry distinguishes estimated, validated, reserved, settled,
  uncertain and unavailable evidence. It reuses exact `AttemptCost` arithmetic
  and the original immutable pricing snapshot for validated usage-derived
  modeled cost. It never reserves, settles or reconciles Redis financial state.
- Usage and expenditure ownership have separate 1024-entry retained sets.
  Duplicate and foreign attempt evidence is rejected. Monetary aggregates stop
  at `10^60-1` units and token counters saturate at the signed 64-bit limit.
- JSON and streaming success paths observe validated terminal usage. Streaming
  usage remains one terminal usage-only chunk after the finish marker; malformed,
  repeated, metadata-only and missing usage remain non-known. Cache hits,
  synthetic skips and pre-invocation denials do not create usage observations.

## Stage 6.7 token and expenditure telemetry (implementation)
- Added opt-in process-local usage and expenditure observation for executor-owned
  actual provider attempts. Provider usage is accepted only when it is a validated
  `TokenUsage` value; missing usage is unknown and malformed/inconsistent usage is
  invalid. Known zero usage remains distinct from missing usage.
- Usage observations remain separate from Redis settlement. Validated usage can
  derive modeled expenditure through the original reservation pricing snapshot,
  while reservations, settled liability and uncertain liability are never
  reclassified or multiplied by telemetry. Expenditure categories distinguish
  estimated, validated, reserved, settled, uncertain and unavailable evidence.
- Telemetry ownership is bounded to 1024 retained attempt identities for usage
  and 1024 for expenditure. Duplicate and foreign observations are rejected.
  Counters saturate and monetary aggregates stop at `10^60-1` units.
- JSON and streaming success paths observe terminal usage. Streaming usage is
  taken only from one valid terminal usage-only chunk after the finish marker;
  metadata-only, malformed, duplicate and missing usage remain unknown or invalid.
  Cache hits, chaos skips and circuit/financial denials remain usage-excluded.

## Stage 6.6 provider latency and reliability metrics (implementation under review)
- Added opt-in process-local `ProviderMetrics` with fixed trusted provider/model
  targets, bounded active leases, explicit initial/retry/fallback and outcome
  counters, saturating lifetime counts, immutable snapshots,
  and exact nearest-rank P50/P95 over retained monotonic nanosecond samples.
- Executor-owned Stage 6.3 actual-attempt evidence starts measurements at JSON
  adapter invocation and the first pull of a lazy provider stream. Normalized
  provider failures, success, cancellation and unknown outcomes finalize once.
  Streaming measures the first chunk with choices separately from total stream
  duration; usage-only chunks do not claim a first choice-bearing chunk.
- Optional `ActualAttemptEvent` start and terminal production uses an injected
  Stage 6.4 queue only when trusted bound correlation exists. Queue drops and
  event construction failures cannot change independent metric counts or provider
  execution. Application integration requires explicit metrics injection and
  matching registered targets; ordinary bootstrap remains disabled.
- Request-level, financial, token, cache and guardrail metrics; public metrics
  retrieval; and live provider performance measurements remain unimplemented.
- Verification after the final source correction: `pip check`, Ruff format
  (248 files), Ruff lint, fresh import-order probes and `git diff --check`
  passed. Focused metrics, event, correlation, executor, queue, persistence and
  lifespan regression passed 298 tests. Real Redis returned PONG; established,
  cache and integrated-guardrail selector groups passed 31, 9 and 8 tests.
  The complete Redis-enabled suite passed 1533 tests, no skips, with one
  existing `StarletteDeprecationWarning`. No live provider or production
  performance measurement was executed.

## Stage 6.5 SQLite trace persistence (current; lifecycle inactive)
- Independent review reproduced and corrected copied-lease ownership bypass,
  multiple-requeue FIFO inversion, repeated-initialization connection replacement,
  malformed success acknowledgement, unsupported-schema retry, extended SQLite
  error misclassification, commit-error diagnostic leakage, invalid-batch result
  cardinality, unbounded worker counters, repeated-close reporting, concurrent
  initialization/closure backlog, and shared
  application resource ownership. Deterministic regressions were added before
  each correction. The 2048-byte maximum event remains compatible with custom
  batch-byte limits.
- Independent review verification: 68 persistence/queue tests and 278 focused
  persistence, queue, event, correlation, executor and lifespan tests passed.
  Real Redis returned PONG; Redis selector groups passed 31, 9 and 8 tests.
  Final full Redis-enabled regression passed 1513 tests, no skips, with one
  existing Starlette deprecation warning. Pip check, Ruff format (246 files),
  Ruff lint and `git diff --check` passed. These are local test results, not
  live provider or deployed-service verification.
- Added opt-in `TracePersistenceConfig`, `SQLiteTraceStore`, `TracePersistenceWorker`
  and application lifespan ownership. Default storage is a caller-specified
  SQLite path, 64-event/64 KiB batches, 50 ms collection, 50 ms lock timeout,
  three attempts, 50 ms retry delay, five-second shutdown deadline, 256 MiB
  configured database limit, SHA-256 payload digests, WAL, NORMAL synchronous
  mode and 16 MiB advisory journal limit.
- SQLite writes execute on one dedicated writer thread; the event loop submits
  one bounded outstanding operation and never awaits persistence for gateway
  decisions.
- Schema 1 stores event IDs, type, request/trace/team/attempt metadata,
  canonical timestamp and immutable canonical payload bytes. Duplicate identical
  payloads return identical replay; conflicting duplicate IDs return conflict.
- The worker acquires queue leases, collects bounded batches, retries transient
  lock or uncertain commit outcomes, and completes or discards leases explicitly.
- Recovery review reproduced and corrected invalid configuration type/NaN handling,
  raw filesystem path errors, forged/full requeue lease corruption, FIFO reordering
  under in-flight byte pressure, false success for incomplete store results, and
  transient store exceptions treated as permanent. A cancelled worker retains its
  queue lease while the dedicated SQLite write is active; the thread completion
  callback then discards it exactly once. The store rejects overlapping write
  submissions and prevents database closure while a write remains active.
- Worker and storage shutdown now use one remaining-time budget; an exhausted
  budget returns incomplete rather than closing an active writer connection.
  Initialization checks the effective SQLite page cap for an oversized existing
  database. Main-file page count is bounded, while WAL/journal sidecar growth is
  checked before and after transactions but cannot be guaranteed as a hard
  aggregate disk cap. No implicit retention deletion policy is enabled.
- No runtime producer, retrieval endpoint, metrics endpoint or public trace
  ingestion is activated. Shutdown is deadline-bounded and cannot hard-stop a
  blocked SQLite thread or promise lossless delivery.
- Recovery verification: `pip check`, isolated persistence imports, Ruff format
  (246 files), Ruff lint and `git diff --check` passed. The focused Stage 6.5,
  queue, event, executor and lifespan selector passed 204 tests. Redis PING
  returned PONG; established, cache and integrated guardrail real-Redis selectors
  passed 31, 9 and 8 tests. The final full Redis-enabled regression passed 1494
  tests with no skips and one existing `StarletteDeprecationWarning`. No live
  provider, runtime trace production or production deployment was verified.

## Stage 6.4 bounded asynchronous trace queue (current; lifecycle inactive)
- Added opt-in `BoundedTraceQueue` application composition with validated count,
  byte, in-flight and individual-event limits.
- Default capacity is 4096 queued events, 8 MiB queued bytes, 2048 bytes per
  event, 64 in-flight events and 64 KiB in-flight bytes. These are provisional
  laptop safety limits, not production measurements.
- Submission is synchronous and nonblocking; queue operations are confined to
  the application event loop and are not cross-thread safe.
- Drop-newest is applied by count or byte capacity, preserving existing events.
- Leases track in-flight resources; complete/discard require exact ownership.
- Closure rejects submissions, wakes waiting consumers and preserves accepted
  queued events until acquisition or process termination.
- No event producer, persistence worker, SQLite store, metrics endpoint or
  retrieval API is activated. Queue failures remain independent of mandatory
  authentication, accounting and provider behavior.

## Stage 6.3 structured trace contracts and actual-attempt identity (implementation in review)

- Added executor-owned `ActualAttemptId`/`ActualAttemptEvidence` for each actual JSON adapter call and each lazy streaming first pull. Retry and fallback invocations receive distinct IDs. Evidence binds the resolved target, sequence and flags, plus request/trace/team only where trusted context exists. The ID indicates adapter invocation, not provider receipt. No ID is minted for iterator construction or a pre-invocation skip.
- Added immutable version 1 event-specific schemas, stable `EventId`, strict UTC timestamps, bounded monotonic millisecond durations, validated usage and exact `10^-24` INR cost values. Canonical UTF-8 JSON is limited to 2048 bytes; parsing rejects duplicates, malformed input, noncanonical encodings, unsupported versions and contradictory states. Parsed data is structural data, never trusted execution provenance.
- The existing JSON completion observer retains its timing and signature; `AttemptRecord.actual_attempt` is optional and excluded from legacy equality/repr. No event producer, queue, worker, persistence, metrics or retrieval is activated. Redis accounting remains authoritative. Deterministic JSON and streaming tests show identity-construction failure stops invocation and retains uncertain financial liability.
- Local verification: focused schema/executor/correlation selector 194 passed; later identity-failure selector 2 passed. Redis PING, `pip check`, Ruff format (242 files), Ruff lint and `git diff --check` passed. Established, cache and integrated guardrail actual-Redis selectors passed 31, 9 and 8 respectively. The final full Redis-enabled suite passed 1444 tests, no skips, with one existing `StarletteDeprecationWarning`. No live provider or deployed telemetry verification is implied.

## Stage 6.2 independent ownership review (verified source correction)

- Failing-first deterministic tests reproduced five ownership defects: standalone-auth compatibility could hide a missing gateway context; a wrong cleanup token could consume another scope's token; failed ingress or team-binding ContextVar installation could publish partial scope snapshots; and response-send failure with damaged scope bookkeeping could retain task context.
- The gateway now marks required correlation ownership, distinguishes standalone auth, validates cleanup token/snapshot ownership, installs context before scope state, and recovers using its locally held token if scope bookkeeping is damaged. Fixed diagnostics preserve existing sanitized response and cancellation behavior. No accounting, routing, cache, provider or public API contract was changed.
- Review verification: 133 focused correlation/authentication/routing/streaming/guardrail tests passed; established, cache and integrated guardrail actual-Redis selectors passed 31, 9 and 8 tests respectively; the full Redis-enabled suite passed 1435 tests with no skips and one existing `StarletteDeprecationWarning`. Redis `PING`, `pip check`, Ruff format (239 files), Ruff lint and `git diff --check` passed. These are source and local-Redis results, not live-provider or deployed telemetry evidence.

## Stage 6.2 request correlation and trace identity (source implemented; no trace events)

- Added immutable canonical UUID4 `RequestId`, `TraceId`, and unbound/bound `RequestCorrelation` contracts. The outer HTTP ASGI owner generates and clears one request-local context; trusted authentication binds the team after success. A `ContextVar` propagates identity through awaits and controlled streaming tasks, while the ASGI scope retains the same immutable snapshot.
- Correlation is observation-only and does not alter RPM admission identity, financial reservation identity, provider eligibility, cache isolation, or response envelopes. There is no public correlation header, event schema, queue, persistence, metrics endpoint, or trace retrieval.
- The executor still lacks a universal actual-attempt ID and complete event producer coverage. Stage 6.3 must not treat `AttemptRecord.sequence` or a financial reservation ID as a universally available attempt identity.
- Failing-first full regression found that the reusable `get_authenticated_team()` dependency also runs in plain FastAPI compositions without the gateway ingress. Strict binding raised `CorrelationError` in its existing test. Binding now occurs when a gateway correlation context exists; standalone authentication remains unchanged. The focused auth/correlation selector passed with 45 tests after correction.
- Verification: Redis `PING` returned `PONG`; `pip check` and Ruff checks passed (239 formatted files). The final correlation module passed 32 focused tests, and the auth/correlation selector passed 45. Separate real-Redis selectors passed with 31 established, 9 cache and 8 integrated guardrail tests. Full real-Redis-enabled regression passed with 1419 tests, no skips, and one existing `StarletteDeprecationWarning`. No live provider call or production telemetry is implied.

## Stage 6.1 independent architecture review (documentation corrections only)

- Confirmed that current observer callbacks are incomplete for tracing: JSON `on_attempt` records completed attempts, `on_execution` is not a universal failed-request or downstream-delivery observer, and existing records lack attempt timing, circuit, financial, cache, and output-protection outcomes. The observability proposal now assigns future producers to their owning boundaries.
- Clarified distinct request, trace, actual-attempt, RPM admission, accounting reservation, authenticated-team, and synthetic-chaos identities. The proposed queue now bounds count, encoded bytes, in-flight batches, and process memory; the SQLite design explicitly addresses blocking calls, lock/disk failure, transactional writes, ambiguous retries, and bounded shutdown limitations.
- Corrected confirmed present-tense Stage 4/5 status wording in `README.md` and `docs/BUDGET_ARCHITECTURE.md`. These corrections do not activate public enforcement or implement Stage 6 runtime components.
- Independent-review verification: `main`, `HEAD` and `origin/main` remain at `8abdd17`; local Redis `PING` returned `PONG`; `pip check`, Ruff format (236 files), Ruff lint and `git diff --check` passed. The full real-Redis-enabled suite passed with 1386 tests, no skips, and one existing `StarletteDeprecationWarning`. These are source regression results, not implemented observability or live-provider evidence.

## Stage 6.1 observability architecture and contracts (proposal; no runtime implementation)

- Added [observability architecture and roadmap](docs/OBSERVABILITY_ARCHITECTURE.md) for sanitized versioned request and provider-attempt events, correlation, bounded best-effort submission, worker ownership, local persistence tradeoffs, tenant isolation, failure independence, and metric definitions. No trace ID, queue, worker, database, metrics endpoint, or retrieval API was implemented.
- Current reusable hooks are `ResilienceExecutor` attempt/synthetic callbacks, `ChatService` execution callbacks, request-local ASGI execution evidence, RPM request IDs, and fixed sanitized operational logs. RPM IDs are not general trace IDs. The financial Redis ledger remains authoritative; trace events cannot authorize, settle, release, or replay provider work.
- The original hackathon problem statement and a definitive Stage 6 substage roadmap were not found in this checkout. The 6.1–6.10 sequence is a project proposal pending requirement and storage/retention reconciliation. Stage 5.10 opt-in gateway behavior and normal bootstrap activation remain unchanged.
- Stage 6.1 verification: local Redis `PING` returned `PONG`; `pip check` found no broken requirements; Ruff format check reported 236 formatted files and lint passed; the full real-Redis-enabled suite passed with 1386 tests and one existing `StarletteDeprecationWarning`. These checks verify the documentation-only checkpoint and existing regression baseline, not a Stage 6 runtime implementation or live provider behavior.

## Stage 5.10 opt-in complete gateway guardrail and cache integration (current; normal bootstrap inactive)

- Targeted actual-Redis verification now covers cache miss/hit RPM and settlement, output-rejection liability, fallback Groq population with Gemini uncertainty, evaluation bypass accounting, compatible streaming accounting, cross-team cache identity isolation, and cache-write timeout without provider replay or settlement loss.

- Added `GuardrailGatewayIntegration` and static test/composition reuse/prompt resolvers. `create_app(..., guardrail_integration=...)` enables complete input, PII, streaming, cache, and output composition; omitting it preserves the existing disabled bootstrap.
- `ChatService.complete()` and `ChatService.stream()` now require an effective protected request snapshot for enabled composition. The original HTTP request remains unmodified. Original blocked-topic evaluation occurs before PII masking; input PII is resolved and masked/rejected before routing, provider payload serialization, and financial estimation.
- Enabled non-streaming responses use the existing complete-response `protect_response()` contract. Rejected output prevents cache population and delivery, while masked output is delivered as a protected response; provider expenditure remains under the existing executor accounting lifecycle.
- Cache lookup is conservative and exact-target: it uses the first ranked/routed candidate for a strict-routed request, while fallback population binds to the actual successful `ExecutionResult` target. Cache hits use `reprotect_cache_candidate()` and create no provider attempt or financial reservation. Streaming and evaluation/non-reusable workloads bypass cache lookup/population.
- The implementation adds approved sanitized HTTP mappings for blocked-topic input, input PII rejection, required policy failure, output PII rejection, and incompatible protected streaming. Normal bootstrap behavior and public accounting activation remain unchanged.
- Production prompt identity, cache-permission, cache-reuse, evaluation-execution and streaming-protection authorities remain unresolved. Static resolvers are test/composition seams, not production provisioning. Cache/Redis policy rechecks are not atomic with Redis writes or delivery.

## Stage 5.9 standalone streaming compatibility and cache bypass (current; lifecycle inactive)

- Added `StreamingProtectionRequirement`, `StreamingProtectionRequirementResolver`, `StaticStreamingProtectionRequirementResolver`, `StreamingCompatibilityDecision`, `StreamingCompatibilityError` and `evaluate_streaming_compatibility(...)` in `services.gateway.guardrails.streaming_compatibility`.
- The resolver requires an explicit same-team trusted requirement. `mandatory` requires a valid Stage 5.5 PII policy; only an explicit `not_required` value permits streaming without output protection. Missing, invalid, unavailable, unsupported-version and cross-team context fail closed. Cancellation propagates; unexpected resolver details are not returned.
- A non-streaming request is compatible with the existing complete-response protection contract. Streaming is incompatible whenever output protection is mandatory because current protection accepts a complete normalized response, not partial chunks. No chunk detector, buffering, masking or output PII enforcement is added.
- Decisions are sealed, immutable, request/team-bound and sanitized; the request snapshot uses the existing canonical JSON limits (512 KiB, depth 128, 131,072 nodes). Initial HTTP parsing remains outside the standalone check.
- Added `CacheBypassDecision` and `evaluate_cache_bypass(...)` in `services.gateway.guardrails.cache_eligibility`. Streaming, evaluation, missing/invalid/cross-team classifications, non-reusable workloads, incompatible supplied streaming decisions and invalid requests bypass both lookup and population. This is a bypass result, never permission to use a cache. `evaluate_cache_request(...)` now rejects streaming before resolving cache permission; Stage 5.8's existing reusable classification and rechecks remain authoritative.
- `EvaluationPolicy` remains synchronous and does not define whether a request is executing an evaluation. `CacheReuseAssessment` is the existing explicit trusted classification; no adapter from evaluation-team provisioning, public header, request field, or `enable_eval_hooks` is introduced. There is no production evaluation-execution authority.
- `CacheReuseAssessment` is team-bound but not request-bound. Trusted composition must derive it afresh from the exact current request; the request-bound bypass decision cannot prove that association. This is an explicit integration boundary, not a production workload classifier.
- This is a composition seam only. `ChatService.stream()`, SSE chunk delivery, provider calls, Stage 4.8 accounting, cache storage, public gateway policy resolution and error mappings remain unchanged. No Redis, RPM, financial or cache identity operation is performed; no output protection is activated. `accounting_enforcement_active=False` remains unchanged.
- Streaming PII split across chunks and partial tool JSON cannot be completely detected by per-chunk inspection. No PII detector is run on stream chunks. Future production use requires an approved complete-output or incremental protocol, a trusted mandatory-protection authority and a defined bounded delivery/failure contract. Evaluation cache bypass must be established by the trusted caller and skip only cache lookup/population, never auth, RPM, guardrails, provider authorization or accounting.
- Future lifecycle ordering remains: evaluate original-input blocked topics before masking, protect later prompt-introduced content, use the final protected request for provider serialization and financial estimation, make PII-bearing requests cache-ineligible, and perform no provider invocation or financial reservation for rejected input. Output PII protection remains Stage 5.5.

## Stage 5.8 standalone cache eligibility and invalidation (accepted; lifecycle inactive)

- Added `CachePermissionPolicy`, async `CachePermissionResolver`, immutable `StaticCachePermissionResolver`, `CacheReuseAssessment`, `CacheRequestEligibility` and `CachePopulationEligibility` in `services.gateway.guardrails.cache_eligibility`.
- `evaluate_cache_request(...)` requires explicit same-team enabled permission, explicit reusable-context evidence, prompt identity, target/routing policy, current input guardrail context and clean input PII result. Personalized, time-sensitive, external-state, evaluation and unknown workloads fail closed. No client-controlled mode, bypass, production resolver or default grant exists.
- `evaluate_cache_response(...)` rechecks permission and requires an executor-issued result bound to the authenticated team ID, a deep-copied request snapshot supplied to the successful adapter, the final successful provider/model attempt and normalized response. The request fingerprint is computed before awaiting the adapter; missing team context or out-of-bound evidence leaves a successful result cache-ineligible without changing completion behavior. Execution evidence and permission are rechecked after async output protection; only clean, finding-free output yields population eligibility. `store_cache_population(...)` rechecks permission before writing.
- The Stage 5.7 low-level `RedisCompletionCache.put()` remains a storage primitive and does not independently enforce cache permission or successful execution provenance; future lifecycle writers must use `store_cache_population(...)`.
- `ResilienceExecutor.complete()` retains the `ExecutionResult` public return type and financial lifecycle. The executor-issued, instance-bound seal and bounded request/response fingerprints are private in-process metadata; structurally constructed, copied or replaced results do not prove success. Provider adapters are trusted to honor the existing non-mutation contract. This is not cryptographic authentication or protection against arbitrary code in-process. `ChatService` does not expose or consume this evidence, and no gateway cache path was added.
- `reprotect_cache_candidate(...)` validates current team/identity/target/permission/reuse context and applies output PII protection again. It returns only a schema-validated clean or newly masked response; masked candidates are not population-eligible. Storage retrieval remains candidate-only.
- Added `RedisCompletionCache.invalidate(...)` with exact observed-envelope compare-and-delete. It is team/identity/target bound, preserves concurrent replacements, uses no scan/broad deletion, and returns fixed invalidated/not-current/uncertain outcomes.
- The permission resolver is asynchronous like existing PII/guardrail resolver boundaries. `EvaluationPolicy` and its store remain synchronous and contain no cache permission field; no adapter or production policy source is inferred.
- No public cache lookup/population, evaluation bypass, provider call, financial reservation/settlement, RPM mutation, accounting behavior change or production policy provisioning is activated. `accounting_enforcement_active=False` remains unchanged. The injected reuse authority, prompt registry and production cache permission source remain unresolved.

## Stage 5.7 standalone Redis cache storage (current implementation; lifecycle inactive)

- Added `CacheEntry`, `CacheStorageError`, `CacheWriteOutcome`, `CacheReadOutcome` and `RedisCompletionCache` in `services.gateway.guardrails.cache_storage`. `put()` requires authenticated team, `CacheIdentity`, trusted `ResolvedTarget` and a validated clean `OutputProtectionResult`; `get()` additionally requires the current team-bound output PII policy.
- The envelope contains schema version, tenant ID, cache identity/version, fresh per-write UUID generation, resolved provider/model, clean output-protection status/identity and a normalized `ChatCompletionResponse`. It contains no request prompt, credentials, provider headers or identity canonicalization material. A response returned from an entry is a fresh validated copy; mutating it cannot alter the stored snapshot.
- Cache key construction now uses `RedisKeys.cache_completion(team_id, identity_digest)` and the existing Stage 5.6 shape: `<namespace>:cache:{team:<team_id>}:completion:<sha256>`. The strict resource allowlist recognizes only this 64-hex digest path; arbitrary caller Redis keys remain invalid. `{team:<team_id>}` is the Redis Cluster hash tag, shared with team budget keys; each cache script uses one key, avoiding cross-slot script calls.
- The whole canonical stored envelope is limited to 64 KiB encoded UTF-8 bytes. Serialization sorts object keys, uses compact JSON and strict UTF-8. Reads reject duplicate keys, non-finite numbers, malformed Unicode, unsupported fields/values, depth above 64 and more than 16,384 JSON nodes. No truncation occurs. Input HTTP parsing and earlier output-protection processing remain outside these cache bounds.
- Default TTL is 300 seconds; trusted internal construction may choose 1–300 seconds, while no request/client TTL exists. TTL validation rejects booleans and nonpositive/unsupported values. Population is one atomic trusted Lua command issuing `SET ... EX`; reads atomically inspect `PTTL`, type/size and value, require a remaining expiry within 300 seconds, and never extend TTL. Redis server TTL semantics determine the expiry boundary.
- Multiple valid writers use atomic last-writer-wins replacement; every put generates a new UUID generation. A timeout or invalid/unavailable Redis acknowledgement is `uncertain`, never a confirmed write, and the cache layer does not retry the mutation. Reads return only validated hit candidates; absent, expired, missing-TTL, oversized or malformed values are safe non-hits, while infrastructure failures have sanitized unavailable outcomes.
- Corruption cleanup is conditional on exact observed bytes and runs atomically. It is attempted only when a bounded parse reveals a well-formed generation; malformed values without trustworthy generation data remain until expiration. Concurrent valid replacements use fresh generations and are not deleted by cleanup.
- Writes require an entry constructed from a clean, finding-free `OutputProtectionResult`; that result validates the response against its policy and request context, and only the in-process constructed entry receives the nonserialized seal accepted by `put()`. `CacheEntry.from_bytes()` yields an unsealed candidate and cannot be replayed as write-time protection evidence. `CacheIdentity` is opaque, so storage cannot prove that the output policy used by `CacheEntry` is the same policy bound into identity derivation; the trusted population caller must pair them from the same request and policy snapshot. Retrieval checks policy-identity consistency only: it does not rerun PII detection or prove a Redis `clean` marker. Stored metadata does not prove complete cache eligibility or execution provenance; a retrieved candidate is not approval for delivery. Future callers must bind actual successful attempt provenance and re-protect every candidate before delivery.
- Redis cache storage shares the existing 128 MiB `noeviction` Redis service with financial/RPM state. No eviction policy, financial key, TTL, reservation, settlement, RPM behavior, provider invocation, gateway path or `accounting_enforcement_active=False` bootstrap setting was changed. `noeviction` does not reserve memory for financial writes; cache entries consume the same memory budget and may contribute to pressure that causes later cache or financial writes to fail. Capacity isolation remains operational work.

## Stage 5.6 standalone exact-match cache identity (current implementation; lifecycle inactive)

- Added `PromptIdentity` and `CacheIdentity.derive()` as standalone trusted-context contracts. Prompt ID/version is mandatory; no prompt registry, default version or production policy provisioning exists.
- The identity binds the authenticated team ID, explicit prompt identity, current routing strategy and allowed-provider set, exact trusted provider/model target, original routing model, canonical effective payload from `build_payload()`, allowed input guardrail policy version, clean input PII policy identity and Stage 5.5 output-protection identity. API-key ID/credential, response, raw prompt logging and provider headers are excluded.
- The shared `RoutingPolicy` contract has no independent version field; its effective fields are included directly. A future versioned routing source must bind its version as well. A trusted `ResolvedTarget` is caller-supplied and does not prove which target actually succeeded; cache population after fallback must use the successful `ExecutionResult` attempt.
- The identity builder re-evaluates the effective clean request against the supplied guardrail snapshot using Stage 5.3's existing extraction, normalization and literal-match primitives. This prevents an allowed decision for request A from authorizing blocked request B. `GuardrailInputDecision` has no request fingerprint, so this establishes content/policy consistency, not proof of which request was historically evaluated.
- A non-`auto` requested model must exactly match the resolved target model. Gemini and Groq both route through the same shared `ProviderTransport`/`build_payload()` path; no adapter-specific request transformation was found.
- Only non-streaming requests without nonempty tool definitions/call history, any tool choice, or tool-result messages and with a clean, allowed input decision are eligible to produce an identity. Explicit empty tool arrays remain in the canonical provider payload. Any input PII finding (including masked input) and any rejected/missing/mismatched trusted context fails closed. Output PII findings still require a later response-population eligibility gate.
- Canonical JSON sorts object keys, preserves array order and exact text/Unicode, rejects malformed Unicode, non-finite numbers, unsupported values, cycles and deep/oversized structures. Integer and floating-point representations remain distinct (`1` vs `1.0`); `-0.0` differs from `0.0`. Explicit null/omitted `None` fields collapse under the shared transport's `exclude_none`, while explicit empty arrays remain represented. Canonical encoding is bounded at 512 KiB, 131,072 nodes and depth 128. The protected request is revalidated against Stage 5.4's 256-message, 64 KiB aggregate-text and 64 KiB tool-text limits; initial HTTP parsing remains outside those bounds.
- Stage 5.6 proposed `namespace:cache:{team:<team_id>}:completion:<sha256>` but did not use Redis. Stage 5.7 adds that exact resource to the validated key allowlist and implements standalone storage; it remains disconnected from public gateway lookup/population.
- This stage does not perform cache lookup/population, create cache entries, establish cache eligibility, infer personalized/evaluation workloads, call providers, mutate Redis/RPM/financial state, alter routing, or activate public enforcement. SHA-256 is not encryption or authorization. TTL, entry format, production namespace and lifecycle integration remain unapproved.

## Stage 5.5 standalone non-streaming output protection (current implementation; restricted-topic scope unresolved)

- Added `protect_response()` for trusted team-bound, non-streaming `ChatCompletionResponse` values. It requires the validated request context and reuses the Stage 5.4 PII policy, detector, JSON escape handling, overlap resolution and placeholders.
- Scans every choice separately: assistant content, tool-call IDs/names/arguments, finish reasons, response ID and model. Usage and non-sensitive response metadata are preserved; provider-only refusal/extra fields are discarded by the existing normalizer and are not represented in the client response schema.
- MASK is limited to ordinary free text. Tool-call fields and structured JSON/schema-constrained content are rejected rather than transformed. Parseable JSON is conservatively treated as structured; duplicate object keys, nonstandard/non-finite JSON numbers, malformed tool arguments, malformed requested JSON and malformed JSON-shaped text fail closed. JSON object mode requires an object root; inner JSON Schema validation is not implemented.
- Request context is fully revalidated within Stage 5.4's request bounds and snapshotted with the response before asynchronous policy resolution. Direct result construction rejects conflicting request/context metadata. A future gateway must pass the actual request associated with the provider response; the provider transport can override the requested model with its trusted resolved model, and standalone validation does not prove provenance.
- Results own immutable serialized response bytes, return schema-validated defensive copies, recheck all policy-enabled categories after masking, and expose no deliverable response on rejection/failure.
- Provisional standalone output bounds: 64 choices, 256 total tool calls, 64 KiB aggregate UTF-8 text, 32 KiB tool text and 128 KiB serialized response. The request context also uses the Stage 5.4 bounds (256 messages, 64 KiB aggregate text, 64 KiB tool text). Initial HTTP/provider response parsing and buffering are outside these bounds; no truncation occurs.
- Material policy limitation: `EvaluationPolicy.blocked_topics` and Stage 5.3 authorize input evaluation only. No output-topic policy or authorization was found, so output restricted-topic evaluation is not implemented. This is not semantic moderation.
- No ChatService, provider, accounting, RPM, Redis, cache, public HTTP/SSE or streaming integration was added. Provider usage evidence is preserved; rejection does not undo expenditure and must not cause provider replay/fallback. Guarded streaming must be gated before provider execution until a safe delivery contract exists. Rejected/failed output and PII findings remain proposed cache-ineligible; cache hits would require output protection. These cache rules are not implemented. Public accounting remains disabled.

## Stage 5.4 standalone PII protection (current implementation)

- Stage 5.4 adds deterministic standalone PII detection and masking/rejection contracts.
- Supported categories are email, telephone, Luhn-valid payment-card candidates and Verhoeff-valid Aadhaar-like candidates.
- Findings retain category, bounded original-text span, validated safe field location and source length; raw detected values are not stored. Overlap components are merged to protect their full union.
- MASK and REJECT policies are trusted immutable contracts.
- Message content may be masked in the standalone protected request.
- Model and tool identifiers, assistant tool-call IDs, tool-result `tool_call_id`, named tool-choice names, tool arguments/definitions and response-format schemas are scanned and rejected rather than masked when findings occur.
- Provider-bound extraction follows the request schema/transport payload; only free-text message content is maskable.
- The async team-bound PII resolver uses the same asynchronous boundary as Stage 5.2 while remaining a separate policy type; the Stage 5.2 evaluation adapter wraps a synchronous store lookup. Missing, invalid, unavailable and cross-team policy fails closed.
- Processing enforces 256 messages, 64 KiB combined supported text and 64 KiB tool text using UTF-8 bytes; initial HTTP parsing remains outside the standalone bounds.
- Masked output is reconstructed through request-schema validation, re-scanned against every enabled category and rejected if it exceeds limits or remains sensitive. Results keep an immutable serialized snapshot and return validated defensive copies.
- Stable PII transformation identity binds configuration and explicit detector/masking semantics versions; changes to detection or placeholders require a version bump. Stage 5.6 consumes this identity standalone but does not integrate a cache lifecycle or enforce cache eligibility.
- No PII gateway activation, PII cache, public HTTP mapping or output guardrail gateway activation exists. Standalone non-streaming output PII protection is implemented separately in Stage 5.5.
- Public accounting remains disabled.

## Stage 5.3 standalone input guardrails

- Added standalone deterministic blocked-topic evaluation for accepted text, tool names, tool descriptions, parameters and tool arguments.
- Reuses immutable `GuardrailPolicySnapshot` and resolver contracts.
- The evaluator is standalone: it does not call providers, RPM, Redis, financial accounting or public gateway routes.
- Exact matching uses NFKC/casefold/whitespace normalization and escaped literal phrases.
- The schema is text-only; content-part arrays and multimodal input remain unsupported.
- Oversized input is rejected rather than truncated.
- Escaped literal matching, UTF-8 byte bounds and provider-bound text extraction are source-implemented; public gateway enforcement is not active.
- Public enforcement and exact literal-matching public contracts remain pending.

## Stage 5.2 trusted guardrail policy contracts (current implementation)

- Stage 5.2 adds immutable guardrail policy snapshots and server-side resolver contracts only.
- Existing `EvaluationPolicy.blocked_topics` can be adapted into a team-bound normalized snapshot.
- Missing, explicitly empty and unavailable policies are distinct.
- Policy identity is derived from team, source version, normalization mode and normalized restrictions.
- The process-local `EvaluationPolicyStore` remains non-durable and must not be treated as a global policy identity source.
- No blocked-topic rejection, PII detection, output guardrail, cache, streaming guardrail or public policy activation was added.
- Production financial activation remains disabled.

## Stage 5.1 guardrail and cache architecture (proposed)

- Stage 5.1 is documentation-only. No guardrail, cache, moderation or PII source code is implemented.
- The repository has no organizer-approved Stage 5 substage or implementation contract.
- Proposed Stage 5.2 scope is trusted policy contracts and blocked-topic normalization; it remains pending developer approval.
- The proposed architecture preserves team isolation, exact-match caching, provider-independent policy versions and existing Stage 4 financial/cancellation guarantees.
- Streamed guarded responses are unsupported until a complete-buffering or incremental-inspection contract is approved.
- Proposed 300-second cache TTL and 64 KiB entry bound are engineering recommendations, not approved defaults.
- RPM precedes input guardrails for authenticated schema-valid requests; trusted evaluation cache bypass skips lookup/population but not authentication, RPM, guardrails or accounting.
- Public financial enforcement, live Gemini/Groq usage verification and other Stage 4 operational gates remain unchanged.

## Stage 4.10 source gateway integration (current implementation)

- **Source integration: IMPLEMENTATION PRESENT, INDEPENDENT REVIEW PENDING.** The authenticated chat route now has an injection seam for ordered RPM admission and an enforcement seam that prevents accounting-free static chat fallback.
- **Production bootstrap: DISABLED.** `accounting_enforcement_active=False`; no normal-team limits or provider/model eligibility are inferred.
- **RPM scope:** admitted once after authentication and trusted JSON/chaos validation, keyed by `AuthenticatedTeam.key_id`. Retries and fallbacks do not add another client RPM admission.
- **Financial scope:** routed actual provider invocations use the existing executor accounting dependency, independent reservation/IN_FLIGHT ownership and Stage 4.7/4.8 reconciliation. Synthetic and circuit-denied candidates remain unreserved.
- **Streaming:** existing owned-stream and usage-only evidence contracts are unchanged. `[DONE]` is not settlement evidence.
- **Insufficient budget:** temporarily uses safe `503/accounting_unavailable`; the dedicated `402/budget_exhausted` organizer contract remains pending confirmation.
- **Streaming cancellation closure:** actual Redis ASGI coverage verifies one RPM admission, confirmed IN_FLIGHT authorization, cancellation after provider iteration begins, no unsafe release, zero settled balance, retained held liability and zero live circuit permits.
- **Operational gates:** normal-team billing provisioning, durable recovery authority, restricted ingress verification, source-enforced provisioning authorization, trusted pricing, approved provider/model eligibility and live streaming usage verification remain mandatory outside source integration.

## Stage 4.9 evaluation policy provisioning (current implementation)

- **Source-level status: IMPLEMENTATION PRESENT, INDEPENDENT REVIEW PENDING.** Stage 4.9 validates the existing evaluation `rpm`, `budget_inr`, and `blocked_topics` fields and creates an isolated Redis team-budget state before issuing the evaluation API key.
- **Authorization boundary:** `ENABLE_EVAL_HOOKS=true` enables the route but is not authentication. The retained trust assumption is external deployment-ingress restriction of the unauthenticated provisioning endpoint. The gateway does not authenticate or verify the provisioner.
- **Provisioning sequence:** create the auth team, store the immutable process-local evaluation policy, install the optional trusted routing policy, create-only initialize the team budget in Redis, then issue the key. A missing Redis foundation, collision, Redis failure or ambiguous initialization prevents key delivery.
- **Conservative compensation:** partial provisioning disables the team, revokes an already-issued key if needed, and removes only local policy/routing state. It never deletes a budget hash or releases held/settled liabilities. Ambiguous initialization and existing state require reconciliation; Stage 4.9 does not adopt or reset existing state.
- **Financial and policy limits:** budget INR is exact to paise and converted to integer accounting units by Python. Zero budget remains a valid zero limit, not unlimited access. Team IDs and keys remain isolated. The existing contract has no token cap or budget period.
- **Request-time enforcement:** PUBLIC CHAT RPM ADMISSION, budget reservation, and accounting error mapping are not implemented in Stage 4.9. `accounting_enforcement_active` remains false. Evaluation key issuance must not be reported as financial enforcement.
- **Operational gate:** live Gemini/Groq streaming usage compatibility remains separately unverified and is mandatory before any provider/model accounting activation in Stage 4.10.

## Stage 4.8 standalone streaming accounting (current working tree)

### Acceptance status

- **Source-level implementation: ACCEPTED for source Git checkpoint.** No demonstrated source-level financial correctness defect remains unresolved in this review; unsupported evidence retains liability rather than authorizing release or duplicate settlement.
- **Live Gemini/Groq streaming usage compatibility: PENDING.** Compatibility must be verified separately for each provider/model before accounting is enabled for that target in Stage 4.10.
- **Production financial enforcement: NOT READY.** Public enforcement remains disabled; production acceptance also requires the provider/model gates and durable financial recovery controls.

Stage 4.8 extends the standalone `ResilienceExecutor` accounting path to streaming attempts. Every actual provider stream is authorized after routing and circuit admission and before the lazy adapter iterator is advanced; retries and fallback receive separate authorizations. Internally requested usage is added to a copied request and hidden from callers who did not request it. Settlement accepts exactly one complete usage-only chunk after a finish marker and clean provider termination. Missing, partial, inline, pre-terminal, duplicate, malformed, or unsupported usage retains the reservation as UNCERTAIN; repeated cumulative snapshots are not summed. An SSE `[DONE]` marker denotes output-stream completion only and does not attest financial settlement.

Gemini and Groq adapters use the same transport normalizer, which retains only prompt, completion and total token counts. Mock transport tests establish the implementation's supported wire shape, not either provider's live usage or billing contract. Before Stage 4.10 enables accounting for any provider/model, operational acceptance must verify that target's usage request and stream evidence contract; otherwise that target must remain ineligible for accounting-enabled calls. Provider-reported usage remains modeled evidence, not invoice proof. Historical records are capped at 1,024 and have no financial TTL. Unsupported formats retain UNCERTAIN holds; repeated cases can accumulate held balance and historical records until trusted reconciliation, potentially exhausting record capacity and blocking new reservations. Holds must not be automatically released or evicted to relieve that pressure. Public gateway accounting, including public streaming accounting, remains disabled. Stage 4.9 adds evaluation provisioning of Redis budget state only and does not add public chat financial enforcement. Stage 4.7 accepted baseline: 959 passing tests. The final independent review passed the Redis-enabled suite (**993 passed, 1 existing Starlette warning in 30.50s**), including **15 actual Redis integration tests**; Redis PING was `PONG`, pip check and Ruff passed, and no provider call, paid service, commit or push occurred.

## Stage 4.7 standalone usage reconciliation (accepted baseline)

The Stage 4.7 work was preserved on the dirty accepted-baseline worktree. The independent Stage 4.6 authorization reconstruction defect was reproduced and corrected. Identity-bound weak issuance accepts only the actual receipt issued from a trusted confirmed NEW transition; direct, copied, reconstructed, consumed and concurrently reused objects do not authorize another call. No commit or push was made.

Stage 4.7 adds internal IN_FLIGHT -> SETTLED and IN_FLIGHT -> UNCERTAIN transitions and trusted late UNCERTAIN -> SETTLED. The original pricing snapshot and provenance remain distinct from reconciliation provenance. Usage evidence is captured before financial arithmetic; complete validated provider-reported prompt and completion counts determine exact modeled cost. One generation-fenced Redis CAS removes the original hold and adds the full actual amount. Overdrawn available balance can be negative and blocks new reservations. UNCERTAIN retains the hold, and identical settlement replay is idempotent. Ambiguous replies do not trigger blind replay or automatic release. Real Redis tests use isolated namespaces and confirm exact cost, late settlement and concurrent idempotency.

Final implementation review corrected full-state validation for exact SETTLED actual-cost evidence, 20-billion total-token bounds, reconciliation provenance and lifecycle identity fields. The standalone adapter now creates stable 128-bit settlement and UNCERTAIN evidence identities, rejects settlement or UNCERTAIN reconciliation before execution ownership is established, and remains idempotent across replay. Cancellation after settlement reconciliation also attempts bounded UNCERTAIN preservation.

The standalone executor attempts reconciliation for each actual completion before retry or fallback. Provider failure, cancellation and expired execution deadlines use a separate bounded five-second cooperative cleanup allowance. If a provider failure's UNCERTAIN transition cannot be confirmed, retry and fallback stop and the executor surfaces `ExecutionAccountingError`; possible liability remains held. Cancellation and deadline outcomes continue to propagate distinctly. Stage 4.8 adds standalone accounting-enabled streaming. Stage 4.9 may provision an evaluation team's Redis budget state, but public gateway enforcement remains disabled and evaluation requests are not financially checked at chat time. Provider-reported usage is not verified invoice data. Redis AOF and the 1,024-record historical cap are not a durable financial ledger or archival design.

## Stage 4.6 provider attempt accounting

Implemented as a standalone lifecycle and executor dependency; public gateway accounting and usage settlement remain disabled. The recovered partial implementation was retained and completed. `BudgetAttemptAccounting` generates independent attempt and operation identities, computes the exact estimated cost, reserves it against the team state, and only returns a permit after a newly confirmed generation-fenced RESERVED -> IN_FLIGHT transition. Existing reservation or IN_FLIGHT evidence does not authorize provider invocation.

The standalone `ResilienceExecutor` accounting dependency runs after routing authorization and circuit admission but before adapter I/O. It blocks missing/mismatched pricing, insufficient budget and ambiguous state. Circuit-open candidates and synthetic chaos do not reserve funds. Accounting failures are not provider failures and do not update provider circuit health. Stage 4.6 rejected accounting-enabled streaming; Stage 4.8 adds its standalone streaming lifecycle. Cancellation or timeout after IN_FLIGHT retains possible liability; no automatic release or settlement was part of Stage 4.6.

The existing `BudgetReservationService` transition CAS now uses an exact lifecycle mutation for IN_FLIGHT and RELEASED records. It preserves historical evidence, subtracts exact held units for release in Python, excludes RELEASED amounts from held-sum validation, and rejects stale generations and conflicting identities. The 1,024-record bound applies to live reservation records and is not premature retirement.

Final Stage 4.6 verification at the dirty implementation worktree: Redis PING remained `PONG`, `pip check` found no broken requirements, Ruff formatting checked 105 files, Ruff lint passed, and Redis-enabled pytest reported 916 passed with the existing Starlette warning. The accepted clean HEAD baseline separately reported 901 passed and 8 skipped. The new actual Redis lifecycle test passes on the local Redis 7.4.12 service with isolated UUID namespaces. No provider call, paid service, commit or push occurred.

Independent review corrections bind execution authorization to the authenticated team, actual target, immutable reservation record and modeled amount. The authorization object is one-use and rejects mismatched or reused objects; Redis IN_FLIGHT transition evidence remains the authoritative cross-executor gate. Python remains the only monetary calculation layer. The lifecycle Lua script validates canonical status, identity and CAS fields but performs no monetary arithmetic or floating-point conversion.

## Stage 4.5 standalone atomic budget reservation

Final engineering review at unchanged HEAD `33a9aa4` reproduced three defects before correction: CAS retry could reserve into a replacement generation; mutation of nested financial values after request construction could bypass validation; and duplicate record-field arguments could overwrite the attempt record inside the script's multi-field `HSET`. The service now snapshots and revalidates request values before the first await, pins the initial accounting generation across confirmed conflicts, and rejects malformed Lua argument/field layouts before writing. Canonical record serialization now validates its generation, version and size. Focused regressions also cover a successful mutation followed by a lost reply or cancellation, corrupted attempt/operation mappings, concurrent initialization, hostile Decimal context, exact cumulative/version boundaries, and capacity at 1,023/1,024 with duplicate evidence still available. These unit tests simulate Redis commands; they are not evidence of actual Lua execution.

Docker remains unavailable at `npipe:////./pipe/dockerDesktopLinuxEngine`, so the now three new opt-in budget integration tests remain skipped. The hot path reads and validates up to 1,024 records per team, giving linear transfer and parsing work per reservation. The local record checks cannot detect self-consistent but unauthorized financial history; an external durable authority and reconciliation are still required. Post-review checks found no broken requirements; Ruff format checked **105 files**, Ruff lint passed, full pytest reported **901 passed, 8 skipped, 1 existing Starlette warning in 42.82 seconds**, and `git diff --check` passed with line-ending notices. The eight skips are five earlier plus three Stage 4.5 opt-in real Redis tests, not Redis execution evidence. No provider call, paid service, commit, push or Stage 4.6 work occurred.

Accepted preflight at clean HEAD `33a9aa4`: **880 passed, 5 skipped opt-in real Redis tests, 1 existing Starlette warning**. Stage 4.5 adds `TeamBudgetState`, `ReservationId`, `ReservationRequest`, immutable `ReservationRecord`, `ReservationDecision` and `BudgetReservationService`. Explicit trusted initialization creates one team hash only when absent; same-limit replay preserves held and settled values. Reservations are RESERVED-only and disconnected from providers, evaluation provisioning and public HTTP. Exact Python integer money uses `10^-24` INR units, cumulative nonnegative fields through `10^60 - 1`, signed available balance, version through `10^18 - 1`, and a 1,024-record live cap. A CAS script compares full team state and identity, then uses one multi-field `HSET` for held amount, version, count and attempt/operation records. A lost mutation reply is ambiguous and does not authorize execution. Redis absence cannot prove authorized first provisioning without a durable external authority; no automatic recreation occurs during reservation.

The initial implementation's deterministic scripted Redis tests exercised initialization, exact boundary and zero-cost admission, negative available balance, duplicate/conflicting identities, team isolation, bounded CAS contention, corruption, timeout, connection loss and cancellation. Its two new opt-in real Redis tests covered intended Lua concurrency, duplicate operations, large integer-string money, team isolation, missing/wrong-type/malformed state, stale CAS and no TTL when a local Redis service is available. The Docker check failed: `npipe:////./pipe/dockerDesktopLinuxEngine` was absent, so neither executed against Redis. The initial full local run reported **889 passed, 7 skipped, 1 existing warning in 29.32 seconds**; the review above adds a third opt-in budget integration test. No provider call, paid service, commit, push or Stage 4.6 work occurred.

## Stage 4.4 exact token and INR cost accounting

Final engineering review at unchanged HEAD `9a13618` reproduced one direct-construction defect: `EstimatedRequestCost` accepted invalid token, source and cost field types. The immutable result now checks these types and the three permitted source labels; the factory continues to compute the cost from the same token estimate and pricing snapshot. Deterministic regressions also cover exact monetary maximum and adjacent units, integer and string subclasses, hostile Decimal subclasses, mutated usage and all relevant Decimal traps. Reviewed per-attempt and estimated bounds, fixed diagnostics, and canonical storage; no other arithmetic defect was reproduced. The pricing snapshot is not yet bound to an actual provider invocation or durable tariff version. The accounting-specific 10-billion-token usage limit is a local software bound; missing, unsupported or inconsistent usage will require uncertain-liability handling rather than zero release in future reconciliation.

Post-review verification: `pip check` found no broken requirements; Ruff format checked **102 files**; Ruff lint passed; full pytest reported **880 passed, 5 skipped, 1 existing Starlette warning in 18.81 seconds**; and `git diff --check` passed with line-ending notices. The five skipped tests are opt-in real Redis integration tests, not Redis success evidence. No provider or Redis call, commit, push or Stage 4.5 work was performed.

Accepted preflight: HEAD `9a13618`, clean worktree, **850 accepted passing tests**, five skipped opt-in real Redis tests and one existing Starlette warning. Inspected contracts confirm 1-billion estimated input and output-token limits, INR 1-billion-per-million price maxima with 18 fractional digits, and an unbounded normalized provider `TokenUsage` whose total need not equal its parts. Stage 4.4 adds exact immutable per-attempt cost units at `10^-24` INR scale, canonical bounded decimal-string storage, a trusted immutable pricing snapshot, and separate estimated and actual modeled cost interfaces. It does not add financial storage, reservation, settlement or public enforcement. Actual usage above the accounting-specific 10-billion-per-field ceiling or with an inconsistent total fails safely; no usage is inferred from response text or estimates. The existing Docker Linux-engine blocker still prevents real Redis verification; this stage makes no Redis request or provider call.

Codex's post-implementation verification found no broken requirements; Ruff format checked **102 files**; Ruff lint passed; full pytest reported **877 passed, 5 skipped, 1 existing Starlette warning in 20.59 seconds**; and `git diff --check` passed with line-ending notices. Nine changed or untracked files were scanned; five Markdown files decoded as UTF-8 without BOM or null bytes, and the limited credential-pattern scan matched zero files. The 27 new passing unit tests cover exact conversions, bounds, pricing, estimated and actual usage, context independence and consistency with routing cost. No commit, push or Stage 4.5 work occurred.

## Stage 4.3 atomic per-key RPM admission

Final engineering review found three source-level gaps in the Stage 4.3 Lua script: missing exact `KEYS`/`ARGV` count checks, possible fractional-score Retry-After truncation, and no check that `EXPIRE` succeeded after insertion. The script now checks counts and time bounds before mutation, rejects pre-existing histories above 10,000 members, rounds the Lua delay upward, and returns invalid admission if expiration does not succeed. A deterministic repository regression reproduced acceptance of an admission with a mismatched RPM; the repository now rejects it with a fixed invalid-response error. Added direct-contract and opt-in actual-Lua regressions cover numeric subclasses, resource key rejection, malformed state, exact 60-second boundaries and fractional delay. Actual Redis behavior remains unverified because the Docker Linux engine is unavailable. A failed command after `ZADD` can still leave an orphaned member without a TTL; the outcome fails closed and later admissions still count the member until age-based pruning. Final post-edit verification is reported in the review response.

Accepted preflight: HEAD `075c41e`, clean worktree, **806 accepted tests**, one skipped opt-in real Redis test and one existing Starlette TestClient warning. Stage 4.3 adds immutable `RatePolicy`, `RateRequestId` and `RateAdmission` contracts, a Redis sorted-set Lua admission script, a repository using the accepted application-scoped `RedisFoundation`, and a service bound to authenticated `key_id`. It does not wire chat HTTP enforcement or create another Redis client. Scripted-reply unit tests validate Python contracts; they are not actual Lua execution evidence. New opt-in real Redis tests use isolated UUID namespaces for sequential, concurrent, duplicate, TTL, boundary, policy-reduction and key-isolation checks.

The Docker Linux engine remains unavailable at `npipe:////./pipe/dockerDesktopLinuxEngine`; no real Redis rate test has been executed or counted as passed. After approved command execution resumed, the preliminary full suite reported **847 passed, 3 skipped, 1 existing Starlette TestClient warning in 23.54 seconds**. The three skips are the accepted real Redis foundation test and two new opt-in rate-script tests. Ruff lint passed, and `git diff --check` passed with line-ending notices. Final post-edit gates and the limited content scan are reported separately. No live LLM request, paid service, commit, push or Stage 4.4 work occurred.

## Stage 4.2 Redis infrastructure foundation

Final engineering review reproduced and corrected five bounded-contract defects: the effective Redis pool received the synchronous retry class, direct `RedisOptions` bypassed validation, malformed activation settings exposed their input in Pydantic diagnostics, UTF-8 script arguments could exceed the declared byte limit, and direct `RedisKey` accepted unreserved resource layouts. Deterministic regressions now check the effective async retry object and one-call failure behavior, direct and environment validation, strict key shapes, script bounds and cancellation, and concurrent closure. Installed `redis-py 7.4.1` was inspected: the effective connection uses `redis.asyncio.retry.Retry` with zero retries, `retry_on_timeout=False`, two-second socket timeouts, a 16-connection pool, RESP2 and client-owned pool closure. Docker daemon access remained unavailable; no real Redis test was executed. The review's preliminary full suite reported **806 passed, 1 skipped, 1 existing Starlette TestClient warning**; final post-edit gates are reported in the review response. The following 781-test implementation record remains historical Stage 4.2 evidence.

Implementation at accepted HEAD `2fd474d` preserves the four uncommitted Stage 4.1 documentation files. Official `redis-py` 7.x is added to the base dependencies. The optional, disabled-by-default Redis foundation validates protected connection settings, builds versioned keys from trusted identifiers, owns one lifespan client when enabled, checks connectivity with `PING`, and executes bounded trusted Lua scripts. Definite `NOSCRIPT` triggers one reload and retry; timeout or connection loss does not replay a possibly applied mutation. The gateway's public chat path still has no RPM or financial accounting enforcement, and bootstrap readiness remains bootstrap-scoped.

Deterministic tests cover strict configuration, fixed secret-safe errors, key namespace and identifier rejection, matching team hash tags, owned and external client closure, failed startup cleanup, cancellation, response validation, `NOSCRIPT` recovery and no replay after ambiguous failure. The real Redis integration test uses an isolated UUID namespace, short TTL and explicit opt-in; it skips by default. The Docker CLI exists but the Docker daemon was unavailable at the named pipe, so no real Redis result is claimed. Final command results are recorded below after verification.

**Stage 4.2 verification:** project-local editable installation succeeded with `redis-py 7.4.1`; `pip check` found no broken requirements; Ruff format reported **95 files already formatted**; Ruff lint passed; full pytest reported **781 passed, 1 deliberately skipped real Redis test, and the existing Starlette TestClient deprecation warning in 17.65 seconds**. `git diff --check` passed with Git line-ending notices. Docker Compose config parsed successfully. All five changed Markdown files decoded as UTF-8 without BOM or null bytes; a limited credential-content scan across 18 changed and untracked files matched zero files. No live provider calls, real Redis request, paid service, commit, push, or Stage 4.3 work occurred.

## Stage 4.1 budget and rate-limiting architecture

Preflight at accepted commit `2fd474d`: clean worktree and **752 previously accepted tests** with one existing Starlette TestClient deprecation warning. Stage 4.1 inspected the current authentication, chat, routing, resilience, provider usage, evaluation provisioning, settings and documentation contracts. It creates [docs/BUDGET_ARCHITECTURE.md](docs/BUDGET_ARCHITECTURE.md) and updates only architecture/status/decision documentation. The design maps M3 requirements to proposed per-key RPM, per-team INR/token policies, exact price arithmetic, atomic holds, attempt lifecycle, usage reconciliation, streaming and evaluation provisioning. No production behavior or dependency changed.

The key findings are: `AuthenticatedTeam.key_id` supports per-key isolation; current `authorize` and `on_attempt` do not support financial settlement; `TokenUsage` can be absent and has no billing guarantee; the default estimated output limit is not forwarded as a provider generation limit; and the executor deadline begins after HTTP authentication and request planning. Current price/token bounds can yield an INR 2 trillion estimated attempt, so a 64-bit nano-INR Redis counter is unsafe. Proposed fixed-scale decimal strings and fail-closed Redis CAS avoid Lua money arithmetic. Zero budget, missing policy, uncertain usage, crash recovery, provider billing semantics, and budget periods are specified as proposed decisions or open organizer questions, not implemented features.

Verification after documentation reconciliation: `git diff --check` exited 0 with Git line-ending notices only; `git status --short` listed exactly the four Stage 4.1 Markdown files; full pytest reported **752 passed, one existing Starlette TestClient deprecation warning in 38.95 seconds**. All four changed Markdown files decoded as UTF-8 without BOM or null bytes. A limited credential-content pattern scan across all four files found zero matches. No live provider call, Redis installation, dependency change, Stage 4.2 implementation, commit or push occurred.

## Stage 3.10 final engineering review

The documented module-level `app = create_app()` was confirmed to have no routing inputs: it created routing resources but used the legacy static resolver. `ROUTING_CONFIG_FILE` now provides a strict, operator-owned JSON activation path for the ordinary Uvicorn command. The file requires explicit evaluation provider permissions and exact decimal profile strings; the example values are synthetic demonstrations. Tests with environment settings and mock upstreams exercise cheapest, fastest and quality evaluation routing and chaos without editing Python source. Enabled evaluation provisioning without trusted routing now fails with 503; prior Stage 2 behavior is available only through explicit `legacy_eval_compat=True` in trusted fixtures.

A controlled generated-ID collision reproduced evaluation provisioning overwriting a pre-existing routing policy. Provisioning now checks the routing slot before installation and removes it during compensation only when installation was begun. A partial store that raises remains eligible for cleanup; cross-repository state is still not atomic. Startup rejects unregistered allowlist providers in the operator file with a fixed diagnostic while preserving externally supplied HTTP client ownership. The executor deadline starts after HTTP authentication and ChatService planning. Local team activity and policy are rechecked per invocation; post-authentication key revocation is not continuously revalidated by the current repository interface.

Additional focused tests cover module-level application construction from the operator environment, exact Decimal parsing, duplicate and malformed configuration, a partial routing store failure, cancellation during routing installation, credential-response send cancellation with routed cleanup, concurrent ordinary and chaos requests, and safe attempt-observer behavior. A controlled clock reproduced successful completion after the executor deadline when a trusted attempt observer consumed time; successful completion now checks the deadline after observer work. A prior non-retryable provider error remains the primary error. Existing Stage 2 evaluation fixtures explicitly request the legacy compatibility path while retaining their original behavioral assertions; the ordinary module-level app does not opt into that path.

Final review verification after source and test edits: `pip check` found no broken requirements; Ruff format check reported **86 files already formatted**; Ruff lint passed; full pytest reported **752 passed, one existing Starlette TestClient deprecation warning in 16.62 seconds**; `git diff --check` exited 0 with Git line-ending notices only; and `git status --short` showed the 24 Stage 3.10 files. All changed Markdown decoded as UTF-8 without BOM or null bytes. A limited credential-content pattern scan of all 24 changed and untracked files found zero matching files. No live provider request, commit, push or Stage 4 work occurred.

## Stage 3.10 gateway integration (implementation awaiting independent review)

Final local verification after source edits: `pip check` reported no broken requirements; Ruff format check reported **84 files already formatted**; Ruff lint passed; full pytest reported **722 passed, one existing Starlette TestClient deprecation warning in 21.17 seconds**; `git diff --check` exited 0 with line-ending notices only; and `git status --short` showed only the 18 Stage 3.10 files. The tests include a controlled policy-change-during-discovery regression (safe 503 without a provider call) and failure-time request-local attempt evidence. All changed Markdown decoded as UTF-8 without BOM or null bytes. A limited credential-content pattern scan of all 18 changed and untracked files found zero matching files. No live provider call, commit or push occurred.

Preflight used accepted commit `d624856`, a clean worktree, and 697 passing tests with the existing Starlette TestClient deprecation warning. Stage 3.10 connects trusted team routing policies, candidate discovery, cheapest/fastest/quality ranking, the shared resilience executor and circuit breaker, and request-local chaos authorization to the authenticated `POST /v1/chat/completions` route. The existing normalized JSON and owned SSE response paths remain in use. App startup creates the routing resources once and shares the existing HTTPX client; it performs no provider request. Bootstrap readiness still attests only to bootstrap.

Trusted `create_app` injection supplies routing policies, model profiles and an optional evaluation-team routing policy. This stage adds no public policy administration and no environment parser for numeric metadata. The default application retains its prior static resolver behavior when no trusted routing configuration is supplied. In routed mode a team without a policy receives a safe 503. Registered explicit models remain pinned; `auto` and unknown model IDs use the authenticated team's ranked policy. Missing strategy metadata excludes an auto candidate, while explicit pinning still requires discovery eligibility and capability support. Profile values in tests are synthetic and do not represent production prices, latency or quality.

The routed path rechecks team activity, policy equality and candidate identity before each actual invocation. Retry, fallback, deadline and circuit decisions remain executor-owned. Request-local synthetic evidence is separate from actual attempts; successful and failed completions and stream finalization expose safe actual attempt snapshots internally, not in the public OpenAI response. Neither evidence type is durably persisted. The authorization callback is a local snapshot check, not a financial reservation or distributed revocation guarantee.

Public chaos parsing uses raw ASGI headers, authenticated identity and evaluation policy membership. Malformed directives return 400, disabled or unauthorized directives 403, and missing credentials the existing 401. A valid directive only skips an authorized provider in that request. Evaluation-team provisioning installs an optional trusted routing policy before issuing the key and removes it during existing bounded compensation. That in-memory, multi-repository compensation is not transactional.

Mock HTTP integration tests exercise all three strategies, policy restrictions, explicit and unknown models, capability filtering, rate-limit and server retries, injected backoff, timeout and connection fallback, circuit opening and HALF_OPEN recovery, deadline, chaos, and routed SSE. The local Uvicorn socket regression exercises incremental routed SSE with a mock upstream. No live Gemini/Groq request or deployed production check was performed. The latest full suite before documentation edits reported **720 passed, one existing warning**. Final lint, format, dependency, diff, encoding and content-scan results are recorded in the final Stage 3.10 verification entry below when run.

## Stage 3.9 final chaos engineering review

Review began with the uncommitted Stage 3.9 implementation and **689 passing tests**. Deterministic pre-correction tests reproduced four defects: an ordinary evidence-observer exception masked a previous normalized provider failure; observer work could expire the deadline without being rechecked before a no-candidate error; a direct `ExecutionStream` factory could put arbitrary data into its public synthetic evidence snapshot; and a whitespace-padded chaos header name was treated as absent. Minimal corrections isolate ordinary observer exceptions behind a fixed safe log event, preserve cancellation, recheck the deadline after observation, validate public stream evidence snapshots, and reject whitespace-padded chaos names. Provider adapters, circuit breaker state transitions, and production ChatService were not changed.

Focused regressions now cover mixed-case duplicate headers, direct metadata validation, evaluation membership under concurrent requests, observer success, ordinary failure, cancellation and deadline expiry, original provider-failure precedence, one event for multiple models of the injected provider, active HALF_OPEN probe ownership, and terminal stream failure with retained synthetic evidence and no success record. Existing tests continue to cover normal versus chaos concurrency, separate chaos targets, explicit model pinning, zero real attempts for a synthetic skip, actual alternative authorization, retry and deadline behavior, and streaming early closure. The synchronous trusted observer must return promptly; the executor cannot preempt a callback that never returns. Public HTTP enforcement and durable audit emission remain Stage 3.10 work.

Review verification through the approved local path: focused executor suite **88 passed**; pip check **no broken requirements**; Ruff format check **82 files already formatted**; Ruff lint **all checks passed**; pytest **697 passed, one existing Starlette TestClient deprecation warning** on two full runs; `git diff --check` **exit 0** with Git line-ending notices only. `git status --short` listed only the nine Stage 3.9 files named in the implementation entry. All four edited Markdown files decoded as UTF-8 without BOM or null bytes. A limited content-pattern credential scan across all nine files, including untracked source, found no matches. The previously blocked checks completed during this review.

## Stage 3.9 request-scoped chaos injection

Preflight at accepted commit `6ca171d`: clean worktree and developer-accepted **672 passing tests** with one existing Starlette TestClient deprecation warning. Stage 3.9 adds an exact, bounded `X-Tomato-Chaos: fail-provider=<registered-provider>` parser, an explicit evaluation identity boundary, an immutable request-local directive and safe synthetic-failure evidence. The parser rejects malformed, duplicate, combined, oversized and unknown-provider values with fixed errors. The authorization boundary requires enabled evaluation hooks, a trusted authenticated team and its membership in the application-owned `EvaluationPolicyStore`; no public route invokes it yet.

The standalone `ResilienceExecutor` skips the named provider across all its models in an authorized ranked plan. It does not call the injected adapter, authorize a nonexistent invocation, acquire a circuit permit, wait for backoff or count a real attempt. It does not mutate the registry, plan, request, policy or circuit breaker. The first real alternative remains sequence one; an explicit pinned model has no substitute. Results and owned streams expose one immutable synthetic event separately from actual attempts, and an optional trusted request-local observer can receive that event even if execution later raises the original provider error. Streaming retains existing prefetch, post-yield, cancellation and closure rules. The directive is an executor trust input; Stage 3.10 must call the parser and authorization boundary using actual authenticated HTTP identity and wire trusted plan and commitment handling. Enabled unauthenticated organizer provisioning still requires restricted deployment access.

Deterministic tests cover exact header validation and fixed diagnostics; enabled, disabled, absent and ordinary-team authorization; primary, alternative, absent and multiple-model injection; explicit model pinning; no eligible alternative; normal and chaos requests running concurrently; two different chaos targets; CLOSED, OPEN and HALF_OPEN circuit snapshot isolation; genuine failure health updates; authorization and deadline enforcement on actual alternatives; streaming early closure; safe evidence and observer failure. The existing 672 tests remain passing. No real provider calls, actual backoff waits, dependency changes, global fault state, production chat wiring, commit, push or Stage 3.10 work occurred.

Codex verification through the approved local path before this status entry: focused executor suite **80 passed**; pip check **no broken requirements**; Ruff format check **82 files already formatted**; Ruff lint **all checks passed**; pytest **689 passed, one existing Starlette warning in 43.74 seconds**; `git diff --check` **exit 0** with line-ending notices only. A limited filename-only credential-pattern scan of changed files found no matches before the final evidence-observer and status edits. The worktree contains only the nine Stage 3.9 files: `DECISIONS.md`, `PROJECT_STATUS.md`, `README.md`, `docs/ARCHITECTURE.md`, `services/gateway/api/chaos.py`, `services/gateway/routing/chaos.py`, `services/gateway/routing/__init__.py`, `services/gateway/routing/executor.py`, and `tests/unit/test_routing_executor.py`. Post-entry whitespace, UTF-8 and repeat credential checks were blocked by an automatic approval-review timeout; their final results are unverified.

## Stage 3.8 final resilience executor engineering review

Review began from the uncommitted Stage 3.8 implementation at accepted commit `ef1be9a`, with **659 passing tests**. Focused pre-correction regressions reproduced six contract or execution defects: awaited plan preflight could outlast the overall deadline; replay permission could become stale during a retry wait or fallback admission; direct `ExecutionResult` could contain an invalid attempt sequence; direct `ExecutionStream` could expose a caller-owned mutable attempt list; a first attempt could claim retry/fallback flags; and a deadline before the provider call could create a false attempt record. The executor now times preflight, accepts a strict replay-permission callback for changing state, owns stream records, validates result and attempt consistency, and marks a non-streaming provider attempt only when invocation begins. Static boolean replay permission remains supported but cannot express later revocation.

New deterministic tests also confirm replay revocation during fallback authorization, expiry during authorization starts no provider call, stream deadline starts on first iteration and is enforced after a yielded chunk, repeated closure is safe, and concurrent iteration/closure is rejected while the active iteration is then cancelled and its permit released. Existing tests cover candidate authorization, ranked order, retry/fallback precedence, provider-wide failure isolation, circuit admission and cleanup, asyncio/AnyIO cancellation, safe diagnostics, streaming prefetch and post-yield behavior, and normalized provider errors. The executor still relies on the trusted caller for current downstream commitment and replay permission. Its authorization callback is not a budget reservation. Physical provider concurrency and noncooperative dependency termination remain unresolved; ChatService and public routes do not use this executor.

Final Codex verification through the approved local path: focused executor suite **63 passed**; pip check **no broken requirements**; Ruff format check **80 files already formatted**; Ruff lint **all checks passed**; pytest **672 passed, one existing Starlette TestClient deprecation warning in 46.02 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. The worktree contains only the seven Stage 3.8 files listed below in the implementation entry. No dependency changes, live provider calls, production wiring, commit, push or Stage 3.9 work occurred.

## Stage 3.8 standalone fallback and resilience executor

Preflight at accepted commit `ef1be9a`: clean worktree, **609 passing tests**, and one existing Starlette TestClient deprecation warning. Existing routing plans, ranking, retry, backoff, circuit breaker, provider, chat, streaming and gateway contracts were inspected. Stage 3.8 adds a standalone executor and focused offline tests; it is exported from the routing package but is not connected to ChatService or the gateway endpoint.

The executor accepts an already authorized ranked plan, checks registered provider/model identity, allowed-provider restriction and capabilities, and preserves ranked order. A registered explicit model ID is pinned to its exact target; an unknown model ID may use only a single trusted default target, matching the existing resolver. It uses existing retry classification, replay decisions, jitter scheduling and circuit admission. The default policy permits four total provider invocations with a 30-second overall deadline, alongside the existing per-candidate retry defaults. Bounds are 1-32 total invocations, 0.001-3600 seconds and 256 ranked candidates. Every invocation requires a trusted async authorization decision; no durable budget reservation or reconciliation is implemented. Circuit denials and authorization denials do not count as provider calls. Retry precedes fallback; same-provider alternative models are skipped after a failure to respect provider-wide quota and Retry-After scope.

Non-streaming completions preserve the normalized response and actual usage. Streaming owns each upstream iterator and circuit permit through completion, failure, cancellation or early close. A transient failure before the first chunk handed to the caller may replay; after that handoff, the executor never switches providers. The production gateway ASGI commitment boundary is unchanged. Attempt metadata is separate, immutable and limited to trusted target IDs, sequence, safe outcome and retry/fallback flags. A future Stage 4 boundary must reserve and reconcile budgets, including ambiguous provider timeouts; the current authorization callback is not accounting. The breaker permit cap does not bound physical calls invalidated by later circuit generations.

Five pre-correction regressions reproduced Stage 3.8 defects: fallback could continue after downstream commitment changed during retry waiting; cancellation during upstream stream closure was suppressed; an interleaved ranked plan could revisit an earlier failed provider; an unknown model ID with one trusted default target was rejected; and commitment changing during fallback authorization could still lead to a provider call. The executor now rechecks commitment before and after admission, releases a newly acquired permit if commitment changed, propagates closure cancellation after permit finalization, fences all previously failed providers, and preserves the resolver's unknown-model default rule. Existing provider execution, HTTP normalization, ChatService, gateway routes and streaming code were not modified. Cancellation cleanup remains bounded for cooperative dependencies; a dependency that ignores cancellation cannot be forcibly terminated by asyncio.

Focused offline executor regressions **50 passed** for ranked order, plan bounds and authorization, retry/fallback precedence, provider-wide quota isolation, circuit probe outcomes, total and local attempt limits, Retry-After, deadlines, asyncio/AnyIO cancellation, stale permits, cleanup failure precedence, safe metadata, streaming prefetch replay, post-yield no-switch, usage preservation, truncation and early closure. Final Codex verification: pip check **no broken requirements**; Ruff format check **80 files already formatted**; Ruff lint **all checks passed**; pytest **659 passed, one existing Starlette TestClient deprecation warning in 18.83 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. `git status --short` showed only the seven Stage 3.8 files. The limited changed-file credential-pattern scan found no matches; edited Markdown decoded as UTF-8 without BOM. No live provider calls, real backoff sleeps, dependency changes, production wiring, commit, push or Stage 3.9 work occurred.

## Stage 3.7 final circuit breaker engineering review

Review began with the uncommitted Stage 3.7 implementation and **592 passing tests**. Pre-correction regressions reproduced four defects: unnecessary clock reads in CLOSED and HALF_OPEN admission, a raw injected-clock exception message escaping the breaker, impossible direct OPEN/HALF_OPEN snapshots, and diagnostic `repr()` failure for extremely large built-in permit or snapshot counters. The corrections changed only the standalone circuit breaker and its tests. Clock callback errors now use a fixed safe validation message while asyncio cancellation propagates; cooldown creation still rejects nonfinite or non-advancing deadlines before state mutation. Snapshot construction enforces stored state combinations, and large counters stay accessible as fields without being formatted into diagnostics.

New deterministic coverage checks invalid and throwing clocks at initial opening and all three probe-reopen paths, backwards time, exact cooldown behavior, repeated recovery cycles, stale probes, forged and duplicate outcomes, independent provider capacity, and competing success/abandon outcomes. The breaker reads time only for OPEN admission or a transition that creates a cooldown. Failed transitions retain their active permits and generations. Generation invalidation frees tracked permit capacity while old provider calls may still be running; the configured limit is not a strict physical network concurrency bound. Future execution must separately finalize permits under cancellation and enforce any physical request limit. No existing provider, chat, streaming, retry, backoff or production routing source changed.

The four focused pre-correction probes failed as expected; an additional direct-snapshot probe reproduced an impossible zero-failure OPEN/HALF_OPEN state. After correction, the focused circuit breaker suite **49 passed**. Final Codex verification: pip check **no broken requirements**; Ruff format check **78 files already formatted**; Ruff lint **all checks passed**; pytest **609 passed, one existing Starlette TestClient deprecation warning in 46.09 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. No live provider request, actual waiting, retry execution, dependency, commit, push or Stage 3.8 work occurred.

## Stage 3.7 concurrent provider circuit breaker

Preflight at accepted commit `7badacd`: clean worktree, **560 passing tests**, and one existing Starlette TestClient deprecation warning. Existing routing, ranking, retry, backoff, provider registry, chat and streaming boundaries were inspected. No existing production defect was reproduced or changed. The new standalone `circuit_breaker.py` supplies immutable policy, state, admission, permit and snapshot contracts plus a lock-protected in-memory breaker. It is exported from the routing package but is not connected to ChatService, transport or production routing.

The breaker snapshots up to 128 registered providers; state and live permits are independent per provider. Default policy is threshold five, cooldown 30 seconds and 1024 live permits per provider, with supported bounds 1-100, 0.001-3600 seconds and 1-10000 permits. The injected finite, nondecreasing monotonic-float clock makes the exact cooldown boundary testable without waiting. Rate limit, timeout, connection and server classifications count as health failures. Other normalized categories are neutral; cancellation and synthetic chaos are not counted as provider health failures. Admission, transitions, completion and abandonment are atomic under an async lock. Each valid admission receives an identity-checked, generation-fenced permit. Opening or recovering invalidates prior-generation permits and frees capacity; completed permits are retired. A neutral or abandoned recovery probe reopens with a fresh cooldown without adding a failure. A snapshot only observes state.

A focused regression reproduced a clock-resolution defect: at an extremely large finite clock value, adding a positive cooldown rounded to the same float, making OPEN immediately eligible for probing. The breaker now rejects nonfinite or non-advancing cooldown deadlines before mutating state or permits. This is a deterministic guard for an injected clock outside the useful resolution of the policy; it does not add waiting.

Deterministic tests cover configuration validation, provider isolation, all normalized categories, threshold and reset semantics, exact cooldown expiry, concurrent single-probe acquisition, recovery outcomes, fresh cooldown, stale and forged permits, capacity, completion order, clock validation, asyncio and AnyIO cancellation while awaiting the lock, and absence of provider calls or real sleeps. A future executor must own permit finalization and recheck its own cancellation, deadline, replay state and budget. In-memory state is per process and restart-volatile; distributed deployment needs Redis-backed atomic state and lease design. No dependency, live provider request, retry loop, fallback, chaos injection, commit, push or Stage 3.8 work was added.

Final Codex verification through the approved local path: focused circuit breaker suite **32 passed**; pip check **no broken requirements**; Ruff format check **78 files already formatted**; Ruff lint **all checks passed**; pytest **592 passed, one existing Starlette TestClient deprecation warning in 44.90 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. `git status --short` showed only the seven Stage 3.7 files. A limited credential-pattern scan over those files found no matches, and edited Markdown decoded as UTF-8 without BOM.

## Stage 3.6 final backoff and scheduling review

Review began with the uncommitted Stage 3.6 implementation and **555 passing tests**. A deterministic regression reproduced `OverflowError` for a finite built-in Retry-After integer too large for `math.isfinite()` at both provider-error and classification validation. The two contracts now check float finiteness without converting integers, retain exact integer minima, and reject numeric subclasses before they can enter a diagnostic representation. No provider execution, HTTP normalization, streaming, or production routing source changed.

Additional regressions cover both supported policy endpoints, local ceiling behavior with fractional floats, the final permissible retry, strict adjacent-float deadline comparisons, very large Retry-After deadline rejection, and a manually constructed positive decision paired with a non-retryable classification. The scheduler validates all inputs before applying the documented rejection order and trusts the supplied replay-state decision; it cannot observe downstream response commitment itself. A future executor must recheck current replay state, cancellation, deadlines and budget before another request. No live provider call, wait, retry loop, dependency, commit, push or Stage 3.7 work was added.

Codex final verification: pip check **no broken requirements**; Ruff format check **76 files already formatted**; Ruff lint **all checks passed**; pytest **560 passed, one existing Starlette TestClient deprecation warning in 14.51 seconds**; `git diff --check` **exit 0** with line-ending notices only. The first review probe failed in the two expected large-integer cases and passed the adjacent-deadline and final-attempt cases; the corrected focused backoff and retry suites passed **110 tests**.

## Stage 3.6 deterministic backoff and deadline-aware retry scheduling

Preflight at accepted commit `ac85fa7`: clean worktree, **494 passed**, and one existing Starlette TestClient deprecation warning. Stage 3.6 adds standalone immutable `RetryPolicy` and `RetrySchedule` values, pure `calculate_backoff_delay()` and `schedule_retry()` functions, and deterministic offline tests. No existing provider, chat, streaming, ranking, or Stage 3.5 classification source changed.

Policy defaults are three total attempts including the original, a 0.5-second base and a 4-second local cap. Supported configuration bounds are 1-32 attempts, base 0.001-60 seconds, and a local cap from the base through 3600 seconds. Retry number one follows the original attempt; full jitter multiplies the bounded exponential ceiling by an explicitly supplied zero-to-one sample. A bounded exponent avoids resource growth for extreme retry numbers. Effective delay is the maximum of jitter and the existing Retry-After when present; the provider minimum is not clamped to the local cap or shortened to meet a deadline.

Scheduling requires the Stage 3.5 transient classification and positive replay decision, remaining attempt capacity, positive explicitly supplied request time, and effective delay strictly less than that time. A future executor must calculate remaining time from an overall monotonic deadline and recheck deadlines, cancellation, response commitment and budget after waiting. Positive scheduling is not provider execution authorization or a guarantee that another attempt finishes in time. No sleep, wall-clock read, provider call, actual retry loop, fallback, circuit breaker, budget reservation, production integration, dependency, commit, push or Stage 3.7 work was added.

Focused backoff tests **61 passed** for policy bounds, attempt numbering, capped growth, extreme retry numbers, injected full jitter, Retry-After precedence, strict deadlines, rejection order, immutable safe contracts and absence of global random, sleep and socket use. Final Codex verification through the approved local path: pip check **no broken requirements**; Ruff format check **76 files already formatted**; Ruff lint **all checks passed**; pytest **555 passed, one existing Starlette TestClient deprecation warning in 14.12 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. The limited credential-pattern scan found no matches in changed files. All edited Markdown decodes as UTF-8 without BOM.

## Stage 3.5 final retry classification review

Review began at accepted commit `4d548f4` with uncommitted Stage 3.5 work and **483 passing tests**. A synthetic sensitive marker reproduced a diagnostic leak: a custom numeric Retry-After subclass entered `RetryClassification` and its `repr`. The contract now requires built-in `int` or `float`, preserving valid `None`, zero and finite positive metadata while rejecting custom representations. No provider error, transport, chat or streaming source was changed. New regressions cover this leak, inherited retryable subclasses failing closed, mutated instance metadata, asyncio and AnyIO cancellation, and all eight replay-state combinations.

The classification remains pure and does not detect response commitment. Future execution code must conservatively set `response_committed=True` no later than attempting downstream `http.response.start`, including an ambiguous send failure. Receiving an upstream chunk during prefetch alone is not commitment. A positive decision still means eligibility for later policy checks, not authorization to execute or a guarantee of exactly-once provider usage. Focused retry tests **44 passed**. Final verification through the approved local path: pip check **no broken requirements**; Ruff format check **74 files already formatted**; Ruff lint **all checks passed**; pytest **494 passed, one existing Starlette TestClient deprecation warning in 15.36 seconds**; `git diff --check` **exit 0** with Git line-ending notices only.

## Stage 3.5 provider failure classification and replay eligibility

Preflight at accepted commit `4d548f4`: clean worktree, **450 passed**, and one existing Starlette TestClient deprecation warning. Stage 3.5 adds standalone immutable `RetryClassification` and `RetryDecision` contracts with pure `classify_failure()` and `evaluate_retry()` functions. Known normalized provider errors retain their existing code, retryability and validated Retry-After seconds. An unknown provider subtype is conservatively non-retryable; unrelated errors and cancellation are not classified as provider failures.

Replay consideration requires a transient failure, an uncommitted gateway response and explicit replay permission. The positive decision is only potential eligibility: attempt limits, an overall deadline, backoff, budget reservations and scheduling remain unimplemented. A received provider chunk during prefetch is not response commitment; after response start, transparent replay is blocked. Timeouts do not establish that the provider did not process or bill the request, so future retries may duplicate usage and cost. This module makes no provider calls, sleeps or live requests and is not wired into ChatService, ModelResolver, adapters, transport or streaming.

Existing provider error, transport, HTTP status, Retry-After and streaming cancellation code was inspected; no existing defect was reproduced or corrected. New focused retry tests **33 passed**. Final Codex verification through the approved local path: pip check **no broken requirements**; Ruff format check **74 files already formatted**; Ruff lint **all checks passed**; pytest **483 passed, one existing Starlette TestClient deprecation warning in 41.69 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. The limited changed-file credential-pattern scan found no matches, and all edited Markdown decodes as UTF-8 without BOM. No dependency, live provider request, retry loop, commit, push, production routing integration, or Stage 3.6 work was added.

## Stage 3.4 final quality-routing review

Review began at accepted commit `c6626db` with uncommitted Stage 3.4 work and **449 passing tests**. No production defect was reproduced. The pre-implementation unary-negation probe demonstrated a possible Decimal rounding hazard; the implemented `rank_quality()` already avoids it with `copy_negate()`. A new regression verifies exact ordering and isolated optional cost under restrictive caller precision, rounding, exponent limits, and arithmetic traps. Existing tests cover lexical ties within and across providers, score bounds and missing values, policy validation, candidate and plan immutability, cross-strategy selections, optional cost semantics, whole-plan failure for invalid scored-candidate pricing, and no cost evaluation for unscored candidates. Quality scores are configured evaluation metadata, not guarantees of response correctness; provenance does not establish comparability across evaluation methods or datasets. Final verification through the approved local path: pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **450 passed, one existing Starlette TestClient deprecation warning in 40.96 seconds**; `git diff --check` **exit 0**, with Git line-ending notices only.

## Stage 3.4 deterministic quality-model ranking

Preflight at accepted commit `c6626db`: clean worktree, **442 passed**, and one existing Starlette TestClient deprecation warning. Stage 3.4 adds standalone `rank_quality()` over Stage 3.1 eligible candidates without changing the production chat path. It requires a quality policy, excludes missing scores, retains zero and 100, sorts exact Decimal scores descending with lexical provider/model ties, and preserves the immutable lexical discovery plan. `Decimal.copy_negate()` avoids caller-context rounding in descending sort keys.

Optional estimated INR cost uses the existing Stage 3.2 calculator. Missing pricing leaves cost `None`; supported zero pricing produces zero cost. Unsupported supplied pricing on a quality-rankable candidate fails the entire ranking rather than returning a partial plan. Quality provenance is required, but meaningful comparisons also require common evaluation methodology, datasets, workload assumptions, and scoring definitions. All test scores are synthetic; no real Gemini or Groq benchmark is supplied. Static quality metadata cannot guarantee superior responses. Evaluation-framework integration, live measurement, production routing, and Stage 4 budgets remain future work.

Final Codex verification through the approved local path: focused routing tests **74 passed**; pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **449 passed, one existing Starlette TestClient deprecation warning in 42.61 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. Tests cover exact descending scores, restrictive Decimal contexts, lexical ties, 0 and 100 bounds, missing scores, strategy rejection, optional cost and fail-closed pricing, original candidate and plan identity, immutable results, and zero provider adapter calls. A limited changed-file credential-pattern scan found no matches. All edited Markdown files decode as UTF-8 without BOM. No dependency, live provider request, commit, push, production chat integration, or Stage 3.5 work occurred.

## Stage 3.3 final fastest-routing review

Review began at accepted commit `212bcfb` with uncommitted Stage 3.3 work and **439 passing tests**. No production defect was reproduced. Added regressions confirm that very small Decimal latency differences remain ordered under a restrictive caller context, equal-latency models from the same provider stay in lexical model order, and one latency-eligible candidate with unsupported pricing fails the entire ranking rather than returning a partial plan. Existing tests cover zero and missing latency, missing pricing as `None`, score and cost separation, strategy validation, immutable identity, and absence of provider calls. Fail-closed pricing is intentional: a supplied invalid price raises the existing validation error. Static estimated latency does not guarantee the fastest observed response. Final review verification through the approved local path: pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **442 passed, one existing Starlette TestClient deprecation warning in 40.91 seconds**; `git diff --check` **exit 0**, with Git line-ending notices only.

## Stage 3.3 deterministic fastest-model ranking

Preflight at accepted commit `212bcfb`: clean worktree, **434 passed**, and one existing Starlette TestClient deprecation warning. Stage 3.3 adds offline `rank_fastest()` over the existing eligible lexical discovery plan; it is not connected to `ChatService` or `ModelResolver`. It uses the existing Decimal `ModelProfile.latency_estimate_ms` value as the ascending ranking score, with lexical provider/model ties. Missing latency is excluded; zero is valid. A valid fastest plan with no rankable candidates returns an empty tuple, while a missing or different strategy is rejected.

Optional `estimated_cost_inr` is calculated with the Stage 3.2 exact Decimal function. Missing pricing leaves cost `None` without excluding a latency-ranked candidate; unsupported pricing raises instead of being hidden. Latency estimates require provenance but must also be measured under comparable definitions and workload assumptions. They are not observed runtime latency. No real provider measurements, adaptive latency tracking, production routing integration, Stage 4 budget debit, dependency change, live provider call, commit, push, or Stage 3.4 work is included.

Final Codex verification through the approved local path: pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **439 passed, one existing Starlette TestClient deprecation warning in 43.29 seconds**; `git diff --check` **exit 0** with line-ending notices only. Tests use synthetic latency and verify latency ordering, ties, zero and missing values, provenance, cheapest-versus-fastest selection, optional costs, supported monetary bounds and context isolation, original candidate and plan identity, immutability, and zero provider adapter calls. The limited credential-pattern scan found no matches in changed files. All four edited Markdown files decode as UTF-8 without BOM.

## Stage 3.2 request-aware cheapest-model ranking

Final review at uncommitted Stage 3.2 work: a valid maximum-bound price reproduced `decimal.Overflow` under a caller Decimal context with narrow exponent limits. The cost function now fixes its own precision, rounding and exponent limits and normalizes zero prices before calculation. Focused regressions cover this failure, inexact-arithmetic failure, zero exponent handling, ranked-plan metadata identity, immutable snapshots, invalid scores, model-facing tool choice and schema fields, and canonical byte rounding. No other suspected ranked-plan or estimator defect was reproduced. The generic `ModelProfile` accepts finite nonnegative Decimal prices; ranking enforces the documented tighter price bounds.

Final review verification through the approved local path: focused routing tests **24 passed**; pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **434 passed, one existing Starlette TestClient deprecation warning in 13.83 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. The 424-test Stage 3.2 baseline remains passing. No live provider request, dependency change, production routing integration, commit, push, or Stage 3.3 work occurred.

Preflight at accepted commit `b0e0822`: clean worktree and **410 passed, one existing Starlette warning in 16.54 seconds** through the approved local path. Stage 3.2 adds standalone token estimation and cheapest ranking over Stage 3.1's capability-eligible lexical discovery plan. Production `ChatService`, `ModelResolver`, provider adapters, HTTP routes and startup wiring were not changed.

`TokenEstimate` contains a nonnegative input heuristic and output-token limit, each bounded at one billion. `estimate_tokens()` counts stable model-facing UTF-8 JSON at ceil(bytes/4), plus four tokens per message and two per request. It includes message history, tool definitions and arguments, tool responses, and response-format schemas. It excludes transport fields and credentials. The output bound comes from `max_tokens`, `max_completion_tokens`, or a configurable positive default of 256; it is not predicted actual usage.

`estimate_cost_inr()` uses exact Decimal prices in INR per million input/output tokens and traps inexact arithmetic. Ranking supports prices from zero through INR one billion per million tokens with at most 18 fractional digits for nonzero prices. Missing either price excludes a candidate; unsupported price bounds raise. `rank_cheapest()` validates the cheapest strategy, sorts priced candidates by exact estimated cost with lexical provider/model ties, and returns a separate immutable `RankedPlan` retaining the original discovery plan. All-unpriced and empty plans return an empty ranked tuple. No actual provider price or usage was invented; Stage 4 budget accounting remains future work.

Initial Stage 3.2 verification before final review: focused Codex tests **14 passed** for estimation coverage, limits, Unicode, tools, schemas, Decimal precision, workload-sensitive order, zero/missing prices, bounds, ties, immutability and empty plans. The full suite was **424 passed, one existing Starlette warning in 14.68 seconds**. No dependency, live provider request, commit, push, production routing integration, or Stage 3.3 work was added.

## Stage 3.1 final routing contract review

Review began at accepted commit `3e4d356` with uncommitted Stage 3.1 work and **398 passed, one existing Starlette warning in 28.68 seconds**. No production routing defect was reproduced. Focused regressions confirm `None` provider restrictions permit registry-wide capability discovery while explicit empty restrictions yield no candidates; unknown provider names cannot expand access; profile metadata and capabilities remain attached to the exact registered model; duplicate or unsorted plans are rejected; unexpected validator failures propagate. Existing immutable values and lock-protected repository records preserve team isolation and caller-owned collection snapshots. Added numeric and provenance cases reject booleans, invalid values and missing provenance while preserving Decimal zero versus `None`.

The review changed routing tests and documentation only. `ModelProfile` and `RoutingCandidate` can be constructed independently of a registry; registration is a guarantee of `CandidateDiscovery` output, not of every standalone domain value. The router remains disconnected from `ChatService` and `ModelResolver`. No ranking, retries, circuit breakers, fallback, health tracking, chaos injection, or live provider call was added.

Final verification through the approved path: pip check **no broken requirements**; Ruff format check **68 files already formatted**; Ruff lint **all checks passed**; pytest **410 passed, one existing Starlette warning in 16.84 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, commit, push, or Stage 3.2 work was added.

## Stage 3.1 routing architecture and contracts

Preflight at accepted commit `3e4d356`: clean worktree and **362 passed, one existing Starlette warning in 20.03 seconds** through the approved local path. Stage 3.1 adds an offline routing package only; existing `ChatService`, `ModelResolver`, HTTP endpoints, startup wiring, provider adapters, and evaluation hooks were not changed.

Immutable `RoutingPolicy`, `ModelProfile`, `RoutingCandidate`, and `RoutingPlan` contracts now represent a trusted strategy ID, optional provider restrictions, exact optional metadata, eligible provider/model targets, and a deterministic lexical plan. Prices are Decimal INR per million input/output tokens, latency is estimated Decimal milliseconds, and quality is Decimal on an inclusive 0–100 scale. Metrics require provenance; absent metrics remain `None`, distinct from zero. No actual Gemini/Groq prices, latency estimates, or scores were added. Duplicate or out-of-order targets are rejected; an empty plan is the safe outcome for missing policy or no eligible model.

The new `InMemoryRoutingPolicyRepository` stores independent immutable policies behind an async lock and returns `None` for missing teams; it is not durable or connected to the current chat path. `CandidateDiscovery` enumerates registered provider models, applies a trusted policy's optional allowed-provider set and existing per-model capability validation, and excludes unsupported models individually without making provider calls. Future health filtering can be inserted before candidate inclusion. The current chat gateway continues to select one static target and perform one provider request; cheapest/fastest/quality ranking, retries, circuit breakers, fallback and chaos injection remain deferred.

Focused Codex tests: **36 passed** for policy and metric validation, immutable snapshots, no duplicate candidates, deterministic order, policy isolation and concurrent storage, capability exclusion, empty plans, no provider I/O, and safe representations. Final Codex verification through the approved path: pip check **no broken requirements**; Ruff format check **68 files already formatted**; Ruff lint **all checks passed**; pytest **398 passed, one existing Starlette warning in 15.51 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, live provider call, commit, push, or Stage 3.2 work was added.

## Stage 2.10 final integration review

Review of the uncommitted Stage 2.10 implementation at `cfff181` began with **351 passed, one existing Starlette warning in 42.54 seconds**. Configuration regressions reproduced a startup failure for blank/whitespace and reserved `auto` environment model IDs, and an unregistered evaluation default retained in app state. Invalid environment model IDs now fail closed without losing bootstrap health; whitespace-only provider credentials are skipped; evaluation defaults are retained only when their provider and model are registered. Missing, malformed, extra, incomplete and non-boolean capability declarations fail closed. A synthetic marker in malformed JSON is absent from startup logs. Actual live model eligibility remains unverified.

SSE review found the 64 KiB per-event limit still applies to a single large chunk, fragmented events and multiline data. A new regression confirms a split UTF-8 code point survives both Gemini and Groq adapters. Existing cancellation and stream-closure tests remain passing. The loopback test now uses explicit Uvicorn startup and upstream-release events, bounded waits, joined server shutdown and owned-client closure; its incremental delivery assertion uses no arbitrary sleep. The acceptance matrix continues to distinguish mock and local socket evidence from live provider evidence, which remains **UNVERIFIED**. All 12 smoke utility checks remain `SKIPPED` without `--execute`.

Final verification through the approved path: pip check **no broken requirements**; Ruff format check **61 files already formatted**; Ruff lint **all checks passed**; pytest **362 passed, one existing Starlette warning in 47.84 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, live provider request, commit, push, or Stage 3 work was added. Full M1 acceptance remains pending live provider/model and production deployment evidence.

## Stage 2.10 core gateway integration verification

Preflight at accepted commit `cfff181`: clean worktree and **346 passed, one existing Starlette warning in 14.89 seconds** through the approved local path. The default Uvicorn entry point previously had no environment path for complete provider capability declarations or an evaluation default target, so provider registration and usable evaluation provisioning required Python-only injection. The default factory now accepts operator-supplied eight-boolean capability JSON per selected provider model and an evaluation default provider/model. Invalid declarations fail closed; no capability is inferred or live verified. Existing factory injection remains available. An environment-driven startup regression confirms both configured adapters register without provider I/O.

A controlled local Uvicorn socket test reproduced small-event SSE buffering in the shared provider parser: HTTPX `aiter_bytes(chunk_size=4096)` waited for more bytes before yielding the first event, blocking gateway prefetch and response headers. The parser now consumes naturally arriving byte chunks while retaining its 64 KiB per-event limit. The socket regression observes the first SSE event before releasing the second, then observes `[DONE]`, health, evaluation provisioning, authentication, JSON serialization and owned-client shutdown. This is loopback HTTP with a mock upstream, not reverse-proxy or live-provider evidence.

The five focused integration tests exercise the actual application factory and real Gemini/Groq adapters over deterministic HTTPX mock transports: discovery, independent evaluation keys, authenticated `auto` and explicit models, JSON and SSE completions, two-turn tool transport, invalid credentials, validation/capability rejection before provider I/O, sanitized provider rate-limit errors, disabled hooks, environment startup and socket streaming. Existing Stage 2.7–2.9 lifecycle and security tests remain in the full suite. The dry-run smoke utility reported all six capabilities for both providers as `SKIPPED`; `--execute` was not used. No live provider call occurred. See [M1 acceptance](docs/M1_ACCEPTANCE.md) for the evidence matrix and blockers.

Final verification through the approved path: pip check **no broken requirements**; Ruff format check **61 files already formatted**; Ruff lint **all checks passed**; pytest **351 passed, one existing Starlette warning in 44.18 seconds**; `git diff --check` **exit 0** with line-ending notices only. A filename-only credential-pattern scan found no matches. No dependency, commit, push, live provider call or Stage 3 work was added. M1 remains pending eligible live provider/model verification, durable authentication persistence and production deployment evidence; routing, retries, fallback, policy enforcement and chaos injection remain Stage 3.

## Stage 2.9 final provisioning consistency review

Review of the uncommitted Stage 2.9 implementation at `cdd843d` began with **340 passing tests**. A controlled repository reproduced cancellation after team persistence but before `create_team` returned: the team stayed active because the route had not recorded its ID. A direct ASGI test reproduced cancellation during credential-body send after the route returned, also leaving the team active. The route now records each generated candidate before awaiting creation, compensates for failure or cancellation, and returns an `EvaluationCredentialResponse` that compensates if ASGI fails before accepting the credential body. Duplicate candidate collisions are excluded from compensation. Cancellation still propagates.

Compensation attempts team disable first with an AnyIO shield and a five-second asyncio bound in the same task. It independently removes the dynamic model default and policy. A known issued key is revoked if disabling fails. Secondary failures produce fixed diagnostics without replacing the original failure. If the repository fails both disable and revocation, or stores a key but fails before returning its ID, active records can remain; there is no atomic transaction guarantee. ASGI acceptance also cannot prove remote client receipt. Durable transactional storage and recovery are pending.

Policy isolation review found no defect: the route converts validated `blocked_topics` to an immutable tuple in a frozen `EvaluationPolicy`. A regression mutates both the original list and request after storage without changing the policy. Concurrent provisioning tests now check independent IDs, credentials, rpm values and topics. The existing default-disabled route registration, restricted-deployment documentation, inert chaos header, and normal chat authentication were preserved.

Focused Codex verification: **30 evaluation-hook tests passed**. Full Codex verification through the approved path: Ruff format check **59 files already formatted**; Ruff lint **all checks passed**; pytest **346 passed, one existing Starlette warning in 36.96 seconds**; `git diff --check` **exit 0** with line-ending notices only. The rollback fallback regression also authenticates the captured, revoked credential and confirms rejection. A filename-only credential-pattern scan found no matches. No live provider call, dependency change, commit, push, routing, fallback, policy enforcement, or Stage 2.10 work was added.

## Stage 2.9: organizer evaluation hooks

Preflight at accepted commit `cdd843d`: clean worktree and **316 passed, one existing Starlette warning in 9.48 seconds** through the approved execution path. The retained organizer brief specifies environment-gated team provisioning, optional `rpm`, `budget_inr` and `blocked_topics`, a returned `api_key`, provider name discovery, and a chaos header. It does not specify exact defaults, bounds, status codes, response envelopes, or an additional provisioning authentication requirement; the implemented choices are documented assumptions pending organizer confirmation.

`ENABLE_EVAL_HOOKS` now conditionally registers `POST /api/eval/team` and `GET /api/eval/providers`. Disabled routes return 404 and are absent from OpenAPI. Provisioning validates bounded policy settings, creates an isolated in-memory team and trusted model default, and issues a credential through the existing AuthService. The response is `{"api_key":"..."}` with `Cache-Control: no-store`; only the HMAC digest is stored. Post-creation failure removes the local policy/default and disables the team. Discovery returns sorted names from the actual provider registry without a live request. Normal chat authentication remains mandatory. The chaos header remains inert until Stage 3 routing and fallback.

Focused Codex tests: **24 passed** for gating, validation, policy isolation, concurrent unique provisioning, rollback, key authentication through chat, configured default resolution, discovery, and sanitized errors. Final Codex verification through the approved path: Ruff format check **59 files already formatted**; Ruff lint **all checks passed**; pytest **340 passed, one existing Starlette warning in 38.40 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, live provider request, commit, push, or Stage 2.10 work was performed.

Remaining: organizer confirmation of assumed response format, defaults, status and endpoint access; restricted deployment for the unauthenticated provisioning route; durable transactional team/policy storage across processes and restarts; actual rate, budget and topic enforcement; live provider capability and availability verification; request-scoped chaos injection, routing and fallback; deployment verification. The complete M1 milestone is not finished.

## Stage 2.8: OpenAI-compatible tool-calling verification

Preflight at accepted commit `395b0e4`: clean worktree and **277 passed, one existing Starlette warning in 25.07 seconds** through the approved execution path. Existing schemas, shared provider transport, Gemini/Groq adapters, authenticated chat endpoint, and SSE response layer already implement tool definition, tool choice, tool-call response, tool-result message, and streamed fragment transport. Focused deterministic tests found no production contract defect; no production source file was changed.

Added schema-level tests for multiple functions, JSON Schema parameters, `auto`/`none`/`required`/named choices, malformed definitions and IDs, and unchanged argument strings. Added authenticated gateway roundtrips using the real Gemini and Groq adapters over mock HTTP transports: one and multiple tool calls, preserved IDs across application-supplied results, missing versus reported usage, streamed interleaved fragments followed by a tool-result request, capability rejection before provider I/O, and sanitized malformed-provider errors. The gateway does not execute the synthetic function or business payment operations. Mock results do not verify live provider behavior or account-specific model capabilities.

Final Codex verification through the approved execution path: Ruff format check **57 files already formatted**; Ruff lint **all checks passed**; pytest **316 passed, one existing Starlette warning in 25.44 seconds**; `git diff --check` **exit 0** with line-ending notices only. Changed Markdown files decode as UTF-8 without BOM or null bytes. A filename-only credential-pattern scan found no matches. Remaining: live Gemini/Groq tool compatibility and `tool_choice` behavior; application-side argument validation and tool execution in the future refund application; broader PII guardrails; organizer evaluation hooks and deployment verification. No dependency, live provider request, commit, push, or Stage 2.9 work was added.

## Stage 2.7 final stream lifecycle review

Preflight at accepted commit `665fccf`: clean worktree and **266 passed, one existing Starlette warning in 27.00 seconds** through the approved execution path. Focused regressions reproduced three gaps: cancellation during `OwnedStreamingResponse.aclose` could mark a still-open upstream as closed; an exception raised during cleanup could mask a preceding provider protocol failure; and a client disconnect during first-chunk prefetch did not stop the blocked upstream operation.

The response now uses one shared cleanup task with separate started/completed state. Ordinary asyncio and AnyIO cancellation tests confirm that a suspended cooperative close completes before cancellation propagates. Concurrent close callers share the same operation. A five-second cleanup bound cancels and joins cooperative cleanup; an upstream close that ignores cancellation remains a fundamental asyncio limitation. Prefetch, service, and response cleanup preserve original failures and use fixed safe diagnostics. A request-scoped disconnect watcher runs only after body validation and during prefetch, then joins before Starlette takes over response disconnection handling. Direct ASGI tests confirm no response start, upstream closure, and no remaining watcher task when disconnection occurs before the first chunk.

Final Codex verification through the approved execution path: Ruff format check **55 files already formatted**; Ruff lint **all checks passed**; pytest **277 passed, one existing Starlette warning in 24.35 seconds**; `git diff --check` **exit 0** with line-ending notices only. No live provider call, dependency change, commit, push, or Stage 2.8 work was performed.

## Stage 2.7: authenticated SSE chat delivery

Preflight at accepted commit `7e79f18`: clean worktree and **241 passed, one existing Starlette warning in 4.71 seconds** through the approved local execution path. Stage 2.7 adds `ChatService.stream`, gateway first-chunk prefetch and alias-aware SSE serialization, explicit response and upstream ownership, a sanitized mid-stream terminal error event, and the valid usage-only chunk constraint. The prior `stream=true` HTTP 400 assertion was intentionally replaced with positive streaming coverage; non-streaming behavior remains unchanged.

For authenticated `stream=true`, the gateway resolves one concrete provider/model, checks declared capabilities, and fetches a valid first chunk before sending HTTP 200. Initial failures retain their mapped HTTP status. Subsequent chunks are delivered incrementally; a finish reason and successful upstream completion emit one `[DONE]`. A truncated or otherwise failed stream emits a safe gateway-specific `event: error` without `[DONE]` if the connection is writable. Cancellation, disconnection, send failure, and response abandonment close the stream without closing the shared application HTTP client. A cleanup exception is logged with a fixed safe event. This behavior is covered by deterministic fake-provider and direct ASGI tests; live provider compatibility, deployment buffering/compression, and supported-client error-event handling remain unverified.

Final Codex verification through the approved execution path: Ruff format check **54 files already formatted**; Ruff lint **all checks passed**; pytest **266 passed, one existing Starlette warning in 7.68 seconds**; `git diff --check` **exit 0** with line-ending conversion notices only. Changed Markdown files decode as UTF-8 without BOM or null bytes. A filename-only credential-pattern scan of changed files found no matches. No dependency, live provider request, commit, push, or Stage 2.8 work was added.

## Stage 2.6 final documentation and error security review

At accepted commit `987cff1`, the worktree was clean and the stated baseline was 239 passing tests. README byte inspection found UTF-8 with a BOM and zero null bytes in the accepted revision; its parent revision contained 22 null bytes, explaining Git's binary display for that historical change. Codex removed only the three-byte BOM. Git now reports a normal text diff (`1` insertion, `1` deletion) for `README.md`; all documentation text was preserved.

A deterministic test against the installed Uvicorn HTTP cycle reproduced an unexpected-error logging leak: Starlette sent the gateway's safe 500 envelope, re-raised the original synthetic exception, and Uvicorn logged its marker in a traceback. The gateway now catches that re-raise at its outer HTTP ASGI boundary and emits a fixed `internal_error` log event without the exception object or request data. The same test confirms the HTTP body and captured server logs omit the marker; another confirms cancellation still propagates. This is a focused boundary correction, not a claim that every future logger is sanitized.

Final Codex verification through the approved execution path: Ruff format check **51 files already formatted**; Ruff lint **all checks passed**; pytest **241 passed, one existing Starlette warning in 5.50 seconds**; `git diff --check` **exit 0** with line-ending notices only. The two new tests cover the reproduced Uvicorn log leak and cancellation propagation. No live provider request, new dependency, commit, push, or Stage 2.7 work was performed.

## Stage 2.6: authenticated non-streaming chat completion

Implemented `POST /v1/chat/completions` with the existing Stage 2.1 request/response schemas, Stage 2.5 team authentication, deterministic model resolution, one provider completion call, safe error envelopes, and application lifespan resources. Explicit registered model IDs select their provider; `auto` and unknown IDs use the authenticated team's configured default. Missing defaults fail closed. `stream=true` returns 400 before provider execution; SSE delivery remains Stage 2.7. Tool definitions and tool-call responses are transported, not executed. Actual usage is preserved and missing usage remains absent.

The application creates one reusable HTTPX client at startup and closes it if application-owned, including partial startup failures. Injected clients remain externally owned. Adapters require a configured provider key, model ID, and explicit provisional capability declaration; no capability is inferred. The default app has no provider declarations or teams, so the protected route remains unavailable until trusted configuration and team records are supplied. The in-memory authentication repository is only for local development and deterministic tests; production needs PostgreSQL persistence, constraints, transactions, and a secure pepper lifecycle. Bootstrap health readiness is unchanged.

Preflight at accepted commit `7b176f3`: clean worktree and **202 passed, one existing Starlette warning in 4.83 seconds** through the approved local execution path. Initial focused resolver/service tests passed **16 in 0.84 seconds**. HTTP and lifespan tests passed **17 in 8.53 seconds** after preserving the established auth envelope. Final Codex verification through the approved path: Ruff format check **50 files already formatted**; Ruff lint **all checks passed**; pytest **239 passed, one existing Starlette warning in 11.73 seconds**; `git diff --check` **exit 0** with only line-ending conversion notices. The final two regressions cover finite default HTTPX timeouts and bounded `Retry-After`. No live provider request was made; mocked tests do not establish Gemini or Groq compatibility. The default sandbox command runner still reported `helper_unknown_error: setup refresh had errors`; the approved path succeeded.

Remaining: account-specific live model/capability verification; durable team and key storage; trusted deployment configuration for capabilities/defaults; gateway SSE; Stage 3 routing, allowed-provider policy, retries, fallback, budgets, rate limits, cache, and guardrails; organizer evaluation endpoints; deployment verification. The complete M1 milestone is not finished.

## Stage 2.5: team authentication and API-key security

Implemented the focused `services/gateway/auth/` package and four deterministic test modules for credentials, the in-memory repository, service, and FastAPI dependency. Updated `services/gateway/main.py` to install only the auth error-envelope handler; no production authentication route, chat endpoint, evaluation endpoint, or public key-management endpoint was added. `DECISIONS.md` and `docs/ARCHITECTURE.md` record the security boundaries and production persistence requirements.

Preflight worktree was clean. The existing baseline passed **157 tests with one Starlette warning in 1.89 seconds**. Final Stage 2.5 verification through the approved local execution path: Ruff format check **39 files already formatted**; Ruff lint **all checks passed**; pytest **202 passed, one existing Starlette warning in 1.68 seconds**; `git diff --check` exited 0 with line-ending conversion notices only. A filename-only scan of source/tests found no common Gemini, Groq, or `sk-` credential patterns, and `.env.example` has no nonempty provider-key or pepper assignment. These scans are limited pattern checks; source review found only synthetic test material. No live provider request was made. The default sandbox command runner still reported `helper_unknown_error: setup refresh had errors`, while the approved path succeeded.

Authentication uses a configured `API_KEY_PEPPER` and fails closed without at least 32 bytes; health bootstrap remains available. The in-memory repository is for tests/local development and is neither durable nor multi-process safe. Production requires PostgreSQL constraints and transactions, secure pepper lifecycle and rotation, and operational review of revocation races. Chat-route enforcement belongs to Stage 2.6; organizer evaluation key issuance belongs to Stage 2.9. Independent Stage 2.5 review remains pending.

## Stage 2.4: Groq adapter and shared provider transport

### Final resource lifecycle correction

Independent review identified an early-close gap in both adapter stream wrappers. Codex reproduced it with a deterministic HTTPX stream that remained open after its first chunk and a retained reference to the inner transport generator: explicitly closing the outer Gemini or Groq generator left the response stream open. Both adapters now use `contextlib.aclosing` around the delegated generator. The focused regression test passed for both providers after the correction. Final verification: Ruff format check **28 files already formatted**; Ruff lint **all checks passed**; pytest **157 passed, 1 existing Starlette warning in 1.52 seconds**; `git diff --check` exited 0 with line-ending conversion notices only. No live provider request was made.

Implemented `services/gateway/providers/transport.py`, `groq.py`, `tests/unit/test_groq_adapter.py`, and `tests/unit/test_provider_transport.py`; refactored `gemini.py` and updated provider exports, `docs/PROVIDER_VERIFICATION.md`, `DECISIONS.md`, and this file. The shared transport owns alias-aware payloads, controlled response normalization, safe errors, `Retry-After`, HTTP lifecycle, and incremental SSE parsing. Gemini and Groq retain separate endpoints, credentials, model IDs, and explicit capability declarations. Streaming supports one choice at index 0, usage-only chunks, finish plus `[DONE]`, and a 64 KiB per-event byte limit. No live provider request was made.

Verification checkpoints through the approved local execution path: original baseline **113 passed, 1 existing Starlette warning in 1.37 seconds**; after Gemini extraction **113 passed, 1 warning in 3.48 seconds**; after Groq and shared transport implementation **155 passed, 1 warning in 1.53 seconds**. Final Ruff format check reported **28 files already formatted**, Ruff lint **all checks passed**, and `git diff --check` exited 0 with only line-ending conversion notices. The default sandbox command runner continued to fail with `helper_unknown_error: setup refresh had errors`; the approved path succeeded. Git status showed only Stage 2.4 files. Independent review remains pending.

Outstanding: account-specific live verification of Gemini and Groq model capabilities, quota, response shapes, and SSE termination. HTTPX operation timeouts do not enforce an end-to-end deadline; Stage 3 owns that policy. No routing, retries, fallback, budgets, circuit breakers, or gateway SSE transport were added.

## Stage 2.3: concrete Gemini provider adapter

Implemented `services/gateway/providers/gemini.py` and `tests/unit/test_gemini_adapter.py`; updated `services/gateway/providers/__init__.py`, `docs/PROVIDER_VERIFICATION.md`, `DECISIONS.md`, and this status file. The adapter uses an injected HTTPX `AsyncClient`, a protected `SecretStr` credential, and explicitly configured model capabilities. It normalizes non-streaming and SSE responses, classifies failures, and closes streaming responses without closing the shared client. No live provider request was made.

Codex inspected the current Stage 2.2 contracts and smoke utility. The sandbox command runner reported `helper_unknown_error: setup refresh had errors`; an approved local execution path worked. Verification: Ruff format check **24 files already formatted**; Ruff lint **all checks passed**; pytest **113 passed, 1 existing Starlette TestClient deprecation warning in 2.81 seconds**; `git diff --check` exited 0 with only line-ending conversion notices. Git status showed only the Stage 2.3 files listed above. These are local mocked-transport results, not live Gemini compatibility evidence.

Outstanding: independent Stage 2.3 review and authorized account-specific verification of model availability, quotas, streaming termination, tool calls, usage, and structured output. No Groq adapter, routing, retries, fallback, or gateway SSE transport was implemented.

## Stage 2.2: provider adapter interface

Implemented source files: `services/gateway/providers/__init__.py`, `base.py`, `errors.py`, `registry.py`, and `tests/unit/test_provider_interface.py`. `DECISIONS.md` and this status file were updated. The interface has async completion and async-iterator streaming contracts, model-specific immutable capability metadata, fixed-message normalized errors, and an instance-owned registry. No Gemini or Groq adapter, provider HTTP request, routing, retry execution, or SSE transport was added.

The latest developer-verified checkpoint **before Stage 2.2** was commit `46d579a`: Ruff format and lint passed, 48 pytest tests passed, and one Starlette TestClient deprecation warning remained. Codex read the current Stage 2.1 schema file for this implementation. The sandbox command runner failed with `helper_unknown_error: setup refresh had errors`, but an approved local execution path allowed verification. Codex ran Ruff format check (**22 files already formatted**), Ruff lint (**all checks passed**), pytest (**77 passed, 1 existing Starlette warning in 4.04 seconds**), and `git diff --check` (**exit 0**, with line-ending conversion notices for Markdown). Git status showed only the Stage 2.2 source, test, and documentation changes. Independent review remains pending. Live provider compatibility remains unverified.

## Previous stage history

## Stage 2.1: OpenAI-compatible schema subset

Implemented source files: `services/gateway/api/__init__.py`, `services/gateway/api/schemas.py`, and `tests/unit/test_chat_schemas.py`. `DECISIONS.md` and this status file were updated. The schemas cover typed chat requests, non-streaming completions, streaming chunks, function tools, token usage, and errors. No endpoint, authentication, routing, or provider call was added.

Codex attempted `Get-Location` once for this stage. It failed before execution with `helper_unknown_error: setup refresh had errors`; Ruff, pytest, Git checks, and current-file inspection could not run. The new Stage 2.1 tests and all nine existing tests therefore require a developer rerun before independent review. No live provider capability has been verified.

Developer manual verification after the Stage 2.1 implementation reported **47 pytest tests passed in 1.31 seconds** and Ruff lint passed. Nine files still required Ruff formatting. The existing Starlette TestClient deprecation warning remained. A Pydantic warning identified `JSONSchemaDefinition.schema` as shadowing a parent attribute. Codex subsequently renamed the internal field to `schema_` with the external alias `schema` and added an alias round-trip regression test. The command runner remained blocked, so these results **precede the correction**; the warning resolution, formatting, lint, and full test suite need a fresh run.

Outstanding: run the Stage 2.1 verification commands, review any failures, and obtain independent review. Stage 2.2 has not begun.

## Stage 1.6 history

## Implemented

Project-local Python package and environment configuration; gateway health routes; bounded explicit provider smoke utility; deterministic tests; CI workflow; architecture documents. Git was initialized and a Python 3.11.9 virtual environment was created.

## Verified by the developer's manual execution

- The existing virtual environment uses Python 3.11.9, and editable dependency installation completed.
- `pip check` found no broken requirements.
- Ruff passed after the developer formatted two files.
- Pytest reported **9 passed, 1 warning in 0.68 seconds**. The Starlette TestClient deprecation warning is non-blocking technical debt.
- Git ownership access was resolved for this repository, and the repository file listing was checked.
- `.env`, `.env.local`, and `.venv` were ignored; `.env.example` was explicitly excluded from ignore rules.
- Uvicorn started. `/health/live` returned HTTP 200 with `{"status":"live"}`; `/health/ready` returned HTTP 200 with `{"status":"ready","scope":"bootstrap"}`. Swagger documentation and OpenAPI schema returned HTTP 200. A favicon 404 is harmless.

These results were reported by the developer. Exact resolved package versions and command output were not provided to Codex. The readiness response covers the bootstrap process only; it does not attest to PostgreSQL, Redis, or provider connections.

After those manual test results, Codex added an SSE `[DONE]` completion check and one truncated-stream test. The command runner remained blocked, so the reported Ruff and pytest results do **not** cover this final source change. Rerun both checks before independent review.

## Verified by Codex execution

Preflight previously identified Windows, PowerShell, Python 3.11.9, Git, and Docker. The virtual environment previously reported Python 3.11.9. On final review, `Get-Location` failed before execution with `helper_unknown_error: setup refresh had errors`. Codex could not rerun installation, Ruff, pytest, Git checks, or endpoint requests. CI and real-provider checks have not run.

## Pending independent review

Stage 1.6 code, documentation, and security posture. No claim of independent acceptance is made.

## Blocked

Independent Codex reruns and current source inspection are blocked by the command-runner error above. Real provider verification requires eligible accounts, model identifiers, credentials kept outside chat, and explicit approval before sending requests. Cloud service checks require provisioned resources.

## Unverified

- Gemini account eligibility and free-tier model availability; Groq account eligibility and actual quotas.
- Selected model identifiers; streaming and tool-calling compatibility; token usage reporting; structured-output capabilities.
- Provider pricing and INR conversion configuration.
- Neon PostgreSQL connectivity and pgvector support; Upstash Redis connectivity and required commands.
- FastEmbed or another lightweight ONNX runtime; embedding quality, latency and memory.
- Free cloud hosting suitability and whether a combined cloud profile meets organizer requirements.
- Whether equivalent commercial cost accounting for free-tier requests is accepted.
- Whether mock-provider load testing meets the stretch performance requirement.
- Organizer rules concerning AI-assisted development.

No proposed free-tier limit, quota, or price is treated as a verified current fact.

## Stage 8 evaluation integration

- Stage 8.4 execution receipts, Stage 8.5 scoring and summaries, Stage 8.6
  dedicated SQLite persistence and comparison contracts are integrated in the
  main workspace. Stage 8.7 adds authenticated run creation, owned retrieval
  and local cancellation behind `ENABLE_EVAL_HOOKS=true`.
- Cancellation terminates only local runner tasks and does not claim provider or
  financial cancellation. Redis remains the accounting authority.
- The synthetic CI gate uses fixed datasets and mock adapters only. Live
  provider execution and production-scale persistence remain unverified.

