# Observability architecture and contracts (Stage 6.1 proposal)

## Stage 6.10 integrated flow and compatibility

An explicitly configured queue plus SQLite worker enables chat request
lifecycle events. The ASGI owner creates unbound ingress correlation and emits
one terminal outcome after response and stream cleanup. Authentication binds
the trusted team; applicable RPM admission emits its actual decision. Cache
and guardrail observers emit sanitized events at real operations. The executor
creates one unique actual-attempt ID at each adapter invocation and optionally
emits circuit and financial decisions. The bounded queue performs no SQLite
I/O on the request path. A worker writes canonical events, and the authenticated
read-only endpoint filters by team and trace.

Request and attempt outcomes are distinct. An SSE terminal error after an HTTP
200 start is a failed request. Circuit-open and synthetic skips, cache hits and
financial denials create no actual-attempt ID. Financial authorization and
settlement remain Redis decisions: held cost comes from the issued reservation,
settled cost from a confirmed settlement record, and uncertain liability keeps
its held amount. Provider usage is never inferred to be settled expenditure.

Version 1 retains its field sets and canonical parser. Fixed cache outcomes
`unsafe`, `write_stored`, `write_failed` and `cancelled`, plus guardrail
`cancelled`, are additive allowed values. Previously stored version-1 events
retain their meanings. A fixed additive `routing_decision` event identifies
the first ranked target or an empty plan; it also records the heuristic input
estimate and output estimation limit. Neither is validated provider usage or a
guaranteed context-window bound. The target is not actual execution evidence.
No arbitrary metadata or raw payload field was added.
Current readers accept representative pre-Stage-6.10 canonical authentication
and cache-miss payloads. Compatibility is backward readability in the updated
reader; older strict readers reject the new event type and outcome values.
Unbound ingress and failed-authentication rows cannot be retrieved by a tenant.
The gateway has no invalidation call to emit.

Submission and worker persistence are best effort; no trace is a complete or
durable financial ledger. Event, queue, batch, SQLite read/write, metrics,
response and shutdown bounds from Stages 6.3–6.9 remain in force. Blocked
SQLite threads cannot be forcibly terminated. No public metrics endpoint,
production retention policy, normal bootstrap activation or live-provider
certification is included.

**Status:** Stages 6.1–6.4 provide architecture, correlation, event contracts
and a bounded queue. Stage 6.5 adds opt-in SQLite persistence and a worker;
Stage 6.6 adds opt-in provider metrics and minimal provider event production.
Stage 6.7 adds bounded provider token and modeled-expenditure telemetry.
Stage 6.8 adds opt-in cache and guardrail decision metrics.
Stage 6.9 adds opt-in authenticated tenant-scoped trace retrieval. No default
runtime producer or public metrics endpoint exists.
Stages 1–5 are accepted source-development checkpoints, not production evidence.
The original hackathon problem statement and an authoritative Stage 6 substage
roadmap were not found in this checkout. The sequence below is a project proposal,
not an organizer requirement.

## Stage 6.9 trace retrieval and tenant isolation

`create_app(trace_retrieval=TraceRetrievalConfig(database_path=...))` enables
`GET /v1/traces/{trace_id}`. Without that explicit configuration, authenticated
requests receive a fixed 503 disabled response. The route uses the existing
bearer-key authentication dependency. Any active team key may retrieve only
that team's trace events; no separate administrator role exists. Missing or
invalid credentials receive the existing 401 response. A canonical lowercase
UUID4 trace ID is required. Invalid parameters receive 400; foreign and
unknown traces share the same 404 body and status. Missing storage, read
timeout or SQLite failure produces a fixed 503; corrupted evidence and capacity
exhaustion have distinct fixed 503 codes. Responses set `Cache-Control: no-store`.

The response has `trace_id`, `events`, `next_cursor` and `has_more`. Each event
is the existing validated canonical version 1 JSON object. Default page size
is 10 and maximum requested size is 50. The default response cap is 64 KiB;
a page can contain fewer than requested events to respect that cap. The SQL
query filters by the authenticated team ID and requested trace ID, orders by
`(timestamp_utc, event_id)`, and fetches at most requested size plus one.
`event_id` resolves equal timestamps. The continuation cursor encodes the
tenant, trace and last ordered key; it is validated and is not authorization.
It is not a signed capability. A final page has `has_more=false` and no cursor.
New events with later keys may appear between pages; earlier-key arrivals may
be missed. Pagination is not snapshot-consistent.

The repository uses parameterized SQL and a composite
`(team_id, trace_id, timestamp_utc, event_id)` index. Writer startup adds this
index to existing version 1 databases without deleting events or changing the
schema version. Read-only retrieval of a legacy database without a writer may
use an older team index and time out on large data. Reads open `mode=ro`
connections on a bounded executor; a missing database is not created. No
SQLite read runs on the gateway event loop. The default is two concurrent read
jobs, zero queued jobs, a 50 ms SQLite busy timeout, a two-second read timeout
and a two-second shutdown deadline. A timed-out or canceled waiter retains its
slot until the underlying thread finishes; SQLite threads cannot be forcibly
terminated. Each query materializes at most 51 rows. SQL returns the original
BLOB length and at most 2049 payload bytes per row, so oversized corrupted
records are rejected before full Python materialization; valid events remain
bounded by the 2048-byte canonical event limit. SQL also bounds each selected
indexed metadata field before Python materialization. The index itself remains
operator-controlled SQLite state and is not a source of authorization.

Every retrieved row is revalidated against the versioned event parser and
canonical serialization. Event ID, request ID, trace ID, team ID, type,
attempt ID, timestamp, schema version and SHA-256 digest must match indexed
metadata. Untagged events are excluded by the tenant SQL filter. Conflicting,
malformed, unsupported or oversized rows fail closed with a sanitized
corruption response; raw database content and paths are never returned.
Tenant isolation relies on the trusted Stage 6.5 writer and authenticated team
identity, not possession of a trace ID or cursor. This is a local, best-effort
trace store, not a distributed or financial ledger. Retention and operator
access policy remain deployment work. Stage 6.10 extends trace production
and fixed event outcomes without adding sensitive event fields.

## Stage 6.8 cache and guardrail decision metrics

`DecisionMetrics` is an opt-in `create_app(decision_metrics=...)` dependency.
Ordinary bootstrap does not activate it. One application lifespan claims an
instance; a custom `ChatService` must carry that exact instance or `None` when
disabled. Separate instances have independent counters. The gateway observes
actual cache `get` calls, eligible `put` calls after revalidation, and actual
topic, input PII, output PII and streaming-compatibility evaluations. Cache
re-protection on a hit is an output guardrail observation. An input block stops
before cache lookup and provider invocation. An eligible storage hit remains a
lookup hit even if later output protection rejects the cached candidate.

Cache operations are `lookup`, `write`, `invalidate` and `decision`. Lookup
outcomes are `hit`, `miss`, `unsafe`, `error` and `cancelled`; write outcomes are
`stored`, `error` and `cancelled`; invalidation outcomes are `invalidated`,
`not_current`, `error` and `cancelled`. `decision/bypass` records an intentional
absence of lookup, including ineligible, evaluation and streaming cases under
an enabled gateway cache. Backend `unavailable` and uncertain mutations count
as errors, not misses. The existing standalone invalidation method can be
wrapped with `run_cache("invalidate", operation)`, but no gateway invalidation
call exists yet. Thus gateway invalidation telemetry is currently inactive.

Guardrail dimensions are `input_topic`, `input_pii`, `output_pii` and
`streaming`. Fixed outcomes distinguish allowed, blocked, bypassed, error and
cancelled; PII phases additionally distinguish redacted and count the number
of validated findings. These count individual evaluations, so a request may
create multiple observations. An evaluation error is distinct from a policy
block. Aggregate metrics never use raw policy text or user-controlled labels.

Cache hit rate is `lookup hits / (lookup hits + lookup misses)`, or `None` when
the denominator is zero or either denominator counter reaches saturation.
Bypass, unsafe evidence, errors and cancellations are separate and excluded.
Bypass decisions do not create operation latency samples. P50/P95 operation
latencies use nearest-rank order
statistics over a count window of monotonic nanosecond observations, exposed
in milliseconds. These are local observations, not performance benchmarks.
The eight operation dimensions have 35 fixed outcome cells. Default bounds
are 128 active operation leases, 128 retained latency samples per operation
and 1024 total retained samples; configuration is bounded to 1024 active and
2048 total retained samples. Counts saturate at signed 64-bit maximum.
Snapshots are immutable. A one-use operation token rejects duplicate and
foreign completion; invalid evidence does not consume valid ownership.
Capacity exhaustion drops that observation and increments a bounded diagnostic.
No historical token collection is retained after completion. This is not a
permanent exactly-once delivery guarantee.

Optional trace submission uses trusted bound correlation and existing version 1
cache/guardrail event schemas with fixed sanitized outcomes. The guardrail
schema adds fixed `redacted` and `bypassed` outcomes. Version 1 cache events do
not distinguish write/invalidation or unsafe evidence. Those remain metric
outcomes only; backend lookup errors map to `unavailable`. Cancellation is
also metric-only because version 1 has no cancellation event outcome.
Submission is
nonblocking and independent of request behavior. It neither writes SQLite on
the request path nor creates background tasks. Aggregate metrics have no team,
request or trace labels. No prompt, completion, PII value, raw cache key or
body, credential, tool argument or arbitrary exception string is retained.
Cache hits generate no provider usage or expenditure, and financial savings
are not inferred. Telemetry cannot change Redis accounting authority.

## Stage 6.4 bounded asynchronous trace queue

`services.gateway.observability.queue` provides `TraceQueueConfig`,
`BoundedTraceQueue`, `TraceSubmission`, `QueuedTraceEvent`, `TraceLease`, and
immutable `TraceSnapshot`. It is application-scoped and opt-in through
`create_app(trace_queue=...)`; normal bootstrap leaves it absent. It is no
runtime producer and no persistence worker.

Provisional defaults are 4096 queued events, 8 MiB queued serialized bytes,
2048 bytes per event, 64 in-flight events, and 64 KiB in-flight serialized
bytes. These are laptop-scale safety values, not measured production capacity.
The queue enforces both count and exact serialized-byte limits, drop-newest
behavior, in-flight ownership, saturation counters, and closure. Serialized
bytes exclude Python object overhead and process memory.

`submit(event)` and `submit_nowait(event)` are synchronous, nonblocking operations
for the event-loop thread. They serialize and revalidate Stage 6.3 events, retain
immutable canonical bytes and the original event ID, and never perform I/O or
wait for persistence. Submission is not thread-safe and has no cross-thread
dispatch contract.

Once a queue establishes an event-loop/thread owner, submission and mutating
operations from another thread or event loop are rejected. Pre-loop synchronous
submission is allowed for test/composition startup, but that call establishes
thread ownership consistently before later loop use.

If cancellation occurs after an event wake-up but before lease transfer, the
acquire() performs no dequeue before a cancellation-safe notification handoff;
the item remains queued and queued-byte accounting is preserved.
This cancellation safety does not make cross-thread queue access safe.

`acquire()` transfers one queued event to a consumer lease. `complete(lease)`
and `discard(lease)` require exact ownership and release count/byte resources.
Double completion and unrelated-owner completion fail. Cancellation during
acquisition does not create a lease; cancellation after acquisition requires
the consumer to complete or discard it explicitly.

Closure rejects submissions, wakes waiting consumers and preserves accepted
queued events until acquired or process termination. In-flight work may finish
after closure. Repeated close calls are harmless. Queue completion proves only
that a consumer accepted ownership, never database persistence or exactly-once
delivery.

Later integration must provide owner-specific event production; Stage 6.5 provides opt-in persistence. No
queue submission failure changes authentication, RPM, guardrails, provider,
accounting or streaming decisions.

## Stage 6.5 SQLite trace persistence

`TracePersistenceConfig` validates a database path, batch count/bytes,
collection interval, busy timeout, retry count/delay, shutdown deadline,
database and in-flight limits, WAL checkpoint and synchronous settings.
Provisional defaults use 64 events and 64 KiB per batch, 50 ms collection,
50 ms busy timeout, three attempts, 50 ms retry delay, five-second shutdown,
256 MiB database limit and 64 KiB in-flight bytes.
The batch byte limit must be at least the 2048-byte maximum encoded event size.
An invalid submitted batch with at most 64 events receives one fixed status per
event; larger direct submissions are rejected before allocating result vectors.

`SQLiteTraceStore` owns one SQLite connection on a single dedicated writer
thread and initializes a versioned schema. Event IDs are primary keys. Identical
payloads return identical replay; conflicting duplicate IDs fail explicitly.
SQLite operations execute through a bounded thread executor and never run on
the gateway event loop.
Concurrent initialization and closure calls cannot queue duplicate control jobs
behind the writer. Canceling an async waiter does not cancel its synchronous job.
An injected queue or store can be claimed by only one application lifespan;
closed resources cannot be reused. Queue leases require exact object ownership,
and multiple requeues follow reverse acquisition order to preserve FIFO.

`TracePersistenceWorker` acquires queue leases, collects a bounded FIFO batch,
submits one persistence operation, completes successful/identical leases,
retries only transient lock or uncertain commit outcomes, and discards invalid,
permanent, capacity or conflicting outcomes. Cancellation before a write discards
the lease. Cancellation during a write retains the lease and its bytes until the
dedicated writer thread finishes, then a loop-thread callback discards it once.
An unexpected worker failure closes optional queue admission.

Shutdown closes queue admission, stops further acquisition, and shares one
absolute deadline across worker drain and storage closure. An active write keeps
the connection open after deadline exhaustion and remains tracked.
A main-file `max_page_count` setting is checked against existing databases.
Pre/post transaction file-size checks include WAL, SHM and journal sidecars;
`journal_size_limit` and checkpointing do not guarantee a hard WAL cap. No
automatic retention deletion is enabled. Local operators must set storage,
backup, retention and aggregate-disk policies before production use.
A blocked SQLite thread or process crash cannot be hard-stopped or guaranteed
lossless. Persistence remains opt-in and does not activate runtime event
production or retrieval.

## Stage 6.6 opt-in provider attempt metrics

`ProviderMetrics` is an application-owned, process-local optional observer. It
receives only executor-issued `ActualAttemptEvidence` at the JSON adapter call
or first pull of a lazy stream. `ProviderMetricConfig` requires a nonempty tuple
of trusted registered provider/model targets. Provider labels are at most 32
characters and model labels at most 128 characters; request, trace, attempt,
event, team, prompt and exception values are never series labels. Ordinary
bootstrap has no metrics instance. Injected metrics must match the application
registry, optional trace queue and executor, and cannot be shared across app
lifespans. Standalone executors remain usable without metrics.

Defaults and hard bounds are 16/32 maximum series, 128/1024 maximum active
measurements, 128/256 samples per series **for each** of total and first-choice
chunk latency, and 4096 maximum aggregate retained samples. Configuration
requires `2 × max_series × observations_per_series` not to exceed the aggregate
cap. The oldest sample in a full per-series count window is evicted. These are
object and sample bounds, not measured Python memory or process RSS limits.
Counters saturate at `2^63−1`; saturation loses later exact counts. Snapshots
are immutable and sorted lexically by trusted provider/model. No historical
attempt ID set is retained; active measurement tokens are exact-object-owned
and capped, while overflow completion ownership is retained separately up to
the same active limit. Duplicate or foreign completion cannot change counters.
When both active and overflow ownership are full, later actual calls may not
receive a telemetry token and are not counted as complete by telemetry. The
implementation cannot guarantee complete observed totals under arbitrary
capacity exhaustion. Provider invocation and circuit behavior are unchanged.

An actual adapter call increments the attempt count once. Initial, retry and
fallback counts mark actual invocations only. Initial means neither retry nor
fallback. The accepted executor sets retry for a
local attempt after the first, and fallback for the first attempt on a later
provider. The executor conditions are mutually exclusive: the fallback
attempt is retry false/fallback true, and a later retry of that provider is
retry true/fallback false. Successful and normalized provider-failed
terminal attempts are known outcomes. Success and failure rates divide by their
sum, returning unavailable (`None`) for zero. Cancellation and unknown outcomes
are separate; active attempts are never completed failures. Retry and fallback
rates divide by actual attempts, returning unavailable for zero. All counters
are process lifetime; rate denominators are lifetime counts. Request admission
and request success/failure metrics remain future work and are never mixed with
attempt denominators.

An injected monotonic nanosecond clock measures JSON adapter-call duration and
stream duration through upstream iterator closure. Backoff, routing, financial
authorization and reconciliation are outside those intervals. The first stream
chunk with choices has a separate latency; usage-only metadata does not claim
first-choice latency. This is time to first observed choice-bearing chunk, not a
verified time to first token. Valid durations are nonnegative and at most the
provisional 24-hour event bound. Invalid clocks or elapsed values produce an unknown duration diagnostic while
retaining the terminal outcome. Terminal attempt events permit `elapsed_ms=None`;
they do not fabricate duration. P50 and P95
sort bounded integer nanosecond samples, use nearest rank
`ceil(N × percentile)`, then convert to milliseconds. The count window includes
known-duration terminal success, failure, cancellation and unknown outcomes;
active attempts have no duration sample. First-choice observations have their
own count window. Neither window represents unlimited history or measured
production performance.

When an optional Stage 6.4 queue and trusted bound correlation exist, the
observer submits version 1 `ActualAttemptEvent` start and terminal events
without waiting for SQLite. Event IDs are stable per submitted event and both
events carry the same trusted actual-attempt ID and team/request/trace binding.
The current event schema encodes cancelled and unknown terminals as
`abandoned`; metric snapshots keep them separate. Stage 6.7 telemetry can attach
validated usage to terminal metric snapshots and may emit usage through existing
attempt event fields. Modeled expenditure remains separate and is not Redis
settlement. Queue overflow or event serialization failure
increments a local diagnostic and cannot modify independent attempt counts,
provider calls, retries, circuit permits, streaming commitment or Redis
financial liability. Persisted events may be incomplete; they are not a
financial ledger or an authoritative source for provider reliability.
WAL with `synchronous=NORMAL` does not guarantee that every acknowledged commit
survives sudden power loss. The main database page cap, advisory journal limit,
WAL checkpoint setting and sidecar size checks do not impose one hard aggregate
disk quota. A process ending before a deferred loop callback runs may leave
bounded leases unresolved until exit.

## Stage 6.7 token and expenditure telemetry

Stage 6.7 adds bounded, application-owned usage and modeled-expenditure
observation. It does not create a ledger or change Redis accounting state.
`TokenUsage` is accepted only as complete, consistent provider-reported usage.
Missing usage is `unknown`, malformed or inconsistent usage is `invalid`, and
known zero remains a known observation. No usage estimate is fabricated from
response text.

Expenditure telemetry separates `estimated`, `validated`, `reserved`, `settled`,
`uncertain`, and `unavailable` categories. Validated usage uses the existing
exact 10^-24 INR arithmetic and original attempt pricing snapshot. Reserved,
settled and uncertain values describe separate accounting evidence and are never
deduplicated into one Redis-style ledger. Telemetry snapshots expose only
observed modeled values, not provider invoices or production billing.

Usage and expenditure ownership are retained separately by actual-attempt ID,
bounded to 1024 entries each. Duplicate or foreign observations are rejected.
Each replay window is bounded at 1024 attempt IDs and can evict older replay
evidence. Runtime terminal completion is owned by the active/dropped measurement
lease and a 1024-entry completed-attempt set; a repeated terminal call for the
same actual attempt is rejected even after replay-window eviction.
Counters saturate; token totals use signed 64-bit saturation and monetary
aggregates stop at `10^60-1` units. Unknown expenditure carries no modeled cost.
JSON and streaming success paths observe terminal usage. Streaming uses only one
terminal usage-only chunk after the finish marker; metadata-only and malformed
usage do not create known usage.
Expenditure category transitions are not lifecycle-fenced in Stage 6.7. The
implementation rejects repeated observations within the replay window and does
not add estimated, reserved, settled and uncertain categories into a provider
billing total. Cross-category transitions require trusted lifecycle integration
and remain deferred.
Expenditure category transitions are not lifecycle-fenced in Stage 6.7. A
second category for the same attempt is rejected as duplicate; estimated,
validated, reserved, settled and uncertain transitions remain deferred to a
future lifecycle integration. Telemetry category totals are not provider billing.

At the Stage 6.7 checkpoint, no public metrics endpoint or trace retrieval was
enabled. Trace queue or
serialization failure cannot change provider execution or Redis accounting.
The standalone Stage 6.7 telemetry remains opt-in and application-owned.

## Stage 6.3 source checkpoint: event schemas and actual-attempt identity

`services.gateway.observability.attempts` defines immutable canonical lowercase
UUID4 hex `ActualAttemptId` and `ActualAttemptEvidence`. The executor creates a new
ID immediately before calling `adapter.complete()` or first pulling a lazy
`adapter.stream()` iterator. Iterator construction, cache hits, chaos skips,
circuit denial, financial denial and expired pre-invocation deadlines create no
actual-attempt ID. Each actual retry and fallback has its own ID; one invocation
retains its ID through its terminal `AttemptRecord`. The evidence carries the
trusted resolved provider/model, bounded sequence and retry/fallback flags, and
request/trace/team only when supplied by the existing trusted context. Standalone
execution is allowed to lack request correlation. An adapter invocation does not
prove a remote provider received or processed the request. The optional
`AttemptRecord.actual_attempt` preserves existing callback timing and return
contracts; it is excluded from legacy record comparison and repr. Streaming
attempt records remain terminal records, not a new start callback. Identity
construction failure before invocation reduces availability, while existing
permit and uncertain-financial cleanup must still run; it must never authorize
another request or fabricate a successful attempt.

`services.gateway.observability.events` defines immutable `TraceEventV1`
subtypes: `request_ingress`, `authentication`, `rpm_admission`,
`guardrail_decision`, `cache_decision`, `actual_attempt`, `synthetic_decision`,
`circuit_decision`, `accounting_outcome`, `stream_lifecycle`, and
`request_finished`. Their `outcome` values are fixed by each class. The attempt
outcome allowlist includes `started`, `success`, `abandoned`,
`deadline_exceeded` and the executor's normalized provider-error categories.
Authentication success requires a team; ingress is anonymous; other decision
events require a validated team; successful request completion requires a team.
`ActualAttemptEvent.from_evidence()` rejects differing team, request or trace
IDs and uses only the trusted target stored in evidence. Direct construction or
deserialization establishes structural validity only, never trusted execution
provenance. No producer for these events is currently connected.

`EventId` is a separate immutable 32-character UUID4 hex value. Event IDs survive
canonical serialization and parsing unchanged; they permit future deduplication
but cannot guarantee exactly-once delivery. Timestamps are timezone-aware UTC
`datetime` values serialized as `YYYY-MM-DDTHH:MM:SS.ffffffZ`; wall clocks do
not determine elapsed time or a globally reliable order. Measured durations are
integer monotonic milliseconds from 0 through 86,400,000 (a software bound, not
an SLA). `UsageSnapshot` has the accepted actual-token bounds and sum invariant;
`usage_status=unknown` keeps usage absent, while known zero is explicit.
`AccountingOutcomeEvent` distinguishes confirmed `settled` expenditure from
`uncertain` held liability; both use accepted exact `AttemptCost` storage units of
`10^-24` INR. Authorized, settled and uncertain accounting outcomes require
the matching actual attempt ID; denied, unavailable and released outcomes do not
carry attempt or cost evidence. A cache hit has no attempt, usage or expenditure
fields. Events
cannot recompute or authorize financial mutations; Redis remains authoritative.

The serializer emits sorted-key, compact UTF-8 JSON with exact class fields,
`schema_version=1`, fixed event type and scope, and at most 2048 encoded bytes.
Provider and model identifiers, team IDs, numeric values and nested usage are
bounded. No arbitrary metadata, prompt, response, tool arguments, credential,
PII value or exception text field is available. The parser checks bytes before
decoding, rejects malformed Unicode, duplicate keys, nonfinite numbers, unknown
fields/types/versions, contradictions and noncanonical encodings, and preserves
the original event ID. Validation failures have a fixed sanitized diagnostic;
raw rejected bytes are not logged. Allowlisted identifiers still require a
trusted producer and tenant checks at retrieval. Stage 6.4 needs a bounded
nonblocking queue for these immutable encoded bytes; later stages need owner
hooks, worker persistence, retention, metrics and tenant-isolated retrieval.

## Stage 6.2 source checkpoint: request correlation identity

Stage 6.2 adds `services.gateway.observability.correlation` identity infrastructure
only. `RequestId` and `TraceId` are separate immutable values containing exactly
32 lowercase hexadecimal characters from a valid UUID4; `new()` uses `uuid4()`.
`RequestCorrelation` contains those IDs and an optional authenticated team ID.
Its public constructor creates only an unbound context. `bind()` accepts an exact
`AuthenticatedTeam`, preserves both IDs, permits repeat binding to the same
team, and rejects a different team. These values are observation context, not
authentication, provider authorization, or financial permits. A client header,
request body, or provider field cannot supply them. UUID4 provides very low
collision probability, not a mathematical uniqueness guarantee.

`GatewayApplication.__call__` creates one context at HTTP ASGI ingress and owns
its token through the full response and owned-stream cleanup. The context also
resides in that request's ASGI `scope["state"]`; it is removed in `finally`.
`get_authenticated_team()` binds only after `AuthService.authenticate()` returns
a trusted team and a gateway correlation context exists. The reusable auth
dependency also works in plain FastAPI compositions without that gateway owner;
it authenticates there without creating an implicit trace context. Authentication
failure leaves a gateway context unbound. A gateway-owned scope carries a separate
internal required marker. If its ContextVar and scope snapshot unexpectedly go
missing or disagree, authentication cannot silently take the standalone path:
the gateway returns its sanitized internal-error response. Existing RPM
`RateRequestId` remains a separate admission idempotency value. Neither the
accounting reservation identity nor synthetic chaos evidence is repurposed as a
trace or attempt ID.

A `ContextVar` exposes the immutable current context across awaits and the
controlled child tasks used by SSE preparation and delivery. The ingress owner
resets its token on normal completion, handled errors, and cancellation. A
newly created asyncio task inherits a snapshot of its creator's context;
binding the parent later does not update an already-created child, and resetting
the parent does not erase a child task's inherited value. Future
background telemetry must therefore pass sanitized event values, not retain a
request context in detached tasks. Existing stream cleanup and disconnect tasks
remain joined under their accepted lifecycle. Request-scope state and context
are never financial or tenant authorization sources. An internal correlation
creation failure returns the existing sanitized 500 envelope with a fixed log
message; it cannot cause provider replay or relax mandatory controls.
Ingress and trusted-team binding install the ContextVar before publishing their
scope snapshots, so a failed install cannot leave a partial identity in scope.
If snapshot publication fails, its new token is reset. The ASGI owner retains
the ingress token. Normal exit validates that token against the scope owner and the
current snapshot before removing either; a wrong token or another task cannot
clear a different request. If internal scope bookkeeping is damaged during
delivery or cleanup, the gateway uses its original local token to discard the
snapshot and restore the prior context without masking an original failure or
cancellation. The fallback logs only a fixed diagnostic. These checks protect
internal ownership; they do not make correlation an access-control credential.
This treats a corrupt or unavailable **internal correlation invariant** as a
sanitized HTTP 500, which can reduce request availability. It is distinct from
the optional trace submission, queue and storage failures proposed for later
stages: those must not block or authorize requests. This fail-closed choice
preserves security controls but should be reviewed against any later organizer
availability requirement before production activation.

Request and trace IDs persist across actual retries and fallback in one request.
The executor now issues a separate actual provider-attempt ID at its invocation
boundary. `AttemptRecord.sequence` and accounting reservation IDs remain distinct;
the event producer still needs owner-specific observation hooks. Cache hits,
chaos skips, circuit denials, guardrail rejections and financial denials must not
invent attempts.
Existing callbacks also do not cover every failure or downstream-delivery
boundary. Correlation alone does not emit trace events, persist traces, or
measure latency.

## Existing boundaries and ownership

The authenticated chat route in `services/gateway/api/chat.py` applies an optional
RPM admission and owns request-local ASGI state. `ChatService` prepares a protected
effective request, routes, checks cache eligibility, invokes the executor when
needed, and protects complete output. `ResilienceExecutor` owns actual attempt,
circuit, retry/fallback, deadline, and financial-invocation boundaries.
`BudgetAttemptAccounting` and the Redis reservation service own financial state.
`OwnedStreamingResponse` owns downstream SSE completion and closure. Application
lifespan in `create_app()` owns shared clients and shutdown.

Existing `on_attempt`, `on_synthetic`, and `on_execution` callbacks and the
request-local `_tomato_execution_evidence` are reusable observation seams.
`AttemptRecord` contains provider, model, sequence, fixed outcome, retry and
fallback flags. `ExecutionResult` and `ExecutionStream` provide trusted executor
evidence. The RPM `RateRequestId` is scoped to one admission and is not a general
trace ID. Fixed `tomato.gateway` log messages provide safe operational diagnostics,
not durable traces. No callback is an accounting ledger or proof of HTTP delivery.
These callbacks do not cover every boundary: `on_attempt` currently records
completed JSON attempts, not invocation starts or stream attempts;
`on_execution` follows successful JSON execution and runs from streaming cleanup,
but is not a general failed-request or delivery-final observer. The current
records contain no attempt duration, circuit decision, reservation identity,
settlement result, cache outcome, or output-protection result. Future producers
must be added at those owners, with observer failures isolated so they cannot
mask the original failure or cancellation. Do not infer missing events from a
successful callback or request-local evidence snapshot.

## Proposed lifecycle and correlation

1. At ASGI ingress, mint an opaque, server-owned request ID and monotonic start.
   Ignore an untrusted client correlation header for authorization or identity.
   Pre-authentication failures may emit only anonymous, aggregate-safe outcomes.
2. After authentication, bind the validated `AuthenticatedTeam.team_id` to an
   internal trace ID and request context. The context belongs to this request,
   including its SSE lifetime. The RPM admission may retain its distinct
   idempotency ID; record a sanitized admission outcome, never the key or digest.
3. Record original-input topic and PII decisions as fixed outcomes. Neither
   matched text nor detected PII enters telemetry. Record routing strategy,
   candidate count, cache eligibility/hit/miss/bypass, and selected target only
   from trusted policy, registry, and executor evidence.
4. Assign an attempt correlation ID before each **actual** provider invocation.
   Record circuit admission or denial, financial authorization, retry/fallback,
   normalized provider outcome, validated usage, and reconciliation outcome at
   the appropriate owner boundary. Synthetic chaos skips have no attempt ID,
   provider call, reservation, or provider-failure count. A circuit denial is a
   decision, not an actual provider attempt.
5. Record output protection and final request outcome. A cache hit is a request
   event and does not create an attempt or new provider expenditure. A successful
   provider attempt can still lead to an output rejection; these are separate
   facts. Use the last successful executor attempt for provider identity, never
   a model value in an untrusted response body.
6. For SSE, finalization belongs to the response owner after terminal delivery,
   disconnect, cancellation, or failed cleanup. Receipt of an upstream chunk
   does not prove downstream commitment or successful completion. A successful
   DONE marker is only a clean-stream outcome. Finalization is best effort and
   does not delay or replay provider work.
7. The request owner submits immutable, sanitized events to a bounded local
   queue. A lifespan-owned worker persists them asynchronously. Telemetry
   submission and persistence are outside financial and policy decisions.

Identity ownership is separate: the future ASGI ingress boundary mints the
request ID; the trace context owner mints a distinct trace ID and binds it to
the authenticated team after successful authentication; the executor mints an
attempt ID only for an actual invocation; accounting alone mints and validates
reservation/operation identities; and chaos keeps its own synthetic evidence.
The current RPM service mints a separate admission idempotency ID. None is an
alias for another, and no client-supplied value establishes tenant ownership,
provider eligibility, or financial authorization. Use ASGI request scope or a
context variable whose token is reset in `finally`; no process-global mutable
request identity may leak across concurrent requests.

Request-level events cover admission, protection, routing, cache, final HTTP/SSE
outcome, and request latency. Attempt-level events cover actual invocation,
provider outcome and latency, retry/fallback, circuit permit, and accounting
outcome. A failed request may have zero, one, or several actual attempts. A
single request-final event is desired but cannot be guaranteed across process
crash or queue loss; metrics must disclose that limitation.

## Proposed version 1 event contract

Use an immutable `TraceEventV1` value built only from approved enums and bounded
trusted fields, plus a `TraceSink.submit_nowait(event) -> bool` interface. A
versioned serializer must reject unknown fields and oversized events before
submission; no arbitrary metadata or exception-message field is allowed. The
following bounds are **proposed**, not currently enforced: 2,048 UTF-8 bytes per
serialized event; 32 lowercase hex characters for server-generated event, trace,
request and attempt IDs; existing validated team IDs (1–64 ASCII characters);
registered provider/model identifiers subject to an explicit bounded allowlist
or normalization contract before persistence. No truncation of sensitive input
is permitted as a way to fit the bound: reject the event and count the drop.

| Field | Contract and source |
| --- | --- |
| `schema_version` | Integer `1`; incompatible versions fail closed at the worker. |
| `event_id` | Opaque server-generated ID, stable for persistence retry and deduplication. |
| `trace_id`, `request_id` | Opaque server-generated IDs; correlated within one process request. |
| `team_id` | Validated authenticated team ID, or absent for anonymous aggregate-only outcomes. |
| `event_type`, `scope` | Fixed enum and `request` or `attempt`; no free-form names. |
| `attempt_id`, `attempt_sequence` | Present only for actual attempts; sequence matches executor evidence. |
| `provider`, `model` | Registered target from trusted routing/executor evidence, never response metadata. |
| `timestamp_utc` | Strict timezone-aware UTC timestamp, validated and serialized canonically; not used for elapsed calculations. |
| `elapsed_ms` | Finite nonnegative bounded monotonic duration from the owning operation; no wall-clock subtraction. Exact maximum is a later schema decision. |
| `outcome` | Fixed normalized enum such as admitted, denied, success, provider_failure, cancelled, or unknown. |
| `cache_outcome`, `guardrail_outcome`, `financial_outcome` | Separate fixed enums; `not_applicable` differs from `unknown`. |
| `prompt_tokens`, `completion_tokens`, `total_tokens` | Validated actual usage only, or absent. Estimated tokens use separate names if later needed. |
| `accounted_cost_units` | Canonical nonnegative integer units of `10^-24` INR from confirmed accounting outcome, or absent; use the accepted accounting magnitude bound and no float conversion. |
| `completion_state` | Fixed request/SSE state: complete, failed, disconnected, cancelled, or unknown. |

The initial event allowlist should be small: `request_admitted`,
`input_protection`, `route_selected`, `cache_decision`, `attempt_started`,
`attempt_finished`, `circuit_decision`, `financial_decision`,
`output_protection`, `stream_finished`, and `request_finished`. An event may
contain only fields appropriate to its type and scope. A trusted financial
settlement ID can support later correlation, but it must not be treated as a
telemetry-controlled mutation key. Future schema constructors must use strict
types, existing validated domain values, explicit enum allowlists, bounded
numeric magnitudes, UTC timestamp checks, cross-field rules, and canonical
serialization followed by the final byte-size check. Arbitrary `dict` metadata,
`str(exception)`, and `repr` of payload-bearing objects are forbidden. Unknown
provider usage remains `null`/absent,
not zero. Cached historical usage must not appear as new attempt usage or new
accounted expenditure. A successful HTTP outcome is not evidence that all trace
events were persisted.

No prompt, raw response, tool argument, credential, API key ID/digest, detected
PII, arbitrary exception text, request body, cache key, or unbounded metadata
may enter an event, log, label, or trace-store index. Display and repr methods
must also avoid these values. Error categories come from existing normalized
contracts; an unknown exception becomes a fixed `internal_error` category.

## Queue, worker and persistence proposal

Use one application-lifespan-owned bounded in-process `asyncio.Queue` per gateway
process. `submit_nowait` validates an event and uses `put_nowait`; on full queue
it drops the **new** event and increments a local bounded-cardinality drop
counter. It never waits for space, spawns per-request tasks, or falls back to
synchronous persistence. Queue depth, drops, persistence failures, and worker
health must be visible through safe local operational counters/logs even when
the trace store is unavailable. The capacity is a configurable bounded value
chosen after memory testing; no capacity or throughput claim is made here.
Bound both event count **and** serialized bytes. Enqueue immutable encoded bytes
only after the per-event size check; cap aggregate queued bytes as well as count,
and cap worker in-flight batch bytes. A count limit by itself does not bound
memory: Python object overhead, encoding copies, producer temporaries, worker
batches, and any storage-driver buffers add memory beyond `count × event_size`.
Stage 6.4 must establish a tested per-process memory budget and reject an event
before enqueue when either queue bound would be exceeded. The proposed 2,048-byte
event cap is not a measured process-memory bound.

One supervised worker per process batches bounded event counts and persists with
a finite per-batch timeout. A malformed event is rejected without poisoning the
whole queue. A failed batch has a bounded retry policy or is dropped with a
counter and fixed diagnostic; it must never create an unbounded retry buffer.
If the worker exits unexpectedly, the supervisor marks it unhealthy and drops
new submissions until bounded restart or shutdown. Startup creates the worker
only after its sink is configured. Shutdown stops admission, drains for a finite
deadline, cancels and awaits the worker, closes owned storage, and reports
undrained count. Cancellation of an HTTP request does not cancel the worker or
accounting cleanup. Cancellation of the worker must close owned resources and
propagate through lifespan. A process crash loses queued events and may leave
persisted events without a request-final event. This is **best-effort telemetry**,
not durable or exactly-once delivery.

For zero-cost local development, SQLite with a bounded local file, WAL mode,
single writer, schema version, indexed `(team_id, timestamp_utc, trace_id)`, and
explicit retention is the preferred first persistence candidate. It works on
Windows/Python 3.11 without another service, but is local to one process host,
has writer and disk-capacity limits, and needs retention and tenant-scoped query
tests. The lifespan must own one controlled writer connection and close it after
the worker stops. Persist a bounded batch in one transaction with a unique
`event_id`; an ambiguous retry must reuse that ID. Configure a finite SQLite
busy timeout, handle lock contention and disk-full errors as telemetry failures,
and bound the database file plus WAL and temporary files. Retention pruning must
be bounded and transactionally safe; it is not an unbounded request-path job.
Synchronous `sqlite3` calls inside an asyncio worker can block the event loop.
Stage 6.5 must choose and test a bounded single-writer offload or suitable async
database access; do not create unbounded threads or write tasks. An asyncio
timeout does **not** stop an underlying SQLite call or thread. Verify a finite
busy timeout, cooperative interruption and writer termination under lock/disk
failure before claiming bounded shutdown. If that cannot be established, stop
new submissions, report loss, and do not claim complete drain or a stopped
writer. A JSONL file is simpler but weak for indexed tenant retrieval, retention,
and crash recovery. Existing Redis could hold a bounded short-lived stream, but
it shares capacity with mandatory RPM and financial state; Redis `noeviction`
and AOF do not make telemetry exactly once or safely isolated. PostgreSQL is a
later multi-host option already named in architecture documents, with greater
operational cost. The original organizer storage requirements are unavailable;
revisit this choice when they are supplied. Do not put a trace queue into the
mandatory accounting Redis instance without capacity isolation and failure
analysis. Retention duration, maximum database size, archival, and deletion
policy require a deployment decision before production use.

## Failure, privacy and financial independence

Telemetry validation, queueing, worker, and storage errors are optional and
cannot change authentication, RPM, input/output protection, provider eligibility,
cache isolation, response commitment, or provider replay decisions. Mandatory
accounting and usage reconciliation retain their fail-closed behavior. A trace
write failure cannot release a reservation, reverse expenditure, or request a
second provider invocation. The financial ledger remains the authoritative
source; telemetry is a possibly incomplete projection of confirmed outcomes.
Request cancellation must propagate; existing accounting uses bounded
best-effort cleanup and conservatively retains IN_FLIGHT or UNCERTAIN liability
when confirmation is unavailable. Cancellation does not promise completed
settlement or a final trace event. An ambiguous Redis mutation is not resolved
by telemetry. The independent worker can continue its bounded work after the
request ends, but its own cancellation and shutdown remain lifespan-owned.

Trace storage and retrieval enforce authenticated team scoping at the query
boundary, not through a client-supplied team ID alone. Internal operators need a
separate explicit authorization path; Stage 6.9 exposes only tenant-owned reads.
IDs should be opaque and unguessable but are correlation aids, not authorization
tokens. Storage encryption, backup, retention and deletion requirements remain
deployment decisions. Metric labels should be limited to fixed enums and a
small controlled provider set; team, trace, request, attempt, model, prompt and
cache IDs must not become labels.
Restrict database files and backups to the service account and approved
operators. Tenant filters must be applied before pagination, with cross-team
tests; a trace ID alone grants no access. Administrative cross-team retrieval
needs separate authorization and audit policy. Use only fixed sanitized
diagnostic messages for storage errors, never SQL parameters or event payloads.

## Proposed metric definitions

All metrics below require an explicit observation window. Missing events and
queue loss make persisted-event counts incomplete; in-process counters are also
lost on restart. No latency or reliability benchmark has been measured.
Persistence retries can duplicate events unless a stable `event_id` and unique
store constraint are used. Deduplication reduces duplicate counts but cannot
recover dropped events or missing terminal outcomes. Telemetry-derived totals,
especially expenditure, are incomplete operational estimates and must not be
reported as an authoritative invoice or financial ledger.

| Metric | Numerator / unit and denominator or population |
| --- | --- |
| Total requests | One authenticated chat request at route admission; anonymous/auth failures are a separate ingress count. |
| Successful requests | Request-final outcomes delivered successfully; success rate denominator is total admitted requests in the same window. |
| Failed requests | Request-final failures, including protected rejection or terminal stream failure; failure rate uses total admitted requests. Cancellation/disconnection is a separate outcome, not silently success. |
| Provider attempts | Actual adapter invocation starts only; per-request attempt average divides by admitted requests. Synthetic skips and circuit denials are excluded. |
| Provider failures | Actual attempt outcomes normalized as provider failures; failure rate divides by completed actual attempts with known outcomes. Unknown/cancelled outcomes are reported separately. |
| Retry count | Actual invocations with executor `retry=True`; divide by actual attempts or admitted requests only when the metric name states which. |
| Fallback count | Actual invocations with executor `fallback=True`; same denominator rule as retry. |
| Circuit outcomes | Counts of admitted, denied, probe, and completed permit decisions; denominator is circuit admission decisions, not provider attempts. |
| Cache hits/misses | Eligible lookup outcomes; hit rate divides by eligible lookups. Bypasses and unavailable decisions are separate, not misses. |
| Guardrail rejections | Requests rejected by each fixed input/output protection category; rate divides by requests reaching that specific guardrail boundary. |
| Request latency | Monotonic ingress to final HTTP/SSE lifecycle outcome, including cache and protection; no duration is claimed for missing finals. |
| Attempt latency | Monotonic actual adapter invocation start to its terminal outcome; excludes pre-invocation circuit and financial work. |
| P50/P95 latency | Nearest-rank quantiles of known completed durations in the stated window and population; include sample count and distinguish request from attempt latency. |
| Validated token usage | Sum of validated actual provider prompt/completion tokens from actual attempts; unknown usage contributes to unknown count, not zero. Cached historical usage is excluded. |
| Accounted expenditure | Sum of confirmed ledger-settled incremental cost units in `10^-24` INR, from authoritative accounting evidence; held/uncertain liability is separate and must not be called expenditure. |
| Unknown usage | Count of actual attempts requiring usage whose terminal validated usage is unavailable; divide by such attempts, not all requests. |
| Queue depth | Current local enqueued event count and configured capacity per process; a gauge, not a rate. |
| Dropped trace events | Local count by fixed reason: full, invalid, worker_unavailable, shutdown; divide by total submission attempts for drop rate. |
| Persistence failures | Failed bounded write batches, with attempted batch count as denominator; count affected events separately to avoid treating a batch as one event. |

## Proposed staged implementation roadmap

Each stage preserves default-disabled accounting and guardrail bootstrap, adds
deterministic tests, and distinguishes mocked integration from real Redis and
live-provider evidence. Stage 6.1 is this architecture checkpoint only.

| Stage | Dependency and acceptance target | Operational limit |
| --- | --- | --- |
| 6.2 Request correlation | Server-owned ingress/request/trace IDs, auth binding, SSE lifetime and cancellation tests; no trust in client IDs. | In-process context only. |
| 6.3 Event contracts | Versioned immutable schema, enum and size validation, privacy and repr tests, executor evidence mapping. | No producer queue or persistence. |
| 6.4 Bounded queue | Lifespan owner, nonblocking submission, full-queue drops, counter and shutdown tests. | Events remain volatile. |
| 6.5 Persistence worker | Bounded batches/timeouts/drain, SQLite migration, retention and failure tests. | Local best-effort store; no multi-host durability. |
| 6.6 Provider metrics | Trusted attempt/circuit/retry/fallback timing and denominator tests. | Static provider set; no performance claim. |
| 6.7 Usage and expenditure | Validated usage and confirmed ledger outcome projection; unknown and cached semantics tests. | Ledger remains authoritative. |
| 6.8 Cache and guardrail metrics | Fixed decision outcomes at protected boundaries and isolation tests. | No raw PII or cache keys. |
| 6.9 Trace retrieval | Authenticated tenant filter, bounded pagination and corrupted-evidence tests. | Operator access and production retention policy unresolved. |
| 6.10 Gateway integration | End-to-end JSON/SSE, cancellation, queue loss, worker failure, accounting independence and local Redis regression. | Live provider and deployment acceptance separate. |

Before 6.2, obtain or confirm the original organizer statement, select retention
and storage limits, and approve the exact event allowlist. None of the proposed
contracts by itself establishes completion; implemented checkpoints are noted
above with their actual scope.
