# Tomato AI Platform

An internal multi-provider LLM gateway planned for about 40 product teams. The current gateway has team-key authentication, Gemini and Groq provider adapters, and an OpenAI-compatible Chat Completions subset with JSON and SSE responses. Stages 3–5 add trusted routing and resilience, optional accounting integration, and optional guardrail/cache integration. Normal public accounting and guardrail enforcement remain disabled by default. Production persistence and live provider compatibility remain pending. Stage 6.1 documents the proposed [observability architecture](docs/OBSERVABILITY_ARCHITECTURE.md); Stage 6.2 adds internal request correlation identity; Stage 6.3 adds structural event schemas and executor-owned actual-attempt identity; Stage 6.4 adds an opt-in bounded in-memory trace queue. Stage 6.5 adds opt-in SQLite storage and a supervised worker with bounded batches/retries. Stage 6.6 adds opt-in bounded provider attempt metrics and owner-specific provider trace events. Stage 6.7 adds bounded token and modeled-expenditure telemetry, not provider billing or public Redis settlement changes. Stage 6.8 adds opt-in bounded cache and guardrail decision metrics at actual operation boundaries. Stage 6.9 adds opt-in authenticated, tenant-scoped trace retrieval. No public metrics endpoint exists.

Stage 6.10 connects opt-in request, provider, circuit, accounting, cache and
guardrail events to the bounded queue, SQLite worker and authenticated trace
endpoint. Configure a trace queue and SQLite persistence explicitly in
`create_app`; the module-level bootstrap remains unchanged. Trace delivery is
best effort and Redis remains the financial authority. The trace endpoint
returns only events bound to the authenticated team; unbound ingress and failed
authentication events are not tenant-retrievable. There is no public metrics
endpoint or live-provider certification.
The [Stage 6.10 acceptance matrix](docs/M6_OBSERVABILITY_ACCEPTANCE.md) records
source and regression evidence for all 60 requested scenarios.

## Control-plane integration (Stage 7)

The gateway can be explicitly composed with an immutable, validated control-plane
snapshot and an application-scoped prompt registry. Authentication supplies the
team identity; each request captures one snapshot and uses its exact team
configuration, provider/model policy, pinned prompt binding, and captured budget
ledger identity. Snapshot activation affects later requests, not requests already
in flight. This is an in-process composition boundary, not a remote control-plane
service or a distributed policy propagation mechanism.

Prompt bindings select an exact globally unique prompt ID/version pair. Prompt
lifecycle activation is a separate process-local administrative facility: it
does not rewrite team bindings, snapshots, or repository configuration. Its
cross-tenant `history` view is trusted internal data and must not be exposed
through tenant-facing APIs. Redis remains the atomic financial authorization
boundary; configuration reconciliation is not a reservation or cross-component
transaction. See [control-plane architecture](docs/CONTROL_PLANE_ARCHITECTURE.md)
and [operations guidance](docs/CONTROL_PLANE_OPERATIONS.md) for trust boundaries,
capacity limits, content-based (non-generation-fenced) snapshot CAS, separate
ledger provisioning, and other operational constraints. Managed prompts do
not prevent prompt injection, synthetic adapters do not certify live providers,
and opt-in observability does not promise durable delivery.

## Local setup (Python 3.11)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e '.[dev]'
```

Copy `.env.example` to `.env` when local settings are needed. Keep `.env` private. The app reads `.env` from the working directory or environment variables. `API_KEY_PEPPER` must contain at least 32 bytes of protected material for authentication; no default team, key, or pepper is created. The in-memory team repository is for development and tests, and loses records on restart. Outside the gated evaluation hook, there is no public key-management route.

For the default `services.gateway.main:app` entry point, configure `GEMINI_API_KEY`, `GEMINI_MODEL`, and `GEMINI_MODEL_CAPABILITIES_JSON` for Gemini, or the corresponding `GROQ_*` variables for Groq. Each capability JSON value must be one object with **all eight explicit boolean fields**: `text_chat`, `streaming`, `function_tools`, `streamed_tool_calls`, `json_object_output`, `json_schema_output`, `token_usage_reporting`, and `streaming_usage_reporting`. Choose the values for the selected model from operator evidence; a declaration is provisional until live verified. A missing or invalid declaration leaves that provider unregistered. No provider request occurs during import or startup. For restricted evaluation provisioning, also set `ENABLE_EVAL_HOOKS=true`, `EVAL_DEFAULT_PROVIDER` and `EVAL_DEFAULT_MODEL` to a registered target, and enable/configure Redis with `ENABLE_REDIS_FOUNDATION=true` and `REDIS_URL`. The hook is disabled by default. Provisioning must remain behind restricted deployment ingress; the gateway does not authenticate the provisioner. Normal teams and their defaults still require trusted provisioning through `create_app` or future durable storage.

## Routed evaluation startup

The ordinary `uvicorn services.gateway.main:app` command activates Stage 3.10 routing when `ROUTING_CONFIG_FILE` names a valid operator-owned UTF-8 JSON file. Copy [the synthetic example](docs/routing-config.example.json) to `routing-config.local.json`, set `ROUTING_CONFIG_FILE=routing-config.local.json` in private `.env`, and edit the file's model IDs to match the registered `GEMINI_MODEL` and `GROQ_MODEL`. Set `API_KEY_PEPPER`, both providers' credentials and complete capability declarations, `ENABLE_EVAL_HOOKS=true`, `ENABLE_REDIS_FOUNDATION=true`, `REDIS_URL`, and `EVAL_DEFAULT_PROVIDER`/`EVAL_DEFAULT_MODEL` to a registered target. Run the gateway command below, then provision an evaluation key with `POST /api/eval/team` and use that key on `POST /v1/chat/completions` with `model: "auto"`. Provisioning creates the team's Redis budget state before returning its key; the ordinary bootstrap still does not activate the opt-in Stage 4.10 chat RPM or INR enforcement. Change `evaluation_policy.strategy` to `cheapest`, `fastest`, or `quality` between deployments to exercise each strategy. Restrict access to the unauthenticated provisioning route at deployment ingress.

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

Stage 4.9 provisions a Redis budget state for each evaluation team before its API key is issued, but does not connect request-time attempt accounting to public chat. `accounting_enforcement_active` remains false; the chat route does not consume evaluation RPM policy or enforce the initialized INR budget. `ResilienceExecutor` preserves its existing behavior when no accounting dependency is configured. Stage 4.8 adds standalone executor-level streaming accounting: it internally requests usage when needed and settles only one complete usage-only chunk after the finish marker and clean provider termination. Missing, partial, inline, pre-terminal, duplicate, malformed or unsupported usage retains the hold as `UNCERTAIN`; repeated snapshots are never summed. Retry and fallback attempts obtain independent accounting decisions, but circuit-open and synthetic-chaos candidates do not reserve funds. Missing pricing, insufficient budget and ambiguous Redis outcomes block provider invocation.

The Stage 4.6 ownership correction uses identity-bound, one-use authorization receipts. The trusted `BudgetAttemptAccounting` issuer creates a receipt only from a confirmed Redis `NEW` IN_FLIGHT transition. The executor consumes that exact issued object; copies, reconstructed objects, direct construction, and reuse fail. The in-process issuance table holds weak references and removes a receipt on consumption. Other accounting implementations are trusted only if they issue through the same internal confirmed-transition boundary; arbitrary malicious Python executing in the process is outside this guarantee.

### Standalone usage reconciliation (Stage 4.7)

The internal budget service now reconciles `IN_FLIGHT -> SETTLED`, `IN_FLIGHT -> UNCERTAIN`, and trusted late `UNCERTAIN -> SETTLED`. Complete validated provider-reported usage is captured with the original immutable price snapshot. Python computes the exact cost in `10^-24` INR units; one generation-fenced Redis CAS removes the original hold and adds the full actual cost. An excess charge creates a negative available balance and blocks new reservations. Confirmed zero usage settles zero; missing, malformed, conflicting, or incomplete usage cannot silently become zero. UNCERTAIN retains its hold and prior evidence until matching late settlement. Duplicate evidence is idempotent; ambiguous writes are not replayed automatically.

The executor uses a separate bounded, cooperative five-second cleanup allowance to attempt reconciliation after provider completion, failure, cancellation, or an expired provider deadline. If a provider failure's UNCERTAIN transition cannot be confirmed, retry and fallback stop with `ExecutionAccountingError`; liability stays held for operator reconciliation. Cancellation and deadline outcomes remain distinct. No cleanup guarantee is made for an uncooperative dependency. Provider-reported usage is modeled accounting evidence, not proof of final invoice charges. Historical records count toward the 1,024-record cap and financial records have no TTL. Gemini and Groq share the normalizer, but their actual streaming-usage and billing semantics have not been provider-verified; unsupported formats conservatively retain liability. SSE `[DONE]` means the output stream ended, not that financial settlement was confirmed. Public gateway accounting (including SSE) remains disabled. Stage 4.9 may provision an evaluation team's Redis budget state, but public chat RPM/budget enforcement begins only in Stage 4.10.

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

`POST /api/eval/team` accepts a JSON object with optional `rpm` (integer 1–10,000, default 60), `budget_inr` (exact rupees with at most two decimal places, 0–1,000,000, default 1,000), and `blocked_topics` (up to 32 nonblank strings of at most 100 characters, default empty). `0` budget is accepted as an explicit setting. Stage 4.9 validates and stores this policy and initializes a new Redis budget state before issuing the key; provisioning requires Redis configuration and confirmation. Missing configuration, collision or ambiguous initialization returns a safe 503 without delivering a key. The route still has no application authentication: the approved trust boundary is restricted deployment ingress, which must not expose this endpoint to untrusted callers. This restriction is external and is not verified by the gateway. Provisioning rollback never removes possibly initialized financial state. Request-time RPM/budget enforcement remains Stage 4.10, and there is no token-limit or budget-period field in the existing request contract. Extra fields and malformed values return a fixed, sanitized 400 error. A successful request returns HTTP 200 `{"api_key":"tomato_..."}` with `Cache-Control: no-store`. These bounds, defaults, status and response envelope are proposed local assumptions because the retained organizer brief does not specify them. Each call creates a new isolated team and key; the key is delivered once, and only its HMAC digest is stored. Evaluation teams and policies are in memory and disappear on restart.

Evaluation budget provisioning is not evidence that ordinary public chat calls are financially enforced. Stage 4.10 provides opt-in per-key RPM and per-attempt budget checks with authorization/accounting failure mapping before provider I/O; the normal bootstrap leaves enforcement inactive. Live streaming usage compatibility must be accepted separately for each provider/model; unverified targets remain ineligible for accounting-enabled calls.

Stage 4.10 source integration adds trusted injected seams for one RPM admission per authenticated chat request and for routed attempt accounting. The public bootstrap remains disabled and creates no normal-team limits or accounting eligibility. Trusted compositions must supply RPM policy, accounting dependencies and provider/model eligibility explicitly. Missing policy or eligibility fails closed and no accounting-free provider fallback is permitted in enforced mode. This is source integration only; production activation also requires normal-team provisioning, durable recovery, deployment-ingress verification, trusted pricing and provider/model live usage acceptance.

Insufficient modeled budget is temporarily surfaced through the existing safe `503/accounting_unavailable` contract. The dedicated `402/budget_exhausted` organizer contract remains pending; source accounting preserves `INSUFFICIENT` internally and never invokes a provider.

## Proposed Stage 5.1 guardrails and cache

Stage 5.1 is architecture documentation only. [The proposed guardrail and cache architecture](docs/GUARDRAIL_CACHE_ARCHITECTURE.md) describes deterministic blocked-topic matching, proposed local PII policy, output validation, exact-match team-isolated cache identity and conservative cache eligibility. It is not an implementation or organizer-approved contract.

Standalone input, PII and output evaluators exist, but no public gateway enforcement or cache source integration is active. Public accounting remains disabled. Guarded streaming is unsupported until an approved complete-output or incremental-inspection contract exists. The proposed 300-second TTL and 64 KiB cache-entry bound require developer approval; they are not current defaults.

Stage 5.2 adds immutable, team-bound guardrail policy snapshots and resolver contracts. Existing `EvaluationPolicy.blocked_topics` is adapted into normalized, deduplicated topic tuples. Missing policy, explicitly empty policy and unavailable policy remain distinct. No request rejection, PII detection, cache or streaming guardrail behavior is implemented.

Stage 5.3 adds a standalone deterministic text evaluator. It evaluates system/user/assistant/tool message content, tool call names/arguments and tool declarations. It does not call providers or modify RPM, budget or accounting state. The existing schema is text-only; unsupported content parts remain outside the implementation.

Stage 5.4 adds standalone deterministic PII detection for ASCII email candidates, explicitly supported phone formats, Luhn-valid payment-card candidates and Verhoeff-valid Aadhaar-like candidates. Trusted MASK/REJECT modes mask only free-text message content; detected PII in structured provider-bound fields is rejected. The async team-bound PII resolver is separate from Stage 5.2 blocked-topic policy. Detection is not semantic or identity verification; 256-message and UTF-8 byte limits apply after initial HTTP parsing. No public PII HTTP mapping, gateway enforcement, cache integration or provider activation exists.

## Stage 5.5 standalone non-streaming output protection

`services.gateway.guardrails.output.protect_response()` is a standalone evaluator over a normalized `ChatCompletionResponse` and its trusted, revalidated non-streaming `ChatCompletionRequest` context. It reuses the Stage 5.4 PII policy, detector, JSON-escape scanning, overlap handling and fixed placeholders. MASK is allowed only in ordinary assistant message text. Tool-call IDs, function names and arguments, response IDs/model names/finish reasons, and JSON or schema-constrained message content are not rewritten; PII in those fields rejects the response. Valid JSON content is treated conservatively as structured even without a JSON response-format request. Duplicate JSON object keys, nonstandard/non-finite JSON numbers, malformed tool arguments, malformed requested JSON, and malformed JSON-shaped content fail closed. JSON object format also requires an object root; general inner JSON Schema validation is not implemented.

All choices are inspected independently. The normalized schema supports assistant text, tool calls, finish reason, response ID/model and usage; provider-only refusal or other fields are discarded by response normalization and are not client-visible. The request context and response are snapshotted before asynchronous policy resolution. The future gateway must supply the actual request associated with the provider response: provider transport may override the request model with its trusted resolved model, and standalone validation cannot prove response provenance. Usage and non-sensitive metadata are preserved; the protector does not recalculate usage or call accounting. Results own an immutable serialized response snapshot and expose fresh validated copies.

Provisional standalone processing bounds are 64 choices, 256 total tool calls, 64 KiB aggregate UTF-8 text, 32 KiB tool text and 128 KiB serialized response. The request context is also revalidated against Stage 5.4's 256-message, 64 KiB aggregate-text and 64 KiB tool-text bounds. These standalone limits do not constrain initial HTTP/provider response parsing or buffering. No truncation occurs.

The existing `EvaluationPolicy.blocked_topics` contract is input-only; there is no approved output-topic policy or authorization. Stage 5.5 therefore does not evaluate restricted topics in output or claim semantic moderation. Public gateway enforcement, HTTP/SSE mappings, output cache integration and guarded streaming remain inactive. Output rejection cannot undo provider expenditure and must not trigger provider replay or fallback. Rejected/failed outputs remain proposed cache-ineligible, PII findings are conservatively proposed as cache-ineligible, and future cache hits require applicable output protection; none of those cache rules are implemented.

## Stage 5.6 standalone exact-match cache identity

`services.gateway.guardrails.cache_identity.CacheIdentity.derive()` creates a standalone, tenant-bound SHA-256 identity from explicit trusted context. A required `PromptIdentity` prevents an implicit prompt-version default. The current unversioned `RoutingPolicy` fields are included directly, together with the trusted resolved provider/model, the canonical effective request payload from the shared provider transport, the allowed input guardrail version, clean input PII transformation identity and Stage 5.5 output-protection identity. Both Gemini and Groq use the same shared `build_payload()` path. A non-`auto` request model must match the resolved target. Credentials, API-key IDs and raw prompt text are not retained in the identity object or logical key.

The identity builder fails closed for missing/mismatched policy context, blocked input, detected input PII, streaming, nonempty tool definitions/call history, any tool choice, tool-result messages or unsupported/oversized canonical content. Explicit empty tool arrays remain in the provider payload and affect identity. It re-evaluates the exact effective request against the supplied blocked-topic policy using Stage 5.3's existing extraction, normalization and literal-match primitives. This prevents pairing an allowed decision with different blocked content, but `GuardrailInputDecision` has no request fingerprint; the recheck cannot prove which request was evaluated historically. It sorts JSON object keys but preserves message/array order and exact text. Integer and floating-point values remain distinct (`1` vs `1.0`); omitted and explicit-null optional fields collapse under the shared transport's `exclude_none`, while explicit empty arrays remain. Resource limits include 512 KiB canonical JSON, depth 128 and 131,072 nodes, in addition to the Stage 5.4 256-message and 64 KiB aggregate/tool-text bounds. Stage 5.8 adds standalone permission, workload eligibility and output-protection gates; this identity still does not grant cache access.

Stage 5.6 defined the logical cache-key string using a validated namespace and separate `cache:{team:<team_id>}:completion` resource path, but did not perform Redis operations. Stage 5.7 adds that exact resource to the Redis allowlist and implements standalone bounded storage. Stage 5.8 adds standalone cache permission, response-eligibility, candidate re-protection and exact-observation invalidation contracts; none activates cache lookup/population in the gateway or changes provider, financial/RPM behavior. SHA-256 is not encryption or authorization, and production activation remains unapproved.

## Stage 5.7 standalone Redis cache storage

`services.gateway.guardrails.cache_storage.RedisCompletionCache` provides bounded `put()` and `get()` operations over the existing shared `RedisFoundation`. A validated `CacheEntry` binds authenticated tenant, structurally valid cache identity/version, resolved provider/model, a fresh per-put UUID generation, output protection identity/status and the existing strict `ChatCompletionResponse` schema. Construction requires a clean `OutputProtectionResult` with no findings. Only a normally constructed entry carries the in-process seal accepted by `put()`; `CacheEntry.from_bytes()` returns an unsealed candidate that cannot be repopulated as if it carried new protection evidence. Response data is kept as an immutable serialized snapshot; each returned response is a fresh validated copy. This evidence does not establish complete cache eligibility or actual provider execution provenance.

The complete deterministic JSON envelope is limited to 64 KiB of UTF-8 bytes, with depth 64 and 16,384-node bounds. It rejects duplicate keys, malformed UTF-8/Unicode, unsupported values, non-finite numbers, invalid response schemas, streaming chunks and oversized content without truncation. The Redis resource path is `<namespace>:cache:{team:<team_id>}:completion:<sha256>`; only its strict team/digest form is accepted. `{team:<team_id>}` is a Redis Cluster hash tag, shared with the tenant's budget slot, and each cache script uses one key.

The default TTL is 300 seconds; trusted internal store construction permits strict integer TTLs from 1 through 300 seconds, with no client-controlled setting. A single atomic `SET ... EX` script assigns value and TTL. Reads atomically check the remaining expiry and bounded value; missing TTL or expiry beyond the supported maximum is unsafe, and reads never refresh TTL. Concurrent writers use last-writer-wins replacement with fresh generations. Ambiguous writes return `uncertain` and are not retried. Corrupted entries are conditionally compare-and-deleted only when a bounded parse reveals a valid generation; malformed/oversized entries without safe cleanup evidence remain for expiry.

Cache lookup returns only a validated candidate, not permission to deliver it. `CacheIdentity` is opaque, so storage cannot prove that the output policy attached to the entry is the same one included in identity derivation; the trusted caller must pair them from the same request and policy snapshot. Retrieval checks output-policy identity consistency but does not rescan PII; a forged Redis `clean` marker is not evidence that protection ran. A future trusted caller must establish actual successful provider-attempt provenance and re-protect candidates before delivery. The requested model, resolved target and provider-reported response model are distinct; the transport sends the resolved target but preserves provider-reported metadata, and the code does not establish those strings are always equal. The cache uses the existing 128 MiB `noeviction` Redis instance shared with financial/RPM state. `noeviction` does not reserve memory for financial writes; cache data may contribute to pressure that causes later Redis writes to fail. No gateway integration, invalidation, semantic cache, provider invocation, cache-hit delivery, or enforcement activation is included.

The proposed Stage 5.1 lifecycle performs RPM admission after authentication/request/chaos validation and before input guardrails. Evaluation cache bypass, if enabled later, skips cache lookup/population only; it never bypasses authentication, RPM, guardrails or required accounting. Cache hits create no provider attempt or expenditure evidence.

`GET /api/eval/providers` returns HTTP 200 `{"providers":["gemini","groq"]}` when those names are registered, sorted lexically; an empty registry returns `{"providers":[]}`. This envelope is a proposed assumption. Discovery reports configuration, not live availability, and does not contact providers. The authenticated public chat route accepts `X-Tomato-Chaos: fail-provider=<name>` only with evaluation hooks enabled and trusted evaluation policy membership. It skips that provider in the current request without changing shared circuit health; malformed directives return 400 and unauthorized or disabled use returns 403. The evaluation provisioning route must be restricted at deployment ingress.

## Stage 5.8 standalone cache eligibility and invalidation

`services.gateway.guardrails.cache_eligibility` adds
`CachePermissionPolicy`, `CachePermissionResolver`,
`StaticCachePermissionResolver`, `CacheReuseAssessment`,
`CacheRequestEligibility` and `CachePopulationEligibility`. Its entry points
are `evaluate_cache_request(...)`, `evaluate_cache_response(...)`,
`reprotect_cache_candidate(...)` and `store_cache_population(...)`.
Permission is an explicit trusted injection; absence, invalidity, cross-team
ownership, resolver failure or disabled permission fails closed. The static
resolver is a development/test implementation, not production provisioning.
No HTTP policy field, client-controlled bypass or normal-team grant exists.

Only an explicitly classified `reusable` workload passes. Personalized,
time-sensitive, external-state, evaluation and unknown classifications fail.
The code does not infer general-purpose or time-independent prompts. The
injected authority must classify reuse and supply its version; no prompt
registry or production cache-permission/reuse authority exists.

Population requires a sealed `ExecutionResult` from the real
`ResilienceExecutor` success path with trusted `AuthenticatedTeam` context.
Before awaiting the adapter, the executor bounds, deep-copies and fingerprints
the request snapshot it supplies to that adapter using shared
`build_payload()` semantics. The evidence binds team ID, request, final
successful provider/model attempt and normalized response. Missing team
context or out-of-bound evidence leaves completion successful but
cache-ineligible. Directly constructed, copied or replaced results and
standalone attempt records are insufficient. `ResilienceExecutor.complete()`
retains its public return type and accounting lifecycle; `ChatService` and the
public gateway remain unchanged. Evidence is bounded to 512 KiB, depth 128
and 131,072 nodes before deep-copy/model-dump work. Provider adapters are
trusted to honor the existing non-mutation contract. This is in-process
provenance, not cryptographic authentication or protection against arbitrary
code executing in-process.

`evaluate_cache_response()` rechecks permission, verifies execution binding
and re-runs output PII protection. It rechecks both execution evidence and
permission after asynchronous protection before issuing a candidate. Only
clean, finding-free responses may produce a sealed population candidate.
`store_cache_population()` rechecks permission before storage. The lower-level
Stage 5.7 `RedisCompletionCache.put()`
remains a storage primitive and does not itself enforce cache permission;
future lifecycle writers must use the eligibility-gated helper.
`reprotect_cache_candidate()` validates current
tenant, identity, target, reuse and permission context, then re-runs output
protection; it returns only a validated clean or newly masked response.
Masked candidates are not population-eligible. These standalone results do
not authorize public delivery.

`RedisCompletionCache.invalidate(*, team, identity, target, observed)` uses
one atomic compare-delete against the exact canonical bytes in a validated
hit observation. A concurrent replacement is preserved; stale/missing values
return `not_current`, ambiguous acknowledgements return `uncertain`, and no
scan or broad deletion occurs. Existing entries are not automatically
purged when permission changes.

The resolver is asynchronous like the existing Stage 5.2/5.4 resolver
boundaries. `EvaluationPolicy` remains synchronous and has no cache fields,
so no compatibility adapter or production policy default is inferred.
Nothing activates public lookup/population, evaluation cache bypass or
guarded streaming enforcement. No provider, accounting, RPM or financial
behavior is changed; `accounting_enforcement_active` remains false.

## Stage 5.9 standalone streaming compatibility and evaluation cache bypass

`services.gateway.guardrails.streaming_compatibility.evaluate_streaming_compatibility(...)`
uses an injected team-bound `StreamingProtectionRequirementResolver`.
Missing, invalid, unavailable or cross-team context fails closed. Only an
explicit trusted `not_required` output-protection requirement is compatible
with streaming; a mandatory Stage 5.5 PII policy is rejected for streams
because the current protector operates on complete normalized responses.
Non-streaming requests remain compatible with that complete-response contract.
This does not scan or mask SSE chunks: PII and partial tool JSON can span
chunks, so per-chunk inspection would not provide complete protection.

`evaluate_cache_bypass(...)` produces a sealed `CacheBypassDecision` with
matching lookup and population flags. It bypasses streaming, evaluation,
unknown/non-reusable, missing, invalid or cross-team classifications, and
incompatible supplied streaming decisions. A result that says no bypass is
needed does not grant cache permission. `CacheReuseAssessment` is the trusted
injected workload classification; the synchronous `EvaluationPolicy` and
evaluation-team provisioning route do not establish that a request is running
an evaluation. The assessment is team-bound but not request-bound: trusted
composition must derive it afresh from the exact current request. The
request-bound bypass decision cannot prove that association. No public
field/header or `enable_eval_hooks` inference is used.

These are standalone composition contracts only. Public SSE behavior,
provider calls, Stage 4.8 accounting, output protection, Redis/cache identity,
RPM, financial behavior and HTTP mappings are unchanged. No production
streaming-protection or evaluation-execution authority exists, and cache
lookup/population remain inactive. Compatibility snapshots reuse the existing
512 KiB canonical JSON, depth-128 and 131,072-node bounds; initial HTTP parsing
is outside that guarantee. See [Stage 5.9 decisions](DECISIONS.md) and
[project status](PROJECT_STATUS.md) for limitations and future lifecycle
requirements.

## Tool calling

The gateway accepts function tool definitions, `tool_choice`, assistant tool calls, and application-supplied tool result messages. It forwards JSON Schema parameters and model-generated argument strings without executing or repairing them. To complete a tool turn, the application reads the returned `tool_calls`, runs its own approved function, then sends the assistant message and a `tool` message for each result using the same `tool_call_id`. Streaming delivers tool-call indices, IDs, names, and argument fragments incrementally; a fragment need not be valid JSON by itself. Actual business tool execution belongs to the future refund application. Gemini and Groq tool behavior has been checked with mock transports only; selected models and provider-specific restrictions still need live verification.

The default app invents no provider capability declarations, team defaults or numeric routing metadata. Operators may supply provisional capability declarations through the environment, a trusted routing file, or explicit `create_app` injection. No public request may set prices, scores, provider permissions or team identity. In routed mode, a missing team policy fails with 503. Registered explicit model IDs remain pinned to their eligible target; `auto` and unknown IDs follow the authenticated team's cheapest, fastest or quality policy. Missing ranking metadata can leave no eligible candidate, also returning 503. The estimates are not bills, observed latency or guaranteed quality. See [architecture](docs/ARCHITECTURE.md), [M1 acceptance](docs/M1_ACCEPTANCE.md), [M2 acceptance](docs/M2_ACCEPTANCE.md), and [decisions](DECISIONS.md).

`/health/ready` reports **bootstrap readiness only**. It does not test authentication storage, databases, Redis, or providers.

## Stage 5.10 opt-in gateway integration

The repository now has an opt-in `GuardrailGatewayIntegration` composition seam for complete gateway request lifecycle integration. It is not active in normal bootstrap: `create_app()` omits it unless an operator or test explicitly injects it, and no public request field enables enforcement.

Enabled composition authenticates and admits RPM first, evaluates original blocked topics before masking, protects input PII, resolves the effective protected request, evaluates streaming compatibility, and optionally performs exact-target cache lookup. Cache hits are re-protected and create no provider reservation or settlement. Cache misses execute the existing resilience and financial lifecycle; successful clean responses may be re-protected and populated under the accepted population gate.

Fallback cache population binds to the actual successful provider/model attempt, not the originally requested model or provider-reported metadata. Cache lookup is conservative and target-specific for ranked strict routing. Streaming bypasses cache and remains unsupported when mandatory complete-response output protection is required.

The accepted public mappings are `blocked_topic`, `pii_rejected`, `guardrail_unavailable`, `output_rejected`, and `streaming_protection_unsupported`. These are source mappings only and do not represent production operational acceptance. Prompt identity, cache permission, reuse classification and evaluation execution remain unresolved production authorities.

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

Production PostgreSQL authentication and routing-policy persistence, distributed revocation and circuit state, real model metadata, health filtering, normal-team policy provisioning, default-on budget/RPM and guardrail enforcement, durable observability, and workers remain future work. Stage 10 adds a same-origin dashboard and local container deployment preparation; remote production deployment and live provider verification are not complete. Stage 4.10 implements opt-in accounting integration and Stage 5.10 implements opt-in guardrail and cache integration; neither is universally active. The complete M1 and M2 milestones require live provider and deployed verification.

## Stage 8 evaluation execution and persistence

The evaluation platform reuses the accepted Stage 8.4 HTTP execution receipts,
Stage 8.5 scoring and summary contracts, and a dedicated SQLite evaluation
database. It does not execute tools, persist raw prompts or responses, or make
live provider calls in its synthetic gate.

Authenticated evaluation runs are available only through `ENABLE_EVAL_HOOKS=true`
at `POST /api/eval/runs`, `GET /api/eval/runs/{run_id}`, and
`POST /api/eval/runs/{run_id}/cancel`. Team identity comes only from the
authenticated bearer key. Run ownership is process-local and bounded; retrieval
and cancellation are tenant-scoped. Cancellation stops locally owned tasks and
does not claim cancellation or zero liability at a remote provider.

The evaluation SQLite store is separate from trace persistence. It stores
bounded case and summary metadata, exact decimal-string accounting values above
SQLite integer bounds, and mixed/homogeneous configuration evidence. Raw
prompts, assistant output, tool arguments and credentials are excluded.

## Stage 10 dashboard and local deployment

The dependency-free, same-origin dashboard is served at `/dashboard/`. It
provides a chat playground, bootstrap status, gated provider discovery,
tenant-scoped trace lookup, and authenticated evaluation run creation,
retrieval, and cancellation. Evaluation actions require `ENABLE_EVAL_HOOKS=true`
and a trusted evaluation team. The refund section is informational only: the
synthetic refund agent is not exposed through a dashboard gateway endpoint.
The dashboard does not provide a usage summary or live provider-health API.

For a local container deployment, configure a private `.env` with a protected
`API_KEY_PEPPER` and at least one operator-verified provider/model declaration.
Run `python -m scripts.validate_release_env`, then
`docker compose -f compose.release.yml up --build -d`. The gateway is bound to
localhost; Redis uses a private Compose network and a persistent AOF volume.
The readiness endpoint reports bootstrap status only. See the
[Stage 10 deployment guide](docs/STAGE10_DEPLOYMENT.md) for resource limits,
recovery procedures, the optional evaluation profile, and restricted ingress.

The evaluation overlay enables an unauthenticated team-provisioning route.
Keep it local or place it behind approved TLS ingress restricted to trusted
organizer addresses; do not expose Redis. The
[submission draft](docs/STAGE10_SUBMISSION.md) and
[engineering backlog](docs/STAGE10_ENGINEERING_BACKLOG.md) document demo
readiness and remaining work. The included gateway benchmark is synthetic and
does not certify provider performance or a remote deployment.

## Stage 9 synthetic refund-agent integration

The reference refund agent uses an authenticated OpenAI-compatible gateway
request, the explicitly registered `refund-agent:v1` prompt, and the existing
synthetic order, ownership, eligibility, deterministic decision, idempotency,
and bounded tool-execution contracts. Provider output proposes a tool call;
only the deterministic refund engine authorizes a synthetic refund. No real
payments are executed. The agent has no provider credentials or direct Gemini
or Groq SDK integration. Its gateway adapter verifies trusted team and
correlation identity and carries prompt identity in trusted execution evidence.

The eight-case synthetic refund evaluation uses the existing authenticated
`EvaluationRunner`, scoring adapter, summary and `EvaluationPersistenceStore`.
The Redis-backed verification executed all eight gateway cases: six scored
10,000 basis points, while the controlled provider-timeout and budget-denial
cases were recorded as infrastructure errors. The resulting eight-case run
and summary were saved and read back through the Stage 8 store. Evaluation
evidence is sanitized and is not financial authorization.

Run the reproducible in-process synthetic demo from the repository root:

```powershell
.\.venv\Scripts\python.exe -m scripts.refund_demo
```

Verified output reported `first: executed`, `replay: replayed`,
`prompt: refund-agent:v1`, and `trace_prompt_verified: true`. This controlled
synthetic-provider demo does not certify live provider compatibility or
production readiness. The Redis-enabled full-suite run on the current dirty
workspace reported 2,435 passed and two dashboard-route failures (exit code 1);
the dashboard checks are outside Stage 9 and remain for the Stage 10 work.
