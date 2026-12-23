# Architecture decisions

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

## Stage 2.8 tool-calling verification decisions

- The existing Stage 2.1 schemas validate function definitions, tool choices, assistant tool calls, and tool result messages. The shared transport preserves JSON Schema parameter objects and argument strings; the adapters normalize tool-call responses and streamed fragments. Stage 2.8 found no production contract defect requiring a source change.
- Tool-call IDs connect the model's assistant message to application-authored `tool` results in the next request. The gateway transports both turns but never executes a function, parses or repairs model-generated arguments, imports business code, or initiates a payment. The future refund application owns those actions and their business validation.
- Request validation rejects duplicate definitions, unknown named choices, malformed tool structures, and missing or empty required IDs. It deliberately does not enforce provider-specific conversation restrictions or cross-message ID matching without a documented compatibility requirement.
- Mock HTTP transport tests exercise authenticated two-turn calls and streamed, interleaved argument fragments through the actual Gemini and Groq adapters. They verify safe errors, capability rejection before provider I/O, and separation of team credentials from provider credentials. Mock success does not verify live model support, provider-specific `tool_choice` behavior, or comprehensive PII protection.

