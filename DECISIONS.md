# Architecture decisions (proposed, Stage 1.6)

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
- Stage 2.6 will attach this dependency to the chat route; Stage 2.9 will handle environment-gated organizer evaluation key issuance. This stage adds neither route.

