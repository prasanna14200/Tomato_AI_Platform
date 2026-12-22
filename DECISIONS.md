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

