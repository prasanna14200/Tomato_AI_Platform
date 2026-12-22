# Architecture (planned)

The monorepo will contain independently runnable gateway, control plane, trace worker, evaluation worker, refund agent, and React admin frontend. Only the gateway bootstrap exists in Stage 1.6. Future locations may include `services/control_plane/`, `workers/trace/`, `workers/evaluation/`, `agents/refund/`, and `frontend/`; no empty modules are generated for them now.

## Boundaries and communication

- Gateway handles team auth, routing, provider adapters, budgets, rate limits, cache, guardrails, prompt resolution, and telemetry. It reads cached policy/configuration, so requests do not require synchronous control-plane HTTP calls.
- Control plane manages durable team settings, credentials metadata, prompt versions, and admin operations. It publishes versioned configuration changes.
- Trace worker consumes versioned sanitized trace events asynchronously. Secrets and raw sensitive payloads must not enter telemetry.
- Evaluation worker calls the authenticated gateway with explicit model and prompt version, controlled cache bypass, and no silent model substitution.
- Refund agent calls LLM providers only through the gateway. It must not contain provider credentials.
- React frontend talks to control-plane admin APIs.

## Data ownership

PostgreSQL with pgvector is planned for durable records and vectors; Redis for operational state and asynchronous queues. Each service owns its schema/tables and migrations. Gateway operational state is distinct from control-plane durable settings, trace storage, and evaluation results. Cross-service data is exchanged through APIs or versioned events, not shared table writes. Exact table mapping remains a later design task.

## Future request lifecycle

Authenticate team key; resolve policy and prompt; apply rate/budget checks and guardrails; select model/provider; check team-isolated cache; call provider with bounded retry/fallback policy; validate output; account for actual usage; emit sanitized versioned trace event; return OpenAI-compatible response or SSE stream. None of this lifecycle is implemented yet.

## Organizer API contracts to preserve

| Contract | Required future behavior |
| --- | --- |
| `POST /v1/chat/completions` | OpenAI-compatible request/response, bearer team API key, SSE, tools, unknown models routed per team policy. |
| `POST /api/eval/team` | Environment-gated; optional `rpm`, `budget_inr`, `blocked_topics`; returns `api_key`. |
| `GET /api/eval/providers` | Environment-gated discovery; names match chaos identifiers. |
| `X-Tomato-Chaos: fail-provider=provider_name` | Request-scoped simulated provider failure. |

These endpoints are documented contracts, not Stage 1.6 routes.

## Deployment profiles (proposed)

Local: separate Python processes for logical services, React dev server, PostgreSQL/pgvector, and Redis. Docker may help but is not needed for Stage 1.6. Cloud: independently deployable services and managed PostgreSQL/Redis; a combined service profile may be considered for low-cost hosting, subject to organizer acceptance and resource verification. Neither profile is deployed or verified.

