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

