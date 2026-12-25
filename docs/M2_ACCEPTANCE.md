# M2 acceptance: Stage 3.10 implementation evidence

This checklist records implementation and local verification, not full milestone acceptance. No live Gemini or Groq request, paid cloud call, or deployed production check was performed.

| Check | Evidence | State |
| --- | --- | --- |
| Authenticated JSON routing across cheapest, fastest and quality | Public route tests with synthetic profiles and HTTPX mock upstreams | Local mock verified |
| Team provider restrictions, capabilities, explicit pinning, auto and unknown models | Public route tests, including tools and JSON-schema filtering | Local mock verified |
| Retry, Retry-After, deadline, circuit and fallback | Public route tests with injected clock/sleeper and mock upstreams | Local mock verified |
| Public chaos authorization and isolated synthetic skip | Authenticated route and direct ASGI header tests | Local mock verified |
| Incremental SSE and owned cleanup | Routed stream tests plus local Uvicorn socket regression with mock upstream | Local mock verified |
| Evaluation policy initialization and rollback | Controlled credential issuance failure test | Local unit verified |
| Documented environment-based routing activation | `ROUTING_CONFIG_FILE` with mock providers; all three strategies, evaluation provisioning, and separate module-level `app` startup | Local mock verified |
| Live provider model behavior and quotas | No authorized requests executed | UNVERIFIED |
| Distributed policy, breaker and revocation consistency | In-memory single-process implementation only | UNVERIFIED |
| Deployed proxy SSE buffering, client compatibility and disconnects | No deployed environment tested | UNVERIFIED |
| Budget enforcement, durable attempt audit and usage reconciliation | Future stages | UNVERIFIED |

Trusted routing policy and profile objects come from a strict operator file or explicit application-factory injection. No price, latency or quality values are supplied by the default app, and tests use synthetic metadata. The ordinary Uvicorn entry point activates routing only when `ROUTING_CONFIG_FILE` is set to a valid file. An enabled evaluation endpoint without a trusted evaluation routing policy cannot provision a key; explicit `legacy_eval_compat=True` exists for Stage 2 fixtures. Actual provider usage remains distinct from estimated routing cost. The authorization callback checks local team state and policy before invocation but does not reserve funds or enforce rpm. Failed JSON execution retains a safe request-local attempt ledger, but no ledger is durably traced.

`/health/ready` reports bootstrap readiness only. The evaluation provisioning endpoint is unauthenticated under the retained organizer contract and requires restricted deployment access when hooks are enabled. Cross-repository rollback is bounded compensation, not an atomic transaction.

The historical M1 checklist remains separate; its live provider smoke checks are still unverified. M2 remains pending live provider, deployed behavior, durable state and independent acceptance.
