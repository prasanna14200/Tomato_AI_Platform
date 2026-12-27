# Submission draft

## Project description

Tomato AI Platform is a Python gateway for teams using multiple LLM providers. It offers one authenticated, OpenAI-compatible chat API for configured Gemini and Groq models, with trusted routing, resilience and optional accounting, guardrail, cache and trace components. Its authenticated dashboard demonstrates those capabilities against either configured providers or a clearly identified deterministic local fixture.

## Problem and solution

Teams using separate provider APIs must handle credentials, model policies, failures, cost controls and observations independently. Tomato centralizes the request boundary and lets operators configure eligible provider/model choices. It does not yet provide a durable production tenant store or a public usage dashboard.

## Technical architecture

`Team client → FastAPI authentication → trusted routing and optional controls → Gemini/Groq adapter`. Optional Redis holds atomic accounting and cache state; optional SQLite stores sanitized request traces. The same-origin static dashboard calls only the gateway's existing HTTP routes. Control-plane snapshots and refund logic are in-process components, not public services.

## Three-minute demo script

1. **0:00–0:30** — State the multi-provider integration problem and open `/dashboard/`.
2. **0:30–1:00** — Show bootstrap health and explain its narrow scope. Show registered provider names and the restricted evaluator's actual access scope.
3. **1:00–2:00** — With the restricted team key, send a request through the deterministic local provider fixture or an separately approved live provider. Label the deterministic response as synthetic.
4. **2:00–2:30** — Show request/trace IDs, actual routed provider attempts, accounting, and tenant-scoped trace retrieval.
5. **2:30–3:00** — Show a scored evaluation and the synthetic-only refund execution/replay; explain that hosting and live providers are separate verification gates.

## Five-minute technical walkthrough

1. **0:00–1:00** — Show the FastAPI route and bearer-key dependency; explain process-local evaluator keys and controlled restart behavior.
2. **1:00–2:00** — Show registered fixture models and the routing configuration; distinguish declared capabilities from live-verified provider capability.
3. **2:00–3:00** — Show Redis reservations, settlement, modeled INR costs and remaining budget; explain that these are not provider invoices.
4. **3:00–4:00** — Show the trace queue, SQLite persistence, request correlation and tenant-scoped retrieval.
5. **4:00–5:00** — Show the successful persisted evaluation and synthetic refund replay, then explain the hosting, external-provider and durable-storage limits.

## Demonstration checklist

- [ ] `.env` contains real operator-selected model capabilities and protected keys; no secrets appear in screen recording.
- [ ] Gateway and Redis start; `/health/live` and `/health/ready` return their documented bodies.
- [ ] Dashboard loads on the same origin and provider discovery is described accurately.
- [ ] If organizer evaluation is required, use the restricted evaluation overlay and verify provisioner ingress; the default release profile disables both evaluation routes.
- [ ] Trusted team key and live provider request work, or error is reported honestly.
- [ ] Trace retrieval is shown only when explicitly configured; a successful playground request supplies its trace ID automatically.
- [ ] Evaluation controls remain disabled when hooks or providers are unavailable; enabled runs show the real API response.
- [ ] Refund demonstration uses the authenticated synthetic-only endpoint and reports replay and pinned-prompt trace verification.

## Submission readiness

- [ ] Verify organizer requirements from an authoritative source; none are present in this checkout.
- [ ] Verify the Stage 8 evaluation dashboard with a provisioned team and live provider; redeploy and verify the synthetic refund demonstration.
- [ ] Run final integrated acceptance and live provider checks.
- [ ] Verify remote deployment, TLS and access restrictions.
- [ ] Record actual evidence and limitations in the final submission.
- [ ] Repository link: `<add approved repository URL>`
- [ ] Deployment link: `<add verified deployment URL>`

## Honest limitations

The local browser verification used deterministic synthetic provider adapters and a restricted fixture team; it does not establish live Gemini/Groq compatibility or hosted deployment health. The real local Redis ledger backs accounting enforcement and the dashboard displays modeled INR costs, not provider invoices. Evaluation and trace SQLite records persist across a controlled local restart when the same private state directory is reused. The ordinary Docker entry point does not wire trace persistence/retrieval, and its evaluation SQLite path is ephemeral unless an operator mounts durable storage. Team keys and policies are process-local and are invalidated on restart. Provider health is not probed by bootstrap health. No benchmark, production deployment, real refund, durable cloud storage, or live provider result is claimed here.

## Latest local integration evidence

The reproducible fixture in `tests/integration/local_dashboard_runtime.py` composes the actual FastAPI gateway and routing executor with deterministic provider adapters, isolated real Redis, enforced accounting, control-plane registries/policies, evaluation hooks, and SQLite trace/evaluation persistence. It binds only to loopback and keeps runtime state and restricted keys outside the repository.

In one browser session against that runtime, the dashboard loaded and authenticated; provider discovery returned the fixture's actual registered models; chat succeeded with routed provider identity, request/trace IDs, usage and latency; controlled fallback/retry and circuit-denial evidence appeared in the trace; and the browser retrieved the actual trace. Redis ledger values reconciled with displayed settled/held amounts and remaining budget, repeated reads did not add reservations, zero-budget access did not invoke a provider, and cross-tenant trace access was denied. The control plane displayed authorized model, capability, policy and prompt identities without private prompt contents.

A browser-submitted evaluation completed with a scored case (10,000 basis points), persisted its case result, prompt identity and request/trace references, and remained retrievable after a controlled restart; its trace also remained retrievable. Invalid data was rejected, cancellation was persisted as cancelled, provider failure was stored as an infrastructure error without a score, and budget denial created no provider attempt. The synthetic refund flow executed, replayed an identical request idempotently, preserved prompt identity and retrievable traces, and rejected cross-tenant access. Changing team credentials cleared prior tenant data. Desktop and 390 px mobile layouts were checked for horizontal overflow. The runtime's process-local team keys were invalid after restart and had to be reissued; no external provider, Render service or external Redis endpoint was contacted.

Final regression evidence: the default suite passed **2,371 tests, 81 Redis-gated tests skipped, 0 failed**; the full Redis-enabled suite passed **2,452 tests, 0 skipped, 0 failed**. Both reported one upstream Starlette/httpx deprecation warning. Repository-wide Ruff format/check passed (344 files); `pip check`, `node --check web/app.js`, and `git diff --check` passed. The release, evaluation-overlay and Redis Compose configurations all parsed successfully.

The Docker image built successfully. Its configured user is `tomato` (UID 999); a container started on `PORT=18765` became healthy and served readiness there. A release Compose smoke started Redis healthy before the gateway, then verified gateway health, dashboard HTTP 200, Redis `PONG`, UID 999, and graceful shutdown. An evaluation-enabled container created its SQLite database as UID 999 and rejected unauthenticated provisioning with HTTP 401 and `WWW-Authenticate: Bearer`. These container checks do not make the ordinary image a fully configured evaluator/control-plane deployment: its entry point still lacks trace persistence/retrieval and control-plane/prompt-registry wiring.

These are local browser/API/Redis/persistence results, not live-provider or deployed-service verification. A stale unit assertion expected policy-denied evaluation evidence to be absent; it now verifies the real request/trace correlation IDs retained for that rejected gateway request. The final full suite passes with the new assertion.

## Approved external smoke checks

Previously recorded: one unauthenticated GET to the existing Render dashboard returned **HTTP 200**, `text/html; charset=utf-8`, 7,567 response bytes. The single GET to `/health/live` failed with a `WebException` and no HTTP status; it was not retried. Available evidence is insufficient to attribute that failure to the application, transport, or hosting platform. This does not establish that the deployed revision contains the local changes or that provider/accounting/evaluation dependencies are healthy.

Gemini and Groq requests were not sent: this workspace cannot confirm either account's free-tier eligibility, and no provider credential was transmitted. The external Redis PING was not sent because no `REDIS_URL` is configured in the process environment or private `.env`. No Render settings or deployment were changed.
