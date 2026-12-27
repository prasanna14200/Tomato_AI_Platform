# Submission draft

## Project description

Tomato AI Platform is a Python gateway for teams using multiple LLM providers. It offers one authenticated, OpenAI-compatible chat API for configured Gemini and Groq models, with trusted routing, resilience and optional accounting, guardrail, cache and trace components. This Stage 10 console demonstrates existing API capabilities and marks unfinished integrations clearly.

## Problem and solution

Teams using separate provider APIs must handle credentials, model policies, failures, cost controls and observations independently. Tomato centralizes the request boundary and lets operators configure eligible provider/model choices. It does not yet provide a durable production tenant store or a public usage dashboard.

## Technical architecture

`Team client → FastAPI authentication → trusted routing and optional controls → Gemini/Groq adapter`. Optional Redis holds atomic accounting and cache state; optional SQLite stores sanitized request traces. The same-origin static dashboard calls only the gateway's existing HTTP routes. Control-plane snapshots and refund logic are in-process components, not public services.

## Three-minute demo script

1. **0:00–0:30** — State the multi-provider integration problem and open `/dashboard/`.
2. **0:30–1:00** — Show bootstrap health and explain its narrow scope. Show registered provider names if the gated discovery route is enabled.
3. **1:00–2:00** — With a trusted provisioned team key and verified model, send one chat request. Show the actual response or explain a real error. Do not use a fabricated result.
4. **2:00–2:30** — If opted-in trace persistence is configured and a trace ID is available, retrieve its tenant-scoped events. Otherwise show the explicit unavailable state.
5. **2:30–3:00** — Walk through pending evaluation/refund cards and state the remaining integration work.

## Five-minute technical walkthrough

1. **0:00–1:00** — Show FastAPI route and bearer-key dependency; explain process-local keys and trusted provisioning.
2. **1:00–2:00** — Show provider registry and trusted routing configuration; distinguish registered provider names from live availability.
3. **2:00–3:00** — Show Redis accounting and resilience boundaries, noting opt-in bootstrap configuration and ambiguous writes.
4. **3:00–4:00** — Show optional trace queue, SQLite worker and tenant-scoped retrieval.
5. **4:00–5:00** — Show Docker Compose and dashboard; explain persistent Redis volume, TLS ingress requirement, and unfinished Stage 8/9 API integration.

## Demonstration checklist

- [ ] `.env` contains real operator-selected model capabilities and protected keys; no secrets appear in screen recording.
- [ ] Gateway and Redis start; `/health/live` and `/health/ready` return their documented bodies.
- [ ] Dashboard loads on the same origin and provider discovery is described accurately.
- [ ] If organizer evaluation is required, use the restricted evaluation overlay and verify provisioner ingress; the default release profile disables both evaluation routes.
- [ ] Trusted team key and live provider request work, or error is reported honestly.
- [ ] Trace retrieval is shown only when explicitly configured and a valid trace ID exists.
- [ ] Evaluation shows the real API response; refund remains explicitly pending until its gateway integration exists.

## Submission readiness

- [ ] Verify organizer requirements from an authoritative source; none are present in this checkout.
- [ ] Verify the Stage 8 evaluation dashboard with a provisioned team and live provider; complete Stage 9 refund dashboard integration.
- [ ] Run final integrated acceptance and live provider checks.
- [ ] Verify remote deployment, TLS and access restrictions.
- [ ] Record actual evidence and limitations in the final submission.
- [ ] Repository link: `<add approved repository URL>`
- [ ] Deployment link: `<add verified deployment URL>`

## Honest limitations

The Stage 8 evaluation run API is connected to the dashboard, but a provider-backed run has not been verified here. The refund demonstration API remains pending. No public usage summary or live provider-health endpoint exists, and the chat response does not surface a trace ID for automatic lookup. Bootstrap health does not prove provider readiness. Team/key persistence is in memory by default, while trace storage and some control paths are opt-in. No benchmark, production deployment, real refund or live compatibility result is claimed here.
