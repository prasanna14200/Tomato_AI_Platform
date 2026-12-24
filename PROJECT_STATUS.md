# Project status

## Stage 3.4 final quality-routing review

Review began at accepted commit `c6626db` with uncommitted Stage 3.4 work and **449 passing tests**. No production defect was reproduced. The pre-implementation unary-negation probe demonstrated a possible Decimal rounding hazard; the implemented `rank_quality()` already avoids it with `copy_negate()`. A new regression verifies exact ordering and isolated optional cost under restrictive caller precision, rounding, exponent limits, and arithmetic traps. Existing tests cover lexical ties within and across providers, score bounds and missing values, policy validation, candidate and plan immutability, cross-strategy selections, optional cost semantics, whole-plan failure for invalid scored-candidate pricing, and no cost evaluation for unscored candidates. Quality scores are configured evaluation metadata, not guarantees of response correctness; provenance does not establish comparability across evaluation methods or datasets. Final verification through the approved local path: pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **450 passed, one existing Starlette TestClient deprecation warning in 40.96 seconds**; `git diff --check` **exit 0**, with Git line-ending notices only.

## Stage 3.4 deterministic quality-model ranking

Preflight at accepted commit `c6626db`: clean worktree, **442 passed**, and one existing Starlette TestClient deprecation warning. Stage 3.4 adds standalone `rank_quality()` over Stage 3.1 eligible candidates without changing the production chat path. It requires a quality policy, excludes missing scores, retains zero and 100, sorts exact Decimal scores descending with lexical provider/model ties, and preserves the immutable lexical discovery plan. `Decimal.copy_negate()` avoids caller-context rounding in descending sort keys.

Optional estimated INR cost uses the existing Stage 3.2 calculator. Missing pricing leaves cost `None`; supported zero pricing produces zero cost. Unsupported supplied pricing on a quality-rankable candidate fails the entire ranking rather than returning a partial plan. Quality provenance is required, but meaningful comparisons also require common evaluation methodology, datasets, workload assumptions, and scoring definitions. All test scores are synthetic; no real Gemini or Groq benchmark is supplied. Static quality metadata cannot guarantee superior responses. Evaluation-framework integration, live measurement, production routing, and Stage 4 budgets remain future work.

Final Codex verification through the approved local path: focused routing tests **74 passed**; pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **449 passed, one existing Starlette TestClient deprecation warning in 42.61 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. Tests cover exact descending scores, restrictive Decimal contexts, lexical ties, 0 and 100 bounds, missing scores, strategy rejection, optional cost and fail-closed pricing, original candidate and plan identity, immutable results, and zero provider adapter calls. A limited changed-file credential-pattern scan found no matches. All edited Markdown files decode as UTF-8 without BOM. No dependency, live provider request, commit, push, production chat integration, or Stage 3.5 work occurred.

## Stage 3.3 final fastest-routing review

Review began at accepted commit `212bcfb` with uncommitted Stage 3.3 work and **439 passing tests**. No production defect was reproduced. Added regressions confirm that very small Decimal latency differences remain ordered under a restrictive caller context, equal-latency models from the same provider stay in lexical model order, and one latency-eligible candidate with unsupported pricing fails the entire ranking rather than returning a partial plan. Existing tests cover zero and missing latency, missing pricing as `None`, score and cost separation, strategy validation, immutable identity, and absence of provider calls. Fail-closed pricing is intentional: a supplied invalid price raises the existing validation error. Static estimated latency does not guarantee the fastest observed response. Final review verification through the approved local path: pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **442 passed, one existing Starlette TestClient deprecation warning in 40.91 seconds**; `git diff --check` **exit 0**, with Git line-ending notices only.

## Stage 3.3 deterministic fastest-model ranking

Preflight at accepted commit `212bcfb`: clean worktree, **434 passed**, and one existing Starlette TestClient deprecation warning. Stage 3.3 adds offline `rank_fastest()` over the existing eligible lexical discovery plan; it is not connected to `ChatService` or `ModelResolver`. It uses the existing Decimal `ModelProfile.latency_estimate_ms` value as the ascending ranking score, with lexical provider/model ties. Missing latency is excluded; zero is valid. A valid fastest plan with no rankable candidates returns an empty tuple, while a missing or different strategy is rejected.

Optional `estimated_cost_inr` is calculated with the Stage 3.2 exact Decimal function. Missing pricing leaves cost `None` without excluding a latency-ranked candidate; unsupported pricing raises instead of being hidden. Latency estimates require provenance but must also be measured under comparable definitions and workload assumptions. They are not observed runtime latency. No real provider measurements, adaptive latency tracking, production routing integration, Stage 4 budget debit, dependency change, live provider call, commit, push, or Stage 3.4 work is included.

Final Codex verification through the approved local path: pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **439 passed, one existing Starlette TestClient deprecation warning in 43.29 seconds**; `git diff --check` **exit 0** with line-ending notices only. Tests use synthetic latency and verify latency ordering, ties, zero and missing values, provenance, cheapest-versus-fastest selection, optional costs, supported monetary bounds and context isolation, original candidate and plan identity, immutability, and zero provider adapter calls. The limited credential-pattern scan found no matches in changed files. All four edited Markdown files decode as UTF-8 without BOM.

## Stage 3.2 request-aware cheapest-model ranking

Final review at uncommitted Stage 3.2 work: a valid maximum-bound price reproduced `decimal.Overflow` under a caller Decimal context with narrow exponent limits. The cost function now fixes its own precision, rounding and exponent limits and normalizes zero prices before calculation. Focused regressions cover this failure, inexact-arithmetic failure, zero exponent handling, ranked-plan metadata identity, immutable snapshots, invalid scores, model-facing tool choice and schema fields, and canonical byte rounding. No other suspected ranked-plan or estimator defect was reproduced. The generic `ModelProfile` accepts finite nonnegative Decimal prices; ranking enforces the documented tighter price bounds.

Final review verification through the approved local path: focused routing tests **24 passed**; pip check **no broken requirements**; Ruff format check **72 files already formatted**; Ruff lint **all checks passed**; pytest **434 passed, one existing Starlette TestClient deprecation warning in 13.83 seconds**; `git diff --check` **exit 0** with Git line-ending notices only. The 424-test Stage 3.2 baseline remains passing. No live provider request, dependency change, production routing integration, commit, push, or Stage 3.3 work occurred.

Preflight at accepted commit `b0e0822`: clean worktree and **410 passed, one existing Starlette warning in 16.54 seconds** through the approved local path. Stage 3.2 adds standalone token estimation and cheapest ranking over Stage 3.1's capability-eligible lexical discovery plan. Production `ChatService`, `ModelResolver`, provider adapters, HTTP routes and startup wiring were not changed.

`TokenEstimate` contains a nonnegative input heuristic and output-token limit, each bounded at one billion. `estimate_tokens()` counts stable model-facing UTF-8 JSON at ceil(bytes/4), plus four tokens per message and two per request. It includes message history, tool definitions and arguments, tool responses, and response-format schemas. It excludes transport fields and credentials. The output bound comes from `max_tokens`, `max_completion_tokens`, or a configurable positive default of 256; it is not predicted actual usage.

`estimate_cost_inr()` uses exact Decimal prices in INR per million input/output tokens and traps inexact arithmetic. Ranking supports prices from zero through INR one billion per million tokens with at most 18 fractional digits for nonzero prices. Missing either price excludes a candidate; unsupported price bounds raise. `rank_cheapest()` validates the cheapest strategy, sorts priced candidates by exact estimated cost with lexical provider/model ties, and returns a separate immutable `RankedPlan` retaining the original discovery plan. All-unpriced and empty plans return an empty ranked tuple. No actual provider price or usage was invented; Stage 4 budget accounting remains future work.

Initial Stage 3.2 verification before final review: focused Codex tests **14 passed** for estimation coverage, limits, Unicode, tools, schemas, Decimal precision, workload-sensitive order, zero/missing prices, bounds, ties, immutability and empty plans. The full suite was **424 passed, one existing Starlette warning in 14.68 seconds**. No dependency, live provider request, commit, push, production routing integration, or Stage 3.3 work was added.

## Stage 3.1 final routing contract review

Review began at accepted commit `3e4d356` with uncommitted Stage 3.1 work and **398 passed, one existing Starlette warning in 28.68 seconds**. No production routing defect was reproduced. Focused regressions confirm `None` provider restrictions permit registry-wide capability discovery while explicit empty restrictions yield no candidates; unknown provider names cannot expand access; profile metadata and capabilities remain attached to the exact registered model; duplicate or unsorted plans are rejected; unexpected validator failures propagate. Existing immutable values and lock-protected repository records preserve team isolation and caller-owned collection snapshots. Added numeric and provenance cases reject booleans, invalid values and missing provenance while preserving Decimal zero versus `None`.

The review changed routing tests and documentation only. `ModelProfile` and `RoutingCandidate` can be constructed independently of a registry; registration is a guarantee of `CandidateDiscovery` output, not of every standalone domain value. The router remains disconnected from `ChatService` and `ModelResolver`. No ranking, retries, circuit breakers, fallback, health tracking, chaos injection, or live provider call was added.

Final verification through the approved path: pip check **no broken requirements**; Ruff format check **68 files already formatted**; Ruff lint **all checks passed**; pytest **410 passed, one existing Starlette warning in 16.84 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, commit, push, or Stage 3.2 work was added.

## Stage 3.1 routing architecture and contracts

Preflight at accepted commit `3e4d356`: clean worktree and **362 passed, one existing Starlette warning in 20.03 seconds** through the approved local path. Stage 3.1 adds an offline routing package only; existing `ChatService`, `ModelResolver`, HTTP endpoints, startup wiring, provider adapters, and evaluation hooks were not changed.

Immutable `RoutingPolicy`, `ModelProfile`, `RoutingCandidate`, and `RoutingPlan` contracts now represent a trusted strategy ID, optional provider restrictions, exact optional metadata, eligible provider/model targets, and a deterministic lexical plan. Prices are Decimal INR per million input/output tokens, latency is estimated Decimal milliseconds, and quality is Decimal on an inclusive 0–100 scale. Metrics require provenance; absent metrics remain `None`, distinct from zero. No actual Gemini/Groq prices, latency estimates, or scores were added. Duplicate or out-of-order targets are rejected; an empty plan is the safe outcome for missing policy or no eligible model.

The new `InMemoryRoutingPolicyRepository` stores independent immutable policies behind an async lock and returns `None` for missing teams; it is not durable or connected to the current chat path. `CandidateDiscovery` enumerates registered provider models, applies a trusted policy's optional allowed-provider set and existing per-model capability validation, and excludes unsupported models individually without making provider calls. Future health filtering can be inserted before candidate inclusion. The current chat gateway continues to select one static target and perform one provider request; cheapest/fastest/quality ranking, retries, circuit breakers, fallback and chaos injection remain deferred.

Focused Codex tests: **36 passed** for policy and metric validation, immutable snapshots, no duplicate candidates, deterministic order, policy isolation and concurrent storage, capability exclusion, empty plans, no provider I/O, and safe representations. Final Codex verification through the approved path: pip check **no broken requirements**; Ruff format check **68 files already formatted**; Ruff lint **all checks passed**; pytest **398 passed, one existing Starlette warning in 15.51 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, live provider call, commit, push, or Stage 3.2 work was added.

## Stage 2.10 final integration review

Review of the uncommitted Stage 2.10 implementation at `cfff181` began with **351 passed, one existing Starlette warning in 42.54 seconds**. Configuration regressions reproduced a startup failure for blank/whitespace and reserved `auto` environment model IDs, and an unregistered evaluation default retained in app state. Invalid environment model IDs now fail closed without losing bootstrap health; whitespace-only provider credentials are skipped; evaluation defaults are retained only when their provider and model are registered. Missing, malformed, extra, incomplete and non-boolean capability declarations fail closed. A synthetic marker in malformed JSON is absent from startup logs. Actual live model eligibility remains unverified.

SSE review found the 64 KiB per-event limit still applies to a single large chunk, fragmented events and multiline data. A new regression confirms a split UTF-8 code point survives both Gemini and Groq adapters. Existing cancellation and stream-closure tests remain passing. The loopback test now uses explicit Uvicorn startup and upstream-release events, bounded waits, joined server shutdown and owned-client closure; its incremental delivery assertion uses no arbitrary sleep. The acceptance matrix continues to distinguish mock and local socket evidence from live provider evidence, which remains **UNVERIFIED**. All 12 smoke utility checks remain `SKIPPED` without `--execute`.

Final verification through the approved path: pip check **no broken requirements**; Ruff format check **61 files already formatted**; Ruff lint **all checks passed**; pytest **362 passed, one existing Starlette warning in 47.84 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, live provider request, commit, push, or Stage 3 work was added. Full M1 acceptance remains pending live provider/model and production deployment evidence.

## Stage 2.10 core gateway integration verification

Preflight at accepted commit `cfff181`: clean worktree and **346 passed, one existing Starlette warning in 14.89 seconds** through the approved local path. The default Uvicorn entry point previously had no environment path for complete provider capability declarations or an evaluation default target, so provider registration and usable evaluation provisioning required Python-only injection. The default factory now accepts operator-supplied eight-boolean capability JSON per selected provider model and an evaluation default provider/model. Invalid declarations fail closed; no capability is inferred or live verified. Existing factory injection remains available. An environment-driven startup regression confirms both configured adapters register without provider I/O.

A controlled local Uvicorn socket test reproduced small-event SSE buffering in the shared provider parser: HTTPX `aiter_bytes(chunk_size=4096)` waited for more bytes before yielding the first event, blocking gateway prefetch and response headers. The parser now consumes naturally arriving byte chunks while retaining its 64 KiB per-event limit. The socket regression observes the first SSE event before releasing the second, then observes `[DONE]`, health, evaluation provisioning, authentication, JSON serialization and owned-client shutdown. This is loopback HTTP with a mock upstream, not reverse-proxy or live-provider evidence.

The five focused integration tests exercise the actual application factory and real Gemini/Groq adapters over deterministic HTTPX mock transports: discovery, independent evaluation keys, authenticated `auto` and explicit models, JSON and SSE completions, two-turn tool transport, invalid credentials, validation/capability rejection before provider I/O, sanitized provider rate-limit errors, disabled hooks, environment startup and socket streaming. Existing Stage 2.7–2.9 lifecycle and security tests remain in the full suite. The dry-run smoke utility reported all six capabilities for both providers as `SKIPPED`; `--execute` was not used. No live provider call occurred. See [M1 acceptance](docs/M1_ACCEPTANCE.md) for the evidence matrix and blockers.

Final verification through the approved path: pip check **no broken requirements**; Ruff format check **61 files already formatted**; Ruff lint **all checks passed**; pytest **351 passed, one existing Starlette warning in 44.18 seconds**; `git diff --check` **exit 0** with line-ending notices only. A filename-only credential-pattern scan found no matches. No dependency, commit, push, live provider call or Stage 3 work was added. M1 remains pending eligible live provider/model verification, durable authentication persistence and production deployment evidence; routing, retries, fallback, policy enforcement and chaos injection remain Stage 3.

## Stage 2.9 final provisioning consistency review

Review of the uncommitted Stage 2.9 implementation at `cdd843d` began with **340 passing tests**. A controlled repository reproduced cancellation after team persistence but before `create_team` returned: the team stayed active because the route had not recorded its ID. A direct ASGI test reproduced cancellation during credential-body send after the route returned, also leaving the team active. The route now records each generated candidate before awaiting creation, compensates for failure or cancellation, and returns an `EvaluationCredentialResponse` that compensates if ASGI fails before accepting the credential body. Duplicate candidate collisions are excluded from compensation. Cancellation still propagates.

Compensation attempts team disable first with an AnyIO shield and a five-second asyncio bound in the same task. It independently removes the dynamic model default and policy. A known issued key is revoked if disabling fails. Secondary failures produce fixed diagnostics without replacing the original failure. If the repository fails both disable and revocation, or stores a key but fails before returning its ID, active records can remain; there is no atomic transaction guarantee. ASGI acceptance also cannot prove remote client receipt. Durable transactional storage and recovery are pending.

Policy isolation review found no defect: the route converts validated `blocked_topics` to an immutable tuple in a frozen `EvaluationPolicy`. A regression mutates both the original list and request after storage without changing the policy. Concurrent provisioning tests now check independent IDs, credentials, rpm values and topics. The existing default-disabled route registration, restricted-deployment documentation, inert chaos header, and normal chat authentication were preserved.

Focused Codex verification: **30 evaluation-hook tests passed**. Full Codex verification through the approved path: Ruff format check **59 files already formatted**; Ruff lint **all checks passed**; pytest **346 passed, one existing Starlette warning in 36.96 seconds**; `git diff --check` **exit 0** with line-ending notices only. The rollback fallback regression also authenticates the captured, revoked credential and confirms rejection. A filename-only credential-pattern scan found no matches. No live provider call, dependency change, commit, push, routing, fallback, policy enforcement, or Stage 2.10 work was added.

## Stage 2.9: organizer evaluation hooks

Preflight at accepted commit `cdd843d`: clean worktree and **316 passed, one existing Starlette warning in 9.48 seconds** through the approved execution path. The retained organizer brief specifies environment-gated team provisioning, optional `rpm`, `budget_inr` and `blocked_topics`, a returned `api_key`, provider name discovery, and a chaos header. It does not specify exact defaults, bounds, status codes, response envelopes, or an additional provisioning authentication requirement; the implemented choices are documented assumptions pending organizer confirmation.

`ENABLE_EVAL_HOOKS` now conditionally registers `POST /api/eval/team` and `GET /api/eval/providers`. Disabled routes return 404 and are absent from OpenAPI. Provisioning validates bounded policy settings, creates an isolated in-memory team and trusted model default, and issues a credential through the existing AuthService. The response is `{"api_key":"..."}` with `Cache-Control: no-store`; only the HMAC digest is stored. Post-creation failure removes the local policy/default and disables the team. Discovery returns sorted names from the actual provider registry without a live request. Normal chat authentication remains mandatory. The chaos header remains inert until Stage 3 routing and fallback.

Focused Codex tests: **24 passed** for gating, validation, policy isolation, concurrent unique provisioning, rollback, key authentication through chat, configured default resolution, discovery, and sanitized errors. Final Codex verification through the approved path: Ruff format check **59 files already formatted**; Ruff lint **all checks passed**; pytest **340 passed, one existing Starlette warning in 38.40 seconds**; `git diff --check` **exit 0** with line-ending notices only. No dependency, live provider request, commit, push, or Stage 2.10 work was performed.

Remaining: organizer confirmation of assumed response format, defaults, status and endpoint access; restricted deployment for the unauthenticated provisioning route; durable transactional team/policy storage across processes and restarts; actual rate, budget and topic enforcement; live provider capability and availability verification; request-scoped chaos injection, routing and fallback; deployment verification. The complete M1 milestone is not finished.

## Stage 2.8: OpenAI-compatible tool-calling verification

Preflight at accepted commit `395b0e4`: clean worktree and **277 passed, one existing Starlette warning in 25.07 seconds** through the approved execution path. Existing schemas, shared provider transport, Gemini/Groq adapters, authenticated chat endpoint, and SSE response layer already implement tool definition, tool choice, tool-call response, tool-result message, and streamed fragment transport. Focused deterministic tests found no production contract defect; no production source file was changed.

Added schema-level tests for multiple functions, JSON Schema parameters, `auto`/`none`/`required`/named choices, malformed definitions and IDs, and unchanged argument strings. Added authenticated gateway roundtrips using the real Gemini and Groq adapters over mock HTTP transports: one and multiple tool calls, preserved IDs across application-supplied results, missing versus reported usage, streamed interleaved fragments followed by a tool-result request, capability rejection before provider I/O, and sanitized malformed-provider errors. The gateway does not execute the synthetic function or business payment operations. Mock results do not verify live provider behavior or account-specific model capabilities.

Final Codex verification through the approved execution path: Ruff format check **57 files already formatted**; Ruff lint **all checks passed**; pytest **316 passed, one existing Starlette warning in 25.44 seconds**; `git diff --check` **exit 0** with line-ending notices only. Changed Markdown files decode as UTF-8 without BOM or null bytes. A filename-only credential-pattern scan found no matches. Remaining: live Gemini/Groq tool compatibility and `tool_choice` behavior; application-side argument validation and tool execution in the future refund application; broader PII guardrails; organizer evaluation hooks and deployment verification. No dependency, live provider request, commit, push, or Stage 2.9 work was added.

## Stage 2.7 final stream lifecycle review

Preflight at accepted commit `665fccf`: clean worktree and **266 passed, one existing Starlette warning in 27.00 seconds** through the approved execution path. Focused regressions reproduced three gaps: cancellation during `OwnedStreamingResponse.aclose` could mark a still-open upstream as closed; an exception raised during cleanup could mask a preceding provider protocol failure; and a client disconnect during first-chunk prefetch did not stop the blocked upstream operation.

The response now uses one shared cleanup task with separate started/completed state. Ordinary asyncio and AnyIO cancellation tests confirm that a suspended cooperative close completes before cancellation propagates. Concurrent close callers share the same operation. A five-second cleanup bound cancels and joins cooperative cleanup; an upstream close that ignores cancellation remains a fundamental asyncio limitation. Prefetch, service, and response cleanup preserve original failures and use fixed safe diagnostics. A request-scoped disconnect watcher runs only after body validation and during prefetch, then joins before Starlette takes over response disconnection handling. Direct ASGI tests confirm no response start, upstream closure, and no remaining watcher task when disconnection occurs before the first chunk.

Final Codex verification through the approved execution path: Ruff format check **55 files already formatted**; Ruff lint **all checks passed**; pytest **277 passed, one existing Starlette warning in 24.35 seconds**; `git diff --check` **exit 0** with line-ending notices only. No live provider call, dependency change, commit, push, or Stage 2.8 work was performed.

## Stage 2.7: authenticated SSE chat delivery

Preflight at accepted commit `7e79f18`: clean worktree and **241 passed, one existing Starlette warning in 4.71 seconds** through the approved local execution path. Stage 2.7 adds `ChatService.stream`, gateway first-chunk prefetch and alias-aware SSE serialization, explicit response and upstream ownership, a sanitized mid-stream terminal error event, and the valid usage-only chunk constraint. The prior `stream=true` HTTP 400 assertion was intentionally replaced with positive streaming coverage; non-streaming behavior remains unchanged.

For authenticated `stream=true`, the gateway resolves one concrete provider/model, checks declared capabilities, and fetches a valid first chunk before sending HTTP 200. Initial failures retain their mapped HTTP status. Subsequent chunks are delivered incrementally; a finish reason and successful upstream completion emit one `[DONE]`. A truncated or otherwise failed stream emits a safe gateway-specific `event: error` without `[DONE]` if the connection is writable. Cancellation, disconnection, send failure, and response abandonment close the stream without closing the shared application HTTP client. A cleanup exception is logged with a fixed safe event. This behavior is covered by deterministic fake-provider and direct ASGI tests; live provider compatibility, deployment buffering/compression, and supported-client error-event handling remain unverified.

Final Codex verification through the approved execution path: Ruff format check **54 files already formatted**; Ruff lint **all checks passed**; pytest **266 passed, one existing Starlette warning in 7.68 seconds**; `git diff --check` **exit 0** with line-ending conversion notices only. Changed Markdown files decode as UTF-8 without BOM or null bytes. A filename-only credential-pattern scan of changed files found no matches. No dependency, live provider request, commit, push, or Stage 2.8 work was added.

## Stage 2.6 final documentation and error security review

At accepted commit `987cff1`, the worktree was clean and the stated baseline was 239 passing tests. README byte inspection found UTF-8 with a BOM and zero null bytes in the accepted revision; its parent revision contained 22 null bytes, explaining Git's binary display for that historical change. Codex removed only the three-byte BOM. Git now reports a normal text diff (`1` insertion, `1` deletion) for `README.md`; all documentation text was preserved.

A deterministic test against the installed Uvicorn HTTP cycle reproduced an unexpected-error logging leak: Starlette sent the gateway's safe 500 envelope, re-raised the original synthetic exception, and Uvicorn logged its marker in a traceback. The gateway now catches that re-raise at its outer HTTP ASGI boundary and emits a fixed `internal_error` log event without the exception object or request data. The same test confirms the HTTP body and captured server logs omit the marker; another confirms cancellation still propagates. This is a focused boundary correction, not a claim that every future logger is sanitized.

Final Codex verification through the approved execution path: Ruff format check **51 files already formatted**; Ruff lint **all checks passed**; pytest **241 passed, one existing Starlette warning in 5.50 seconds**; `git diff --check` **exit 0** with line-ending notices only. The two new tests cover the reproduced Uvicorn log leak and cancellation propagation. No live provider request, new dependency, commit, push, or Stage 2.7 work was performed.

## Stage 2.6: authenticated non-streaming chat completion

Implemented `POST /v1/chat/completions` with the existing Stage 2.1 request/response schemas, Stage 2.5 team authentication, deterministic model resolution, one provider completion call, safe error envelopes, and application lifespan resources. Explicit registered model IDs select their provider; `auto` and unknown IDs use the authenticated team's configured default. Missing defaults fail closed. `stream=true` returns 400 before provider execution; SSE delivery remains Stage 2.7. Tool definitions and tool-call responses are transported, not executed. Actual usage is preserved and missing usage remains absent.

The application creates one reusable HTTPX client at startup and closes it if application-owned, including partial startup failures. Injected clients remain externally owned. Adapters require a configured provider key, model ID, and explicit provisional capability declaration; no capability is inferred. The default app has no provider declarations or teams, so the protected route remains unavailable until trusted configuration and team records are supplied. The in-memory authentication repository is only for local development and deterministic tests; production needs PostgreSQL persistence, constraints, transactions, and a secure pepper lifecycle. Bootstrap health readiness is unchanged.

Preflight at accepted commit `7b176f3`: clean worktree and **202 passed, one existing Starlette warning in 4.83 seconds** through the approved local execution path. Initial focused resolver/service tests passed **16 in 0.84 seconds**. HTTP and lifespan tests passed **17 in 8.53 seconds** after preserving the established auth envelope. Final Codex verification through the approved path: Ruff format check **50 files already formatted**; Ruff lint **all checks passed**; pytest **239 passed, one existing Starlette warning in 11.73 seconds**; `git diff --check` **exit 0** with only line-ending conversion notices. The final two regressions cover finite default HTTPX timeouts and bounded `Retry-After`. No live provider request was made; mocked tests do not establish Gemini or Groq compatibility. The default sandbox command runner still reported `helper_unknown_error: setup refresh had errors`; the approved path succeeded.

Remaining: account-specific live model/capability verification; durable team and key storage; trusted deployment configuration for capabilities/defaults; gateway SSE; Stage 3 routing, allowed-provider policy, retries, fallback, budgets, rate limits, cache, and guardrails; organizer evaluation endpoints; deployment verification. The complete M1 milestone is not finished.

## Stage 2.5: team authentication and API-key security

Implemented the focused `services/gateway/auth/` package and four deterministic test modules for credentials, the in-memory repository, service, and FastAPI dependency. Updated `services/gateway/main.py` to install only the auth error-envelope handler; no production authentication route, chat endpoint, evaluation endpoint, or public key-management endpoint was added. `DECISIONS.md` and `docs/ARCHITECTURE.md` record the security boundaries and production persistence requirements.

Preflight worktree was clean. The existing baseline passed **157 tests with one Starlette warning in 1.89 seconds**. Final Stage 2.5 verification through the approved local execution path: Ruff format check **39 files already formatted**; Ruff lint **all checks passed**; pytest **202 passed, one existing Starlette warning in 1.68 seconds**; `git diff --check` exited 0 with line-ending conversion notices only. A filename-only scan of source/tests found no common Gemini, Groq, or `sk-` credential patterns, and `.env.example` has no nonempty provider-key or pepper assignment. These scans are limited pattern checks; source review found only synthetic test material. No live provider request was made. The default sandbox command runner still reported `helper_unknown_error: setup refresh had errors`, while the approved path succeeded.

Authentication uses a configured `API_KEY_PEPPER` and fails closed without at least 32 bytes; health bootstrap remains available. The in-memory repository is for tests/local development and is neither durable nor multi-process safe. Production requires PostgreSQL constraints and transactions, secure pepper lifecycle and rotation, and operational review of revocation races. Chat-route enforcement belongs to Stage 2.6; organizer evaluation key issuance belongs to Stage 2.9. Independent Stage 2.5 review remains pending.

## Stage 2.4: Groq adapter and shared provider transport

### Final resource lifecycle correction

Independent review identified an early-close gap in both adapter stream wrappers. Codex reproduced it with a deterministic HTTPX stream that remained open after its first chunk and a retained reference to the inner transport generator: explicitly closing the outer Gemini or Groq generator left the response stream open. Both adapters now use `contextlib.aclosing` around the delegated generator. The focused regression test passed for both providers after the correction. Final verification: Ruff format check **28 files already formatted**; Ruff lint **all checks passed**; pytest **157 passed, 1 existing Starlette warning in 1.52 seconds**; `git diff --check` exited 0 with line-ending conversion notices only. No live provider request was made.

Implemented `services/gateway/providers/transport.py`, `groq.py`, `tests/unit/test_groq_adapter.py`, and `tests/unit/test_provider_transport.py`; refactored `gemini.py` and updated provider exports, `docs/PROVIDER_VERIFICATION.md`, `DECISIONS.md`, and this file. The shared transport owns alias-aware payloads, controlled response normalization, safe errors, `Retry-After`, HTTP lifecycle, and incremental SSE parsing. Gemini and Groq retain separate endpoints, credentials, model IDs, and explicit capability declarations. Streaming supports one choice at index 0, usage-only chunks, finish plus `[DONE]`, and a 64 KiB per-event byte limit. No live provider request was made.

Verification checkpoints through the approved local execution path: original baseline **113 passed, 1 existing Starlette warning in 1.37 seconds**; after Gemini extraction **113 passed, 1 warning in 3.48 seconds**; after Groq and shared transport implementation **155 passed, 1 warning in 1.53 seconds**. Final Ruff format check reported **28 files already formatted**, Ruff lint **all checks passed**, and `git diff --check` exited 0 with only line-ending conversion notices. The default sandbox command runner continued to fail with `helper_unknown_error: setup refresh had errors`; the approved path succeeded. Git status showed only Stage 2.4 files. Independent review remains pending.

Outstanding: account-specific live verification of Gemini and Groq model capabilities, quota, response shapes, and SSE termination. HTTPX operation timeouts do not enforce an end-to-end deadline; Stage 3 owns that policy. No routing, retries, fallback, budgets, circuit breakers, or gateway SSE transport were added.

## Stage 2.3: concrete Gemini provider adapter

Implemented `services/gateway/providers/gemini.py` and `tests/unit/test_gemini_adapter.py`; updated `services/gateway/providers/__init__.py`, `docs/PROVIDER_VERIFICATION.md`, `DECISIONS.md`, and this status file. The adapter uses an injected HTTPX `AsyncClient`, a protected `SecretStr` credential, and explicitly configured model capabilities. It normalizes non-streaming and SSE responses, classifies failures, and closes streaming responses without closing the shared client. No live provider request was made.

Codex inspected the current Stage 2.2 contracts and smoke utility. The sandbox command runner reported `helper_unknown_error: setup refresh had errors`; an approved local execution path worked. Verification: Ruff format check **24 files already formatted**; Ruff lint **all checks passed**; pytest **113 passed, 1 existing Starlette TestClient deprecation warning in 2.81 seconds**; `git diff --check` exited 0 with only line-ending conversion notices. Git status showed only the Stage 2.3 files listed above. These are local mocked-transport results, not live Gemini compatibility evidence.

Outstanding: independent Stage 2.3 review and authorized account-specific verification of model availability, quotas, streaming termination, tool calls, usage, and structured output. No Groq adapter, routing, retries, fallback, or gateway SSE transport was implemented.

## Stage 2.2: provider adapter interface

Implemented source files: `services/gateway/providers/__init__.py`, `base.py`, `errors.py`, `registry.py`, and `tests/unit/test_provider_interface.py`. `DECISIONS.md` and this status file were updated. The interface has async completion and async-iterator streaming contracts, model-specific immutable capability metadata, fixed-message normalized errors, and an instance-owned registry. No Gemini or Groq adapter, provider HTTP request, routing, retry execution, or SSE transport was added.

The latest developer-verified checkpoint **before Stage 2.2** was commit `46d579a`: Ruff format and lint passed, 48 pytest tests passed, and one Starlette TestClient deprecation warning remained. Codex read the current Stage 2.1 schema file for this implementation. The sandbox command runner failed with `helper_unknown_error: setup refresh had errors`, but an approved local execution path allowed verification. Codex ran Ruff format check (**22 files already formatted**), Ruff lint (**all checks passed**), pytest (**77 passed, 1 existing Starlette warning in 4.04 seconds**), and `git diff --check` (**exit 0**, with line-ending conversion notices for Markdown). Git status showed only the Stage 2.2 source, test, and documentation changes. Independent review remains pending. Live provider compatibility remains unverified.

## Previous stage history

## Stage 2.1: OpenAI-compatible schema subset

Implemented source files: `services/gateway/api/__init__.py`, `services/gateway/api/schemas.py`, and `tests/unit/test_chat_schemas.py`. `DECISIONS.md` and this status file were updated. The schemas cover typed chat requests, non-streaming completions, streaming chunks, function tools, token usage, and errors. No endpoint, authentication, routing, or provider call was added.

Codex attempted `Get-Location` once for this stage. It failed before execution with `helper_unknown_error: setup refresh had errors`; Ruff, pytest, Git checks, and current-file inspection could not run. The new Stage 2.1 tests and all nine existing tests therefore require a developer rerun before independent review. No live provider capability has been verified.

Developer manual verification after the Stage 2.1 implementation reported **47 pytest tests passed in 1.31 seconds** and Ruff lint passed. Nine files still required Ruff formatting. The existing Starlette TestClient deprecation warning remained. A Pydantic warning identified `JSONSchemaDefinition.schema` as shadowing a parent attribute. Codex subsequently renamed the internal field to `schema_` with the external alias `schema` and added an alias round-trip regression test. The command runner remained blocked, so these results **precede the correction**; the warning resolution, formatting, lint, and full test suite need a fresh run.

Outstanding: run the Stage 2.1 verification commands, review any failures, and obtain independent review. Stage 2.2 has not begun.

## Stage 1.6 history

## Implemented

Project-local Python package and environment configuration; gateway health routes; bounded explicit provider smoke utility; deterministic tests; CI workflow; architecture documents. Git was initialized and a Python 3.11.9 virtual environment was created.

## Verified by the developer's manual execution

- The existing virtual environment uses Python 3.11.9, and editable dependency installation completed.
- `pip check` found no broken requirements.
- Ruff passed after the developer formatted two files.
- Pytest reported **9 passed, 1 warning in 0.68 seconds**. The Starlette TestClient deprecation warning is non-blocking technical debt.
- Git ownership access was resolved for this repository, and the repository file listing was checked.
- `.env`, `.env.local`, and `.venv` were ignored; `.env.example` was explicitly excluded from ignore rules.
- Uvicorn started. `/health/live` returned HTTP 200 with `{"status":"live"}`; `/health/ready` returned HTTP 200 with `{"status":"ready","scope":"bootstrap"}`. Swagger documentation and OpenAPI schema returned HTTP 200. A favicon 404 is harmless.

These results were reported by the developer. Exact resolved package versions and command output were not provided to Codex. The readiness response covers the bootstrap process only; it does not attest to PostgreSQL, Redis, or provider connections.

After those manual test results, Codex added an SSE `[DONE]` completion check and one truncated-stream test. The command runner remained blocked, so the reported Ruff and pytest results do **not** cover this final source change. Rerun both checks before independent review.

## Verified by Codex execution

Preflight previously identified Windows, PowerShell, Python 3.11.9, Git, and Docker. The virtual environment previously reported Python 3.11.9. On final review, `Get-Location` failed before execution with `helper_unknown_error: setup refresh had errors`. Codex could not rerun installation, Ruff, pytest, Git checks, or endpoint requests. CI and real-provider checks have not run.

## Pending independent review

Stage 1.6 code, documentation, and security posture. No claim of independent acceptance is made.

## Blocked

Independent Codex reruns and current source inspection are blocked by the command-runner error above. Real provider verification requires eligible accounts, model identifiers, credentials kept outside chat, and explicit approval before sending requests. Cloud service checks require provisioned resources.

## Unverified

- Gemini account eligibility and free-tier model availability; Groq account eligibility and actual quotas.
- Selected model identifiers; streaming and tool-calling compatibility; token usage reporting; structured-output capabilities.
- Provider pricing and INR conversion configuration.
- Neon PostgreSQL connectivity and pgvector support; Upstash Redis connectivity and required commands.
- FastEmbed or another lightweight ONNX runtime; embedding quality, latency and memory.
- Free cloud hosting suitability and whether a combined cloud profile meets organizer requirements.
- Whether equivalent commercial cost accounting for free-tier requests is accepted.
- Whether mock-provider load testing meets the stretch performance requirement.
- Organizer rules concerning AI-assisted development.

No proposed free-tier limit, quota, or price is treated as a verified current fact.

