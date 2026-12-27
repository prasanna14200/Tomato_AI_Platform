# Control-plane architecture

## Scope and trust boundary

The implemented control plane is a set of in-process contracts and resolvers
composed into the gateway. It is not a separately deployed service, remote
policy API, durable control database, or distributed configuration protocol.
Trusted application wiring supplies a `ControlPlaneRepository`, a
`PromptRegistry`, provider adapters, and optional accounting, cache, guardrail,
and trace dependencies. The application factory requires the repository and
prompt registry together; startup validates that a usable snapshot is present.
The module-level default app does not enable a control plane implicitly. There
is no control-plane environment variable, HTTP administration endpoint, or
automatic provisioning path. Callers can build snapshots from trusted Python
records or use the schema-v1 strict JSON `load_control_plane_document`,
`load_control_plane_bytes`, and `load_control_plane_file` functions before
composing the repository.
The loader rejects unknown/duplicate fields and non-strict scalar forms.
Default JSON input is limited to 64 KiB, depth 32, and 16,384 nodes, with hard
parser ceilings of 1 MiB, depth 64, and 131,072 nodes. Snapshots are limited
to 256 teams and 256 provider/model records. These bounds are input contracts,
not production-scale capacity claims.

The authenticated team is the tenant authority. Request payloads do not choose
the team or its policy. Authentication precedes `GatewayControlPlane` request
resolution, which captures one immutable repository snapshot. The resulting
request context binds the resolved team, snapshot revision, exact prompt
identity, and (when required) the reconciled budget-ledger identity.

This is a trusted-process boundary. Python objects and internal capabilities
are not credentials for untrusted callers. Operators must protect application
composition, module access, process memory, and any administrative caller.

## Snapshot and policy flow

`ControlPlaneSnapshot` contains immutable team and provider/model definitions
with canonical content digests. The application-scoped
`ControlPlaneRepository` retains one active snapshot. Activation validates the
candidate and can compare expected version and/or digest before replacing the
active reference. A lock makes reads and activation atomic within that
repository instance and process only. There is no distributed CAS, retained
revision log, durable rollback, or cross-component transaction.
Version/digest CAS is content-based, not generation fencing; historical ABA
revision reuse is possible.

For each HTTP chat request, the current order is:

1. FastAPI validates the strict OpenAI-compatible request and resolves the
   bearer-key dependency to an `AuthenticatedTeam`; client-supplied team
   identity is not authority.
2. The route checks trusted chaos directives and accounting composition, then
   captures one snapshot and resolves configuration for the authenticated
   team. Unknown, inactive, inconsistent, or cross-team configuration fails
   closed. It resolves the exact bound prompt and performs read-only budget
   reconciliation when required.
3. The route emits an optional control-plane trace event and performs optional
   authenticated RPM admission.
4. `ChatService` checks input topics and applies input PII handling when the
   optional guardrail integration is composed, then performs its
   streaming-compatibility check. It builds the capability-eligible ranked
   plan. When cache integration is enabled, non-streaming eligible cache
   lookup follows planning and hits are re-protected before delivery;
   population follows successful provider execution and output protection.
   Streaming bypasses cache and uses the captured request context.
5. The executor rechecks trusted authorization at actual invocation
   boundaries, obtains required Redis-backed budget authorization, executes
   only eligible retry/fallback targets, and performs existing accounting
   finalization. Trace submission/persistence remains best effort.

An activation during execution affects later request captures; it does not
rewrite an already captured request. This is process-local snapshot
consistency, not a guarantee of immediate propagation to other workers.

## Prompt identity and lifecycle

`PromptIdentity` remains the globally unique `(prompt_id, version)` key used
by the existing registry and cache identity. Tenant ownership is enforced as
separate metadata and authorization: definitions may be global or owned by
one team, and a binding must match the registered definition's ownership.
Private missing and foreign definitions use concealed lookup failures.

`PromptRegistry` stores bounded, immutable definitions and returns a definition
only for the exact identity requested. It neither selects a latest version nor
consults lifecycle active pointers. A team's `PromptBinding` pins the exact
identity present in its captured snapshot.
Registry capacity defaults to 1,024 definitions and is configurable up to
10,000. Aggregate encoded definition payload is capped at 256 MiB; individual
content is limited to 64 Ki characters and metadata to 16 bounded entries.
Those payload counters do not include Python object or index overhead.

`PromptVersionManager` is a separate, bounded, process-local lifecycle manager:

- Registration is not adoption, and adoption is not activation.
- Adoption only accepts an existing registry definition and binds the family
  to the owner of its first successful adoption.
- Team-owned operations require the matching authenticated team. Global
  mutations additionally require the exact configured
  `PromptLifecycleAuthority` object.
- The same capability object may intentionally be configured on multiple
  managers. Its trust follows its distribution; manager-specific isolation is
  not guaranteed if operators share it.
- Activation and rollback change lifecycle references and content-free
  history only. They do not mutate prompt definitions, team bindings,
  repository snapshots, cache entries, or gateway configuration.
- The public `history` property returns immutable references across families
  and tenants without a tenant parameter. It is a trusted internal
  administrative view and must not be exposed through a tenant-facing API.

Lifecycle history is capped and never evicted. Once full, state-changing
activation and rollback fail without partial mutation. This preserves audit
history but can prevent emergency rollback. Any alternate policy requires
operator approval and a separately designed audit/retention contract.

## Budget authorization and component ownership

Budget policy in a snapshot describes the expected team limit; it is not a
live balance or authorization receipt. Request resolution reconciles the
team's Redis ledger and captures an exact immutable
`BudgetLedgerIdentity`. The executor rejects malformed, duck-typed, or
cross-team identity values, and the Redis reservation operation checks the
captured limit and generation atomically before authorizing expenditure.

Reconciliation is read-only. A successful snapshot load or policy resolution
does not reserve funds. Snapshot activation, prompt lifecycle changes,
provider calls, cache operations, trace persistence, and Redis ledger writes
are not one transaction. Redis remains the financial authority.
Ledger provisioning/replacement is a separate trusted, out-of-band operation.
If replacement occurs before request reconciliation, observing its new
limit/generation does not establish that historical liabilities were
preserved. The atomic generation check prevents a later replacement from
authorizing a reservation through an earlier captured identity, but is not a
ledger migration or history-preservation protocol.

## Cache and observability

Cache identity remains team-bound and incorporates the effective exact prompt
identity using the existing cache contract. Activation of a lifecycle pointer
does not alter a pinned prompt binding or rewrite cache identity. Gateway
eligibility and output-protection checks remain separate from low-level Redis
cache storage.

Control-plane trace events contain bounded identity/revision metadata, not
prompt content or prompt metadata. Trace submission and SQLite persistence are
optional and best effort. Authenticated trace retrieval filters by the
authenticated team; foreign and unknown traces share the same not-found
response. Trace history is not the prompt lifecycle administrative history.
Managed prompt content is trusted configuration, not a prompt-injection
prevention guarantee. Synthetic adapters establish deterministic test
behavior only; they do not certify live provider compatibility, provider
billing semantics, latency, or production capacity. Best-effort observability
does not guarantee durable or exactly-once delivery.

## Explicitly unimplemented

- A separately deployed control-plane service or authenticated administration
  API.
- Durable prompt registry or lifecycle state, multi-process synchronization,
  distributed activation, or cross-component atomicity.
- Automatic prompt adoption/activation, latest-version inference, or automatic
  rewriting of pinned team configuration.
- Tenant-facing cross-tenant prompt lifecycle history or an administrator
  authorization model.
- Live provider certification, and exactly-once or durable trace delivery.
- Prompt-injection-prevention, scalability, or production-readiness guarantees.

## Public integration signatures

Primary Python integration contracts exposed by the source include:

```python
ControlPlaneRepository.activate_snapshot(
    self,
    snapshot: ControlPlaneSnapshot,
    *,
    expected_version: str | None = None,
    expected_digest: RevisionDigest | None = None,
) -> ActivationOutcome

GatewayControlPlane.resolve_request(
    self,
    team: AuthenticatedTeam,
    request: ChatCompletionRequest,
    *,
    budget_service: BudgetReservationService | None,
) -> tuple[ChatCompletionRequest, ControlPlaneRequestContext]

PromptRegistry.resolve_for_team(
    self,
    resolved_team: ResolvedTeamConfig,
    authenticated_team: AuthenticatedTeam,
    *,
    snapshot: ControlPlaneSnapshot,
) -> PromptDefinition | None

PromptVersionManager.adopt_version(
    self,
    identity: PromptIdentity,
    authenticated_team: AuthenticatedTeam,
    *,
    authority: PromptLifecycleAuthority | None = None,
) -> PromptVersionAdoptionOutcome

PromptVersionManager.activate(
    self,
    prompt_id: str,
    identity: PromptIdentity,
    authenticated_team: AuthenticatedTeam,
    *,
    authority: PromptLifecycleAuthority | None = None,
) -> PromptVersionActivationOutcome

PromptVersionManager.rollback(
    self,
    prompt_id: str,
    identity: PromptIdentity,
    authenticated_team: AuthenticatedTeam,
    *,
    authority: PromptLifecycleAuthority | None = None,
) -> PromptVersionRollbackOutcome

BudgetReservationService.reconcile_limit(
    self, team_id: str, expected_limit_units: int
) -> BudgetLedgerIdentity

BudgetReservationService.reserve(
    self,
    request: ReservationRequest,
    *,
    expected_limit_units: int | None = None,
    expected_generation: str | None = None,
) -> ReservationDecision
```
