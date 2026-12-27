# Control-plane operations

## Composition and startup

The gateway control plane is enabled by explicit application composition; the
default module-level bootstrap is not silently populated with a team, prompt,
or control-plane snapshot. Supply a validated `ControlPlaneRepository` and
`PromptRegistry` together through the application factory. Startup validates
the snapshot. Missing or invalid required configuration fails closed rather
than falling back to another tenant's policy or selecting a prompt version.

The repository and prompt lifecycle manager are process-local. Provisioning or
activating state in one process does not update another process. Restarting
loses the in-memory snapshot, definitions, adopted references, active
lifecycle pointers, and history unless trusted application wiring reloads
them. There is no public control-plane administration endpoint.

## Safe rollout

1. Prepare a complete immutable candidate snapshot and validate it before
   activation. Review team ownership, active status, provider/model
   allow/deny policy, exact prompt binding, and accounting requirements.
2. When guarding against a lost update, supply the expected version and/or
   digest to `activate_snapshot`. An omitted expectation permits unconditional
   replacement. CAS is local to the repository instance; coordinate rollout
   across workers operationally. Version/digest CAS is content-based rather
   than generation-fenced and permits historical ABA revision reuse.
3. Register exact prompt definitions before referencing them. Confirm the
   definition's owner agrees with the binding. Do not infer the newest
   registered or lifecycle-active version.
4. Exercise authenticated requests with synthetic adapters and isolated test
   state. Verify the captured snapshot, effective prompt, eligible target,
   budget identity and tenant-scoped trace independently.
5. Monitor request failures and Redis ledger outcomes through existing
   sanitized diagnostics. Do not log prompt content, credentials, raw provider
   exceptions, or lifecycle authority objects.

An in-flight request retains its captured snapshot even if the repository is
activated during execution. A later request captures the new active snapshot.
This expected behavior does not promise distributed instant propagation.

## Prompt lifecycle administration

The `PromptVersionManager` must be held by trusted internal composition. The
`history` property is a cross-tenant administrative view, not a tenant-facing
read method. Do not expose it through an HTTP endpoint or pass it into
tenant-controlled code. Global adoption, activation, and rollback require the
exact `PromptLifecycleAuthority` object configured for that manager; possession
of an `AuthenticatedTeam` alone is insufficient for global mutation. If the
same capability object is configured on more than one manager, it authorizes
global operations at each of those managers by design.

Family ownership is fixed by the first successful adoption. Failed adoption
does not establish ownership; later mismatched ownership is rejected. Registry
presence alone is not lifecycle adoption, and adoption does not activate a
version. Rollback targets an exact previously activated version and changes
only the lifecycle pointer/history. It does not rewrite the gateway's pinned
snapshot binding.

## Capacity and exhaustion

The current prompt lifecycle defaults and hard maxima are:

| Resource | Default | Maximum | Exhaustion behavior |
| --- | ---: | ---: | --- |
| Prompt registry definitions | 1,024 | 10,000 | Registration rejected |
| Prompt registry content bytes | 256 MiB | 256 MiB | Registration rejected |
| Lifecycle prompt families | 1,024 | 1,024 | Adoption rejected |
| Adopted lifecycle versions | 10,000 | 10,000 | Adoption rejected |
| Lifecycle history entries | 10,000 | 10,000 | State-changing activation/rollback rejected |

The registry byte count bounds encoded definition payload, not total Python
heap usage. Lifecycle history is not evicted. If it reaches capacity, a new
activation or rollback fails atomically; idempotent operations that do not
change state remain available. In particular, a full history can block an
emergency rollback. Do not silently delete history, reserve hidden slots,
increase limits beyond the validated maximum, or add persistence/eviction.
Operators must approve a different exhaustion policy before implementation.

## Budget, cache, and trace boundaries

Control-plane budget resolution is read-only reconciliation. Redis reservation
logic validates the captured team, limit, and generation atomically; a
successful configuration resolution is not financial authorization. Preserve
the existing fail-closed behavior for absent, exhausted, stale, malformed, or
cross-team ledger identity.

Ledger provisioning or replacement is a separate trusted operational action.
Reconciliation observes current state; it cannot prove that historical
liabilities survived a replacement performed before request capture. The
generation check prevents a stale captured identity from authorizing a
reservation after later replacement, but it is not a ledger migration or
history-preservation protocol. Do not treat configuration activation and
ledger provisioning as one transaction.

Cache identity and prompt bindings remain exact and pinned. Policy-denied
requests must not be made eligible by a cache hit. Cache failures do not
authorize provider retries. Control-plane activation does not mutate Redis
cache entries or accounting state.

Trace persistence is opt-in and best effort. The authenticated trace API
returns only events for the caller's authenticated team. Lifecycle history is
not stored in or exposed through that trace API. No prompt content or metadata
should enter trace payloads. Queueing and persistence do not guarantee durable
or exactly-once delivery.

Managed prompt content is trusted configuration, not a prompt-injection
defense. Synthetic adapters validate deterministic gateway paths only; they do
not certify live provider compatibility, provider billing, or production scale.
No scalability or production-readiness target has been established.

## Verification commands

From the repository root on Windows, use the project virtual environment:

```powershell
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m pytest -q tests\unit\test_control_plane_prompt_registry.py tests\unit\test_control_plane_prompt_versioning.py tests\unit\test_gateway_control_plane.py tests\unit\test_gateway_control_plane_http.py
```

For tests requiring the local Redis service, set
`RUN_REDIS_INTEGRATION=1` and `REDIS_TEST_URL=redis://127.0.0.1:6379/0`, then
run the relevant `tests\integration` selectors. These tests create uniquely
scoped test namespaces and must clean up only keys they created. Never flush,
reset, or reprovision a shared or active financial ledger for verification.

For the full Redis-enabled regression in PowerShell:

```powershell
$env:RUN_REDIS_INTEGRATION = '1'
$env:REDIS_TEST_URL = 'redis://127.0.0.1:6379/0'
.\.venv\Scripts\python.exe -m pytest -q
```
