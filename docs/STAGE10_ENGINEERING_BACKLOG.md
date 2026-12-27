# Stage 10 engineering backlog

The P0 items are release blockers, not optional enhancements. P1 and P2 work is deferred only where its dependency or evidence is unavailable for independent Stage 10 engineering.

| Priority | Work | Reason and dependency | Engineering risk while pending | Acceptance criteria |
| --- | --- | --- | --- | --- |
| P0 | Remote TLS deployment and restricted evaluation ingress | No eligible account, domain, certificate or approved organizer access path is available in this checkout. | Public provisioning could issue arbitrary keys; an HTTP browser session could expose team keys. | Verified HTTPS endpoint, gateway bound to localhost, Redis private, unauthorized `/api/eval/team` denied, trusted organizer call succeeds. |
| P0 | Live Gemini and Groq compatibility | No provider credentials or verified account-selected model capabilities were supplied. | Configured declarations may not match actual provider behavior or usage reporting. | Authorized request to each configured provider, recorded response and usage behavior without exposing credentials. |
| P0 | Stage 9 refund gateway integration | The refund domain and gateway adapter exist, but the dashboard-facing integration is unfinished. | The dashboard cannot safely run or prove a refund demonstration. | Reviewed authorization and idempotency path; demonstrated an approved synthetic fixture outcome. |
| P0 | Integrated acceptance and final deployment | Provider-backed end-to-end evidence and a remote environment are unavailable; Stage 9 dashboard integration remains unfinished. | Cross-component and deployment failures remain untested. | Complete integrated regression, Redis-enabled tests, live deployment smoke and independent acceptance. |
| P1 | Durable team/key and evaluation policy storage | Current repository and evaluation policy store are process-local. | Restart invalidates issued keys and policies. | Transactional durable repository, revocation semantics and restart/recovery tests reviewed. |
| P1 | Opt-in trace persistence and trace-ID discovery | Default Compose entry point does not configure the SQLite worker/reader, and chat does not expose a trace ID. | Trace view cannot follow a playground request automatically. | Approved trace-ID contract or discovery flow, persistent storage/retention, tenant-isolation and restart tests. |
| P1 | Shared-network Redis authentication | Current Redis is private to one Compose network and has no password; no remote/shared Redis design is approved. | Exposing that network would permit unauthorized data access. | Operator-managed ACL and secret injection, no public port, tested authenticated client and rotation procedure before any network expansion. |
| P2 | Load-based sizing and wheel-hash pinning | No representative traffic or ARM deployment environment is available. | Resource caps may require tuning; exact wheel artifacts may vary by platform. | Measured peak memory/CPU/disk under representative traffic and reviewed platform-specific hashed dependency artifacts. |

The current local Docker and Redis checks provide infrastructure evidence only. They do not satisfy the P0 live-provider or integrated-acceptance gates.
