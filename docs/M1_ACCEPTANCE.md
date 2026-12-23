# M1 gateway acceptance evidence

Stage 2.10 verifies the core gateway locally. The upstream Gemini and Groq HTTP endpoints have **not** been called live. Mock results establish code behavior, not account eligibility, selected model support, quota, pricing, or production deployment compatibility. M1 is not fully accepted on this evidence alone.

| Requirement | Implemented | Mock integration | Local HTTP socket | Live provider | Remaining blocker |
| --- | --- | --- | --- | --- | --- |
| `POST /v1/chat/completions` OpenAI-compatible subset | Yes, text subset | Pass | Pass | Unverified | Wider OpenAI compatibility outside scope |
| Team Bearer authentication | Yes | Pass | Pass | Not applicable | Durable team/key store pending |
| Gemini adapter | Yes | Pass | Pass with mock upstream | Unverified | Eligible key and selected model required |
| Groq adapter | Yes | Pass | Not separately exercised over socket | Unverified | Eligible key and selected model required |
| Non-streaming JSON | Yes | Pass, both adapters | Pass | Unverified | Provider-specific response behavior pending |
| SSE streaming | Yes | Pass, both adapters | Pass, first event observed before upstream release; `[DONE]` observed | Unverified | Live termination, proxy buffering/compression pending |
| Tool calling and application-authored result turn | Transported, never executed | Pass, both adapters | Not separately exercised over socket | Unverified | Live model/tool-choice behavior pending |
| Unknown/`auto` model resolution | Trusted team default | Pass | `auto` pass | Not applicable | Team configuration and policy pending |
| Evaluation team provisioning | Gated route | Pass | Pass | Not applicable | Restricted access and durable storage pending |
| Provider discovery | Gated route, sorted registry names | Pass | Pass | Not a health check | Live availability unverified |
| Configuration and startup | Trusted capability JSON or factory injection | Pass | Pass | Not applicable | Production deployment configuration pending |
| Safe errors and resource lifecycle | Implemented for covered paths | Existing regression suite passes | Auth 401 and owned-client shutdown pass | Unverified | Broad PII guardrails and deployment behavior pending |
| Live provider evidence | Smoke utility prepared | Not a substitute | Mock upstream only | **UNVERIFIED** | Separate explicit authorization, eligible access, selected model IDs |

## Local startup and trusted configuration

Use Python 3.11 and install the project with `./.venv/Scripts/python.exe -m pip install -e '.[dev]'` on Windows PowerShell. Copy `.env.example` to a private `.env`. Configure `API_KEY_PEPPER` with at least 32 bytes of protected material. For each desired provider, set its `*_API_KEY`, `*_MODEL`, and `*_MODEL_CAPABILITIES_JSON`. Capability JSON must contain exactly eight boolean flags listed in the README; no flag is inferred and a declaration is a candidate until live verified. For a restricted evaluation run, set `ENABLE_EVAL_HOOKS=true`, `EVAL_DEFAULT_PROVIDER`, and `EVAL_DEFAULT_MODEL` to a registered target. The hook is disabled by default and unauthenticated provisioning must not be exposed publicly.

```powershell
.\.venv\Scripts\python.exe -m uvicorn services.gateway.main:app --host 127.0.0.1 --port 8000
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
```

Health readiness covers bootstrap only. The default application creates an in-memory authentication repository; teams and policies disappear on restart. No provider request occurs on import or startup. The application owns and closes its HTTPX client; a caller-injected client remains caller-owned.

## Separately authorized provider checks

The smoke utility reports independently for each configured provider and model across `chat`, `stream`, `tools`, `streamed_tools`, `usage`, and `json`. It preserves `PASS`, `FAIL`, `SKIPPED`, `UNSUPPORTED`, and `UNVERIFIED`; valid JSON shape alone is `UNVERIFIED` for schema enforcement. It uses finite per-operation timeouts, no retries, and sanitized failure details. Without `--execute`, no provider request occurs.

```powershell
.\.venv\Scripts\python.exe -m scripts.provider_smoke --provider both --capability all
# Run only in a separately authorized session with private eligible credentials and model IDs:
.\.venv\Scripts\python.exe -m scripts.provider_smoke --provider both --capability all --execute
```

The command with `--execute` makes up to six live requests per selected provider. Do not paste credentials into chat or commit them. Record dated results and update provisional capability declarations only after checking actual model behavior.

## Deferred boundaries

Stage 3 routing, retries, fallback, allowed-provider policy, rate and budget enforcement, blocked-topic enforcement, cache, guardrails, and chaos injection are not implemented. The gateway currently selects one provider statically and makes one request. Local loopback Uvicorn testing with a mock provider establishes neither reverse-proxy behavior nor production deployment readiness.
