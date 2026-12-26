# Stage 5.1 guardrail and cache architecture

**Status:** Stage 5.1 remains proposed architecture, not an organizer-approved
production policy. Standalone source contracts now exist through Stage 5.8, but
they do not provision production policy or activate the public gateway.

Stage 5.2 and later standalone stages add immutable policy snapshots, input and
output PII protection, cache identity/storage, eligibility and invalidation
contracts. They do not activate public enforcement or cache lifecycle.

## Stage 5.10 opt-in gateway integration

Targeted actual-Redis tests verify cache miss/hit RPM and no-new-expenditure behavior, output-rejection liability, Groq-only fallback population, evaluation and streaming accounting, tenant isolation and sanitized cache-write failure. The output identity includes `output-v3+strict-json-v3+placeholder-prefix-v1`.

An injected `GuardrailGatewayIntegration` now composes the accepted standalone
contracts inside `ChatService.complete()` and `ChatService.stream()`. Normal
bootstrap remains disabled. Enabled composition requires trusted guardrail,
input-Pii, output-Pii and streaming resolvers; cache participation additionally
requires cache permission, request-specific reuse classification, prompt
identity and a `RedisCompletionCache`.

The effective request is the validated PII-protected copy used for routing,
provider serialization and financial estimation. Original blocked-topic
evaluation occurs before masking. PII-masked and streaming requests bypass
cache population. Cache hits re-protect candidates before delivery and do not
invoke or reserve a provider attempt. Cache misses execute the existing
executor lifecycle and population is bound to the actual successful target.
Cache write failures do not replay providers.

Public mappings and opt-in configuration are source behavior, not production
authorization. Missing prompt, reuse or evaluation authorities must deny cache
participation. Redis/policy operations are not atomic with delivery, and output
rejection does not reverse provider expenditure already reconciled by the
executor.

## Purpose and scope

Stage 5 should add a bounded, auditable policy boundary around provider I/O and
an exact-match cache for eligible non-streaming responses. It must not weaken
authentication, team isolation, RPM, routing, provider accounting or SSE
lifecycle guarantees.

Stage 4 remains source-integrated but not operationally activated:

- public `accounting_enforcement_active=False`;
- live Gemini/Groq usage compatibility is pending;
- normal-team billing provisioning and durable financial recovery are pending;
- the public insufficient-budget contract remains temporary;
- evaluation provisioning remains behind restricted external ingress.

## Proposed roadmap

The proposed decomposition is:

1. **5.1 Guardrail and cache architecture**: shared trust boundaries, versions,
   identity and failure modes.
2. **5.2 Trusted guardrail policy contracts**: immutable policy types, policy
   versions and a server-side policy resolver.
3. **5.3 Input blocked-topic enforcement**: compatibility with existing
   `EvaluationPolicy.blocked_topics`.
4. **5.4 PII detection and protection**: proposed local input/output detector.
5. **5.5 Output guardrails**: pre-delivery validation and safe rejection.
6. **5.6 Cache identity and tenant isolation**: canonical exact-match keying.
7. **5.7 Redis cache storage and TTL**: bounded storage and failure behavior.
8. **5.8 Cache eligibility and invalidation**: conservative cacheability rules.
9. **5.9 Streaming compatibility and evaluation bypass**: standalone trusted
   streaming-compatibility and explicit cache-bypass decisions. Production
   policy authority and gateway activation remain unresolved.
10. **5.10 Gateway integration**: ordered request lifecycle and operational gates.

This is a dependency-ordered proposal, not an organizer-approved plan. PII and
output validation are separate policy concerns, while cache work depends on
stable policy, prompt and routing versions. Streaming should remain unsupported
until output validation has a safe contract.

## Trust and policy resolution

The policy source must be server-side. Chat requests and headers must not supply:

- blocked topics;
- PII policy;
- policy mode or threshold;
- cache identity;
- cache bypass;
- provider/model eligibility;
- routing or price versions.

The existing `EvaluationPolicy` is a compatibility source:

- `rpm`;
- `budget_minor`;
- immutable `blocked_topics`;
- policy version.

Its topic strings are bounded to 32 nonblank strings of at most 100 characters.
This stored tuple is not a moderation classifier and must not be interpreted as
one.

Recommended Stage 5.2 contracts, subject to approval:

- `GuardrailPolicyVersion`: stable opaque version.
- `BlockedTopicPolicy`: immutable tuple plus normalization mode.
- `PIIPolicy`: detected categories, input action and output action.
- `CachePolicy`: eligibility mode, entry scope and retention limit.
- `PolicySnapshot`: team, policy versions and provenance.

Every request should resolve one immutable snapshot before guardrail, cache or
provider work. Policy replacement must not mutate an in-progress snapshot.

## Blocked-topic matching

The initial implementation should use deterministic normalized matching, not
semantic moderation:

1. Strict UTF-8 text.
2. Unicode NFKC normalization.
3. Trim and collapse whitespace.
4. Unicode case folding.
5. Exact phrase or escaped literal matching over normalized text.

No substring, transliteration, stemming, synonym or model-based interpretation
is guaranteed in this initial design.

Known limitations include:

- false positives from short common phrases;
- false negatives from typos, reordered words, aliases and obfuscated text;
- Unicode lookalike characters after permitted normalization;
- no semantic or intent understanding;
- no multilingual agreement unless separately tested and versioned.

Policy mismatch must produce a fixed safe error. The response must not echo the
blocked phrase or matched text.

Input guardrail rejection must occur before provider I/O, RPM admission in
enforced deployments, cache lookup, routing and financial reservation. It should
not consume the provider attempt or create an accounting hold.

The exact public status and error code require organizer approval. Proposed local
defaults are not adopted here.

## Stage 5.3 standalone input enforcement

Stage 5.3 implements a standalone deterministic evaluator only. It does not
activate gateway enforcement, provider I/O, RPM, accounting or cache behavior.

Evaluated provider-bound text fields are:

- `system`, `user`, `assistant` and `tool` message `content`;
- assistant `tool_calls[].function.name`;
- assistant `tool_calls[].function.arguments`;
- tool definition `function.name`;
- tool definition `function.description`;
- tool definition `function.parameters`, serialized deterministically as JSON.

The request schema is text-only. It does not support content-part arrays or
multimodal input. If provider serialization adds content parts or another
provider-bound text field, it is unsupported until the schema and provider
contract are amended. Message values remain separate; the evaluator does not join
one message to another to manufacture a phrase.

The standalone boundary processes at most 256 messages and 64 KiB of combined
message/tool text. Tool text is also bounded separately at 64 KiB. This is a
development contract, not an organizer-approved request limit. It rejects
oversized input rather than truncating it.

The standalone evaluator evaluates only text fields supported by the existing
`ChatCompletionRequest` schema: message content, assistant tool-call names and
arguments, tool names, tool descriptions, tool parameter JSON, and serialized
response-format schema content. Tool choice, model and provider fields are
separate routing metadata and are not treated as message text. Message
boundaries remain separate and are never concatenated to manufacture a phrase.
Unsupported content-part arrays and provider-only fields remain out of scope.

Matching uses NFKC, casefold, whitespace collapse and trim, followed by escaped
literal regex phrases with Unicode-aware word boundaries. It is not semantic
moderation. Single words require adjacent identifier characters; underscores are
treated as identifier characters, while punctuation boundaries are accepted.
Topics beginning or ending in punctuation use punctuation-aware boundaries.
Regex metacharacters are escaped.

## PII policy

Stage 5.4 provides standalone deterministic PII detection and protection only.
Supported synthetic categories are:

- ASCII email-address candidates using a conservative local-part/domain pattern.
- Telephone candidates matching the implementation's explicit formats: 10-digit
  local forms beginning 6-9; `0` or `91` prefixes; `+91`; or `+` plus a 1-3 digit
  country code and 6-12 subscriber digits. A single space or hyphen is accepted
  at the implemented separator positions; parentheses and dotted formatting
  are not supported.
- 13-19 digit payment-card candidates with optional spaces or hyphens between
  digits and a valid Luhn checksum.
- 12 ASCII-digit Aadhaar-like candidates, first digit 2-9, passing Verhoeff.

Formats and checksums identify candidates only; they do not prove a real
identity. Detection is not semantic, contextual or complete and can have false
positives and false negatives. No name/address recognition or external
verification is performed. Detection uses the original text without Unicode
normalization; spans are Python string indices and refer to that original text.
Each finding stores a validated source length, and offsets must be non-boolean
integers within that length. Overlapping intervals are merged by connected
component, per field, using deterministic category precedence; the union is
masked so partially or transitively overlapping findings cannot expose a tail.

MASK and REJECT are trusted immutable policy modes resolved asynchronously for
the authenticated team. The standalone PII policy contract is separate from the
accepted Stage 5.2 blocked-topic policy. Both resolver interfaces are
asynchronous; the existing evaluation resolver performs its process-local
synchronous store lookup inside that async boundary. Missing, invalid, unavailable and
cross-team policies fail closed. MASK replaces findings in free-text message
content with fixed category placeholders (`[EMAIL_REDACTED]`,
`[PHONE_REDACTED]`, `[PAYMENT_CARD_REDACTED]`, `[AADHAAR_REDACTED]`) in a deep
request copy; it does not mutate the caller's request or guarantee anonymization.
Detected PII in structured fields is rejected rather than rewritten. This
includes model and tool identifiers, tool-call IDs, tool-result `tool_call_id`,
named tool-choice names, function names/arguments, tool definitions/descriptions/
parameters, and response-format schemas. Only the free-text message content is
maskable. Findings retain category, original span and a validated safe field
location plus source length, not the detected value. A frozen result owns an
immutable serialized request snapshot; its `protected_request` accessor returns
a newly schema-validated copy. Clean and masked direct construction rechecks all
categories enabled by the attached trusted policy against every supported
provider-bound field. Masking is revalidated after reconstruction and fails
closed if any enabled-category finding remains or if replacement expansion
exceeds the byte limit.

Processing rejects more than 256 messages or more than 64 KiB of combined
supported provider-bound text, including a 64 KiB tool-text ceiling. Counts use
UTF-8 bytes; there is no truncation. JSON text is serialized incrementally and
fails when the byte ceiling is exceeded; malformed Unicode and unsupported or
excessively nested structures fail closed. Initial HTTP body parsing and JSON
decoding happen before this standalone evaluator and are outside these bounds.
The shared Gemini/Groq transport serializes the validated request fields but
overrides `request.model` with the separately resolved adapter `model` argument.
The standalone protector scans the request's `model` field but does not receive
that trusted routing target; future protection-to-transport composition must
preserve the distinction.

PII protection identity is a deterministic versioned SHA-256 digest of team,
mode, source version, enabled categories and explicit detector/masking semantics
version (`detector-v1+mask-v1`); changes to regex, checksum or placeholder
semantics require a semantics-version bump. It is not an authorization proof,
encryption key or cache implementation. No cache population or identity
integration exists. Tool-call argument strings are scanned as supplied and,
when valid JSON, decoded JSON text is also scanned so JSON escapes do not bypass
candidate checks. Incomplete/malformed argument strings are preserved by the
existing schema and scanned as raw text only; other encodings are not universally
decoded, so arbitrary encoding cannot be claimed as covered. Future activation
must evaluate blocked topics on original
input before masking, protect later prompt-introduced content, use the final
protected request for provider serialization and financial estimation, make
PII-finding requests cache-ineligible, and avoid reservation/provider work for
rejected requests. Standalone output PII protection is implemented in Stage
5.5. None of these lifecycle hooks, public HTTP errors or gateway enforcement
are active.

Proposed initial PII detection is deterministic and local:

- validated labels for common identifiers;
- explicit regex or parser evidence;
- no paid third-party moderation dependency;
- no provider call for classification;
- confidence thresholds only if explicitly versioned and reviewed.

Detection is not proof of identity or completeness.

Masking and rejection are separate policy modes:

- **Reject**: fail before provider I/O or cache lookup.
- **Mask**: replace identified spans with fixed placeholders and record an
  immutable `pii_action` in policy evidence.
- **Pass**: permitted only by an explicit policy; not the default.

Masking must not change the cache key ambiguously: the provider request and
cache identity must use the same approved canonical representation. Raw PII must
not be written to cache keys, logs, traces or prompt telemetry.

Output validation must happen before delivery. A rejected output retains any
provider expenditure already incurred and must not erase or settle against
uncertain usage. Cache population is prohibited for guardrail-rejected or
uncertain output.

Guardrail detector failure should fail closed for enforcement-enabled requests,
unless a separately approved fail-open mode exists. Fail-open must not be the
default and must not be implied by missing configuration.

## Request lifecycle

Recommended request lifecycle:

1. Authenticate the team.
2. Validate the strict chat request.
3. Parse and authorize the chaos directive.
4. When enforcement is enabled, perform one RPM admission.
5. Resolve an immutable guardrail policy snapshot.
6. Apply input guardrails.
7. Resolve prompt and routing policy.
8. Determine cache eligibility.
9. Perform exact cache lookup.
10. On cache miss, select and authorize provider/model/routing.
11. Reserve and confirm independent attempt accounting.
12. Invoke the provider.
13. Reconcile actual usage and financial liability.
14. Apply output guardrails before client delivery.
15. Populate cache only for eligible, complete and guarded results.
16. Return JSON or SSE.

RPM precedes input guardrails for authenticated, schema-valid requests because
this is the accepted Stage 4.10 request boundary: authentication and request/
chaos validation complete, then one key-scoped RPM admission occurs, before
provider or financial work. This makes the RPM decision independent of later
guardrail outcomes and prevents provider/RPM policy from being supplied by the
client. It also means a later guardrail rejection consumes the one valid
authenticated request admission.

Malformed requests are rejected before RPM admission. An explicitly blocked
input guardrail runs after RPM admission and therefore must not create provider
financial authorization or a cache entry.

Provider reservations must not occur for input or cache-hit guardrail decisions.

## Exact-match cache

The initial cache is exact-match only. No semantic embedding, similarity search
or nearest-neighbor lookup is allowed.

The canonical key should be a versioned SHA-256 identity over:

- team ID;
- prompt version;
- provider identity;
- exact concrete model ID;
- canonicalized message representation;
- `temperature`;
- `top_p`;
- `max_tokens` and `max_completion_tokens`;
- tool declarations and tool choice;
- response format;
- routing policy version;
- guardrail policy version;
- PII input transformation version;
- cache format version.

Do not include the API key, key ID, credential digest or response.

SHA-256 is an identity function, not encryption. It does not protect the
prompt or response. Sensitive content must not be retained merely because the
key is hashed.

Tenant isolation requires the trusted team identity to be bound into the key
and independently validated against cached-entry ownership. A matching hash
without a matching team/entry binding is not a cache hit.

The identity must include every response-affecting parameter. It must use the
actual resolved concrete provider and model, not an unresolved `auto` label or
a primary target that was not selected. If routing or fallback changes the actual
target, a cache entry may be stored only under the identity of that actual
provider/model and only for an eligible, complete, guarded response.

Fallback responses must not be stored under a primary-provider identity. If the
actual provider/model cannot be safely resolved or pinned, cache lookup and
population are bypassed. Missing prompt, routing, guardrail or cache-format
versions make the request ineligible.

The key namespace should be isolated by team and cache type. A proposed shape is:

`tomato:m3:v1:cache:{team:<team_id>}:completion:<sha256>`

The exact namespace is implementation design, not organizer approval.

Canonicalization must reject or disable caching when:

- schema-normalization is ambiguous;
- tool arguments are noncanonical;
- prompt version is missing;
- routing policy version is missing;
- guardrail policy version is missing;
- provider/model is not an exact concrete target;
- response metadata depends on wall clock or provider generation state.

## Cache entry contract

An entry should contain only:

- canonical key version;
- team ID;
- provider/model;
- guarded normalized response;
- guardrail policy and result versions;
- prompt/policy generations;
- creation time;
- bounded payload size;
- cache format version.

Do not cache raw credentials, provider response headers, raw provider bodies,
internal Redis keys, attempt records or financial evidence.

The initial bounded TTL is proposed as 300 seconds. This is a provisional
engineering default, not organizer approval. It also requires bounded entry size,
for example 64 KiB, and Redis `noeviction` or equivalent operator controls.
The actual TTL and size must be approved before implementation.

## Cache failures and corruption

Cache read failure should fail open to provider execution only when caching is
optional and the financial/routing path remains intact. It must not weaken
guardrail, authentication or accounting enforcement.

Cache write failure must not change the provider response. It should not retry
financial operations or open a provider attempt.

Corrupt entries must be treated as misses and removed with a fixed safe
diagnostic. Key/value mismatch, invalid response shape, missing versions or
unexpected team/provider metadata prevents use.

Corrupt-entry cleanup must be conditional: compare the entry's canonical key,
team, format version and current generation before deleting it, or use a
generation-fenced Redis operation. Cleanup must not delete a concurrently
replaced valid entry.

Cache expiration and eviction must not mutate held, settled or uncertain
financial records.

A cache hit creates no provider attempt evidence, reservation, IN_FLIGHT
transition, usage record or expenditure. It must not fabricate historical
provider usage or present cached usage as current provider usage.

## Cache eligibility

Conservative initial exclusions:

- streaming requests;
- tool-call requests or tool-call responses;
- evaluation workloads unless explicit trusted bypass and isolation are approved;
- personalized or PII-containing requests;
- guardrail-rejected requests;
- failed provider responses;
- incomplete or malformed responses;
- missing usage if provider accounting requires usage;
- uncertain usage or reconciliation;
- missing prompt, routing, provider/model or guardrail versions;
- non-repeatable response formats or provider metadata;
- requests where cache population would expose cross-team content.

Trusted evaluation cache bypass means skipping cache lookup and cache population
and executing the normal provider path. It does not bypass authentication,
RPM admission, input/output guardrails, provider eligibility or required
financial authorization. The bypass privilege must be server-issued and
identity-bound; chat fields and headers cannot set it.

Evaluation workers should explicitly request cache bypass. This is compatible
with the existing architecture, which already requires explicit model/prompt
versions and controlled cache bypass.

## Streaming tradeoffs

### Full-response buffering

Pros:

- complete output guardrail validation;
- no token delivery before final safety decision;
- simpler cache eligibility.

Cons:

- changes streaming latency and memory use;
- requires output guardrail before `[DONE]`;
- must preserve cancellation and financial reconciliation;
- cannot stream during provider execution.

### Incremental inspection

Pros:

- preserves low latency;
- detects local PII or blocked output during generation.

Cons:

- no final proof until stream completion;
- output can be retracted only before first delivery;
- partial provider text may already be disclosed;
- provider retry must stop after commitment.

### Unsupported guarded streaming

The recommended initial posture is to reject guarded streaming requests with a
fixed safe contract until output validation semantics are approved. This avoids
silent partial disclosure and preserves existing financial liability and SSE
ownership. Unguarded streaming remains a separate, explicitly non-guardrail
operational mode.

No proposal should weaken existing `[DONE]`, cancellation, usage, reconciliation
or post-commit SSE error behavior.

## Security and privacy risks

- Cross-team cache leakage.
- Prompt or response PII retention.
- Cache key collision or incorrect canonicalization.
- Stale cache after policy, model or prompt generation change.
- Cache poisoning.
- Logging provider text or guardrail matches.
- Guardrail detector failure or silent bypass.
- Evaluation identity overriding normal-team policy.
- Cache reads before authentication or RPM.
- Financial state mutation through cache operations.
- Redis eviction or outage causing unsafe cache assumptions.
- Memory amplification through oversized cache values.
- Tool calls or personalized data being cached incorrectly.

## Operational blockers and approval decisions

Unresolved organizer requirements:

- block-topic matching contract;
- PII categories and mask/reject policy;
- output guardrail contract;
- public guardrail error codes;
- cache enablement;
- cache TTL;
- cache entry size;
- evaluation cache bypass policy;
- cache storage and encryption;
- live provider streaming guardrails;
- provider/model eligibility;
- normal-team guardrail and cache policies;
- token or prompt retention limits;
- organizer-confirmed RPM behavior before or after guardrail rejection.

Unresolved Stage 4 production blockers remain independently applicable:

- trusted provisioning authority;
- restricted ingress verification;
- durable financial recovery;
- trusted pricing;
- live provider usage compatibility;
- public accounting activation.

## Proposed Stage 5.2 scope

Stage 5.2 should implement trusted policy contracts only:

- immutable policy snapshot types;
- policy resolver interfaces;
- blocked-topic policy validation;
- policy version identity;
- deterministic normalized matching contract;
- fixed safe error types;
- no provider I/O;
- no cache implementation;
- no PII detector implementation;
- no financial or public activation.

Stage 5.2 requires developer approval of the blocked-topic semantics and policy
version source before implementation.

## Stage 5.5 standalone non-streaming output protection

The current Stage 5.5 implementation is a standalone deterministic PII
protector; it does not activate the gateway lifecycle above. It accepts a
trusted `AuthenticatedTeam`, validated non-streaming `ChatCompletionRequest`
context, normalized `ChatCompletionResponse`, and the existing asynchronous
team-bound `PIIProtectionPolicyResolver`. It reuses Stage 5.4 category
recognition, JSON-escape scanning, connected-overlap resolution and the fixed
category placeholders. MASK and REJECT remain trusted policy modes; missing,
invalid, unavailable and cross-team policy fail closed. Resolver exceptions
are sanitized and cancellation propagates.

The supported normalized response schema contains response `id`, `object`,
`created`, `model`, choices, optional usage, and for each choice an index,
assistant message, and optional finish reason. The evaluator scans separately:

- each choice's assistant `message.content`;
- tool-call IDs, function names and JSON argument strings;
- each choice's `finish_reason`;
- response `id` and `model`.

The fixed `object`, numeric creation/index fields and numeric token usage are
preserved but are not PII text candidates. `role` is schema-fixed to
`assistant`. The provider normalizer discards provider-only fields, including
unmodeled refusal/metadata fields, before this client-visible response schema;
those discarded fields are not claimed as evaluated. No fields from different
choices or response fields are concatenated.

Only ordinary free-text assistant content can be masked. Content requested as
`json_object` or `json_schema` is structured and cannot be rewritten. Independently
of request format, any content that parses as JSON is conservatively considered
structured and is rejected if PII is detected. JSON parsing rejects duplicate
object keys, nonstandard constants, non-finite numeric results and malformed
structured-looking text rather than allowing parser behavior to discard fields
or masking ambiguous JSON as prose. JSON object response format requires an
object root. Valid JSON tool arguments are scanned both as supplied and after
JSON decoding so escaped characters do not bypass detection; malformed tool
arguments fail closed because the normalized tool-call contract expects complete
arguments. The outer `ChatCompletionResponse` schema is revalidated; this
standalone evaluator does not implement a general JSON Schema validator for the
inner generated payload. PII in structured content, tool-call fields,
identifiers or metadata is rejected rather than mutated. No semantic PII
detection or comprehensive detection of arbitrary encodings is claimed.
Unrequested text that does not appear structured and cannot be parsed may
still be treated as free text; structured-looking text is conservatively
rejected on parse failure.

The request is revalidated using the Stage 5.4 request bounds (256 messages,
64 KiB aggregate supported text, 64 KiB tool text); its relevant context and
the normalized response are snapshotted before awaiting the policy resolver.
Direct result construction rejects conflicting request/context values.
Clean and masked outcomes own bounded serialized response bytes and return a
freshly schema-validated defensive copy. The original provider response is not
mutated. Final masked output is rescanned against all categories enabled by
policy. Rejected and required-failure results expose no deliverable response.
Findings retain validated category, response field location, original
Python-string offsets and source length, not matched values. The output
protection identity is a deterministic SHA-256 digest binding team/policy
identity and the versioned output extraction, strict-JSON and resource
semantics; the embedded PII policy identity binds detector and placeholder
semantics. It is an identity, not encryption or authorization.

The standalone evaluator cannot prove that the supplied request caused the
supplied provider response. Future gateway composition must pass the actual
request associated with that response. Shared provider transport overrides
the request's model value with a trusted resolved-model argument; future
composition must preserve that association and must not treat standalone
schema validation as provider provenance. Structured-looking but
unclassifiable text and arbitrary encodings remain detection limitations.

No organizer-approved output processing limits exist. This standalone
development contract therefore uses at most 64 choices, 256 total tool calls,
64 KiB aggregate supported UTF-8 text, 32 KiB tool text and 128 KiB serialized
response. These output-specific ceilings bound field traversal and defensive
serialization; they do not reuse the input message-count limit. Content is
rejected rather than truncated. Provider HTTP response parsing and buffering
occur before standalone evaluation and are outside these bounds.

The existing `EvaluationPolicy.blocked_topics` and Stage 5.3 evaluator authorize
input checking only. No output-topic policy or authorization was found, so
Stage 5.5 does not apply those topics to generated output. No comprehensive
semantic moderation is implemented. No ChatService/provider invocation,
financial settlement, budget reservation, RPM, Redis, cache, HTTP/SSE mapping,
or streaming code was changed. Output rejection cannot refund, release or
reverse provider liability; the original usage object is preserved and is not
recomputed from protected text. Protection is not retryable provider failure
and does not authorize replay or fallback.

Future composition must protect the complete non-streaming normalized response
before delivery, after provider execution and authoritative accounting
reconciliation remain independent. Output rejection must not change provider
usage evidence or financial liability. Protection failure must not be
classified as a retryable provider error. Streaming that requires protection
must be rejected before provider execution until a safe streaming contract is
implemented; independent chunk scanning is not complete-output protection.

Future cache composition must prevent rejected or failed outputs from
populating cache, consider only accepted protected responses, exclude
PII-finding responses under the conservative proposal, and run output
protection on cache hits. The output protection identity must participate in
future cache identity. No cache eligibility enforcement or cache mutation is
implemented in Stage 5.5.

## Stage 5.6 standalone exact-match cache identity

Stage 5.6 implements identity generation only. It adds `PromptIdentity`,
`CacheIdentity`, `CacheIdentityError`, and `CacheIdentity.derive()` as
standalone contracts. No prompt registry or version source exists, so the
caller must provide a trusted prompt ID and version explicitly; there is no
default or production prompt-version claim.

The identity binds the authenticated team ID, explicit prompt ID/version,
the current routing policy's strategy and allowed-provider set, requested
routing model, exact trusted resolved provider/model, the canonical effective
provider payload from `services.gateway.providers.transport.build_payload()`,
the allowed input `GuardrailPolicySnapshot` version, the clean input
`PIIProtectionPolicy` identity and Stage 5.5's `OutputProtectionIdentity`.
The shared `RoutingPolicy` currently has no separate version field, so its
effective fields are included directly. A future versioned routing source
must bind that version too. The provider payload semantic marker must change
if `build_payload()` serialization semantics change. API-key identifiers,
credentials, response bodies and raw prompt text are not included.

`CacheIdentity.derive()` requires same-team authenticated, guardrail, input
PII and output PII context, an allowed input decision matching the supplied
guardrail version, a clean PII result with no findings, and a resolved target
allowed by the routing policy. It fails closed for absent/invalid/mismatched
context, blocked input, masked/rejected or PII-bearing input, streaming,
nonempty tool definitions/call history, any tool choice, tool-result messages,
and unsupported or oversized canonical input. Explicit empty tool arrays
remain in the payload and therefore affect identity. The request snapshot is
revalidated by Stage 5.4's provider-bound extractor. Gemini and Groq both use
the same shared `ProviderTransport`/`build_payload()` path; no adapter-specific
payload transformation was found. The builder overrides `model` with the
trusted concrete target and forces non-streaming for the effective payload.
A non-`auto` request model must exactly match that target. The schema's
supported fields are `model`, ordered `messages`, `temperature`, `top_p`,
`max_tokens`, `max_completion_tokens`, `stream`, `stream_options`, `tools`,
`tool_choice` and `response_format`; unknown fields such as `n`, `stop`,
`seed` and penalties are rejected by the strict schema.

The supplied `GuardrailInputDecision` contains no request fingerprint.
Derivation therefore re-extracts and re-evaluates the exact clean effective
request against the supplied snapshot using Stage 5.3's existing extraction,
normalization and literal matching primitives. This prevents an allowed
decision for request A from being paired with blocked request B, and proves
that the current content satisfies that policy snapshot. It does not prove
which request was evaluated historically or that a historical evaluator ran.

Canonical JSON uses UTF-8, sorted object keys, ordered arrays, exact strings
without normalization, finite numbers and compact separators. Integer and
floating-point representations remain distinct (`1` vs `1.0`); `-0.0` and
`0.0` remain distinct. The shared transport's `exclude_none` behavior makes
omitted and explicit-null optional fields equivalent, while explicit empty
arrays remain serialized. It rejects malformed Unicode, unsupported values,
cycles, depth above 128, more than 131,072 nodes, or canonical output above
512 KiB. Canonical strings are UTF-8 counted incrementally before bounded
encoding. Stage 5.4 separately revalidates 256 messages, 64 KiB aggregate
supported text and 64 KiB tool text. No truncation occurs. Initial HTTP body
parsing remains outside the standalone evaluator's bounds.

`CacheIdentity.value` is `cache:v1:<sha256>`. The proposed logical
namespace-bound key string is
`<validated-namespace>:cache:{team:<team_id>}:completion:<sha256>`. The
namespace is checked with the existing Redis namespace validator, and the
resource segment is distinct from RPM and financial keys. At Stage 5.6
completion, the `RedisKey` allowlist did not admit this resource and Stage 5.6
itself performed no Redis I/O, cache storage, ownership enforcement, TTL or
lookup/population. Stage 5.7 adds the exact cache resource to the trusted
allowlist. SHA-256 is not encryption or authorization.

Identity generation does not establish cache eligibility. It cannot prove
that a caller-supplied `ResolvedTarget` was the actual provider execution
target, or infer personalized/evaluation workloads. A future lookup must use a pinned eligible target, and population
after fallback must use the successful target from the execution attempt
records, never the primary target by assumption. Output PII findings and
final output protection, response completeness/failure, cache-hit output
protection, ownership and cache-entry validation remain future lifecycle
gates. No gateway activation, provider call, Redis mutation, RPM/financial
side effect, or change to normal bootstrap is part of this stage. Public
accounting remains disabled.

## Stage 5.7 standalone Redis cache storage

Stage 5.7 adds `CacheEntry`, `CacheStorageError`, `CacheWriteOutcome`,
`CacheReadOutcome` and `RedisCompletionCache` in
`services.gateway.guardrails.cache_storage`. `CacheEntry(...)` requires a
same-team authenticated team, `CacheIdentity`, trusted `ResolvedTarget` and
clean `OutputProtectionResult` with no findings. The storage boundary checks
tenant, identity, provider/model, output-policy identity and strict
`ChatCompletionResponse` validation. It cannot prove the supplied target was
the actual successful provider attempt or that the response came from it;
trusted caller lifecycle code must bind that provenance before writing.

The canonical JSON envelope includes schema version, tenant ID, identity and
version, a fresh per-put UUID-hex generation, provider/model, the fixed
`clean` output-protection status and output-protection identity, and the full
validated normalized response. It excludes requests/prompts, credentials and
provider headers. The response is retained as canonical serialized bytes,
not as mutable nested objects; response access reparses and validates a new
model copy. The clean marker and identity are useful consistency metadata, not
proof that output evaluation ran. Entry construction and deserialization
reject non-clean status, invalid metadata, unknown envelope fields, malformed
or noncanonical JSON, and invalid response structures. No streaming chunks
are accepted.

The public `CacheEntry(...)` constructor accepts a validated
`OutputProtectionResult`; that result constructor rescans the response against
its attached policy and request context. A successful construction carries
an in-process, nonserialized validation seal required by `put()`.
`CacheEntry.from_bytes()` creates an unsealed candidate, so a Redis `clean`
marker cannot be replayed as write-time output-protection evidence. Deserialized
candidates remain untrusted for delivery.

`CacheIdentity` is an opaque digest. `CacheEntry` can recompute and store the
identity of the policy attached to its `OutputProtectionResult`, but cannot
reverse the cache digest to prove that the same output policy was supplied to
`CacheIdentity.derive()`. The trusted population caller must pair the identity
and output result from the same effective request and same output-policy
snapshot. Team equality and matching policy labels alone do not prove that
relationship. `OutputProtectionResult` construction validates the response
against its attached policy and request context, but does not attest that a
specific resolver invocation or provider attempt occurred.

The entire serialized envelope has a strict 64 KiB UTF-8 byte limit. JSON
depth is at most 64 and node count at most 16,384. Duplicate object keys,
non-finite numbers, invalid UTF-8/Unicode, unsupported JSON values and
oversized data reject; there is no truncation. Redis reads check string type,
size and `PTTL` atomically before returning the bytes. Persistent values and
remaining TTL greater than 300 seconds are unsafe. JSON decoding and response
schema validation are performed by the Python storage layer after the
atomic bounded read. Initial request parsing and output-protection processing
before the cache layer are outside these bounds.

`RedisCompletionCache(foundation, *, ttl_seconds=300)` accepts only a strict
integer TTL from 1 through 300; this is trusted internal configuration, not
request input. `put(*, team, identity, target, entry)` performs one
single-key trusted Lua operation with `SET ... EX`, atomically assigning value
and TTL. Each write gets a new UUID-hex generation and concurrent writers
replace one another atomically (last writer wins). Ambiguous write timeouts
return an `uncertain` outcome and are not replayed. `get(*, team, identity,
target, output_policy)` requires current same-team output policy identity,
atomically reads only a bounded value with valid TTL, then validates envelope
and all supplied context. Retrieval checks output-policy identity consistency;
it does not re-run the PII detector or `protect_response()`. Redis contents
are not authenticated, so a forged `clean` marker is not evidence that output
protection ran. A `hit` is an untrusted storage candidate only, never
authorization to deliver; a future caller must re-protect every candidate
before delivery. There is no current gateway consumer. Read operations do not
extend TTL. The Lua read uses `PTTL` in milliseconds and evaluates missing,
expired, type, byte-size and value checks in one script. A value may expire
immediately after the successful script returns; a hit is not an expiry lease.
Wrong-type values and oversized values are returned as safe non-hits without
deletion because there is no bounded trustworthy byte snapshot for conditional
cleanup.

The requested model, trusted resolved target and provider-reported
`ChatCompletionResponse.model` are distinct values. The shared transport sends
the resolved model in the request but preserves the provider-reported model
from its response; no guarantee that those strings are identical was found.
The entry validates and binds its separate provider/model metadata to the
supplied target and cache identity, while the response schema independently
validates its reported model. Storage cannot prove that the provider-reported
value is genuine or originated from the supplied target.

Invalid bounded entries are compare-and-deleted atomically only if the stored
bytes still equal the exact bytes observed by the reader. Cleanup is attempted
only when bounded parsing exposes a valid generation; malformed or oversized
values without such evidence are conservatively left to expire. Redis write
timeouts/connection/invalid-response outcomes are sanitized and do not replay
mutations. Cancellation propagates. The cache uses a fresh generation for
valid writes so concurrent replacement does not match stale cleanup bytes.
Cancellation after dispatch does not prove that Redis did not apply a write
or cleanup. A `stored` outcome means Redis acknowledged the atomic command; it
does not attest AOF fsync or durable persistence (`appendfsync everysec`).

`RedisKeys.cache_completion(team_id, identity_digest)` allows only the exact
`cache:{team:<team_id>}:completion:<64 lowercase hex>` resource. The team
hash-tag intentionally co-locates keys in the existing Redis Cluster slot;
each script uses one key. `TrustedScript` now supports explicit per-script
argument byte and aggregate byte ceilings while preserving the original 4 KiB
per-argument default. Cache scripts allow at most 64 KiB per payload argument
and bounded aggregate arguments; all other Redis operations retain their
existing ceilings.

Cache storage shares the existing 128 MiB `noeviction` Redis service with
financial and RPM state. No eviction policy, financial key, TTL, reservation,
settlement, RPM, provider, gateway or normal bootstrap behavior changes. Cache
keys do not reserve capacity: `noeviction` prevents automatic eviction but
does not reserve memory for financial writes. Cache entries consume the same
128 MiB budget and can contribute to pressure that causes later cache or
financial writes to fail. Capacity isolation and monitoring remain future
operational work.
No cache hit is delivered or used in the public gateway. Stage 5.8 adds
standalone cache eligibility, candidate re-protection and invalidation; it
does not activate the gateway lifecycle.

## Stage 5.8 standalone cache eligibility and invalidation

The implementation adds `CachePermissionPolicy`,
`CachePermissionResolver`, `StaticCachePermissionResolver`,
`CacheReuseAssessment`, `CacheRequestEligibility`,
`CachePopulationEligibility`, and the functions
`evaluate_cache_request(...)`, `evaluate_cache_response(...)`,
`reprotect_cache_candidate(...)` and `store_cache_population(...)`.
Permission is an explicit team-bound server injection; missing, invalid,
cross-team, disabled or unavailable policy fails closed. The static resolver
snapshots caller mappings but is not production policy provisioning. There
is no public policy field, request-controlled cache mode, bypass header or
normal-team default.

Request eligibility requires an explicit `PromptIdentity`, current
input-guardrail decision/policy, clean input PII result, output PII policy,
resolved target, routing policy and a same-team permission. It additionally
requires an injected `CacheReuseAssessment` with classification exactly
`reusable`. Personalized, time-sensitive, external-state, evaluation and
unknown workloads are ineligible; content is not heuristically classified.
The injected authority must make that determination. The repository has no
prompt registry, cache-permission production resolver or trusted workload
classifier.

Population re-resolves permission and checks the exact `ResilienceExecutor`
success result. A private, nonserialized executor seal binds the trusted
authenticated team ID, final successful attempt's provider/model, the
deep-copied request snapshot supplied to the successful adapter and the
normalized response snapshot. The request fingerprint is computed before
awaiting the adapter, so later caller mutation cannot change the evidence.
Directly constructed, copied or replaced results are not provenance. A
bounded structural preflight limits strings/JSON values to 512 KiB, depth 128
and 131,072 nodes before deep-copy or Pydantic dump work; response values are
preflighted before normalization snapshots are fingerprinted. Missing trusted
team context or out-of-bound evidence prevents cache eligibility without
changing successful completion. The provider adapter remains trusted to honor
the existing non-mutation contract. This is non-cryptographic, in-process
provenance, not protection against arbitrary code running in the process.
The public `ResilienceExecutor.complete()` return type and financial lifecycle
are unchanged, and `ChatService` does not expose or consume cache evidence.

`evaluate_cache_response()` applies current output protection and, after its
await, rechecks both permission and the bound execution evidence before it
issues a population candidate for a clean, finding-free response. Masked
output is not population-eligible. `store_cache_population()` rechecks permission
before calling the existing storage API. The lower-level Stage 5.7
`RedisCompletionCache.put()` remains a storage primitive and does not itself
enforce cache permission or successful execution provenance; lifecycle
writers must use the eligibility-gated helper. Cache retrieval remains
candidate only. `reprotect_cache_candidate()` validates current team, identity, target,
permission and reuse context, then reruns the current output PII policy on the
candidate; only a validated clean or newly masked response is returned. A
masked candidate is not repopulated. These checks do not authorize a public
response or establish atomic coordination with an external policy store.

`RedisCompletionCache.invalidate(*, team, identity, target, observed)` accepts
a validated hit-shaped observation and uses atomic compare-delete on the exact
canonical envelope bytes. It is tenant/identity/target-bound; stale,
expired or replaced generations are not deleted. Its fixed outcomes are
`invalidated`, `not_current` or `uncertain`; ambiguous acknowledgements are
never replayed. It performs no scan or broad deletion. Existing entries are
not automatically purged after policy changes.

The cache permission resolver is asynchronous, like the Stage 5.2/5.4
resolver boundaries. `EvaluationPolicy` and its process-local store remain
synchronous and have no cache permission fields; no implicit adapter or
production default is introduced. No gateway lookup/population, evaluation
bypass, streaming policy, provider call, financial/RPM mutation or output
protection lifecycle is activated. SHA-256 identities and the in-process seal
are neither encryption nor authorization against arbitrary code running in
the process.

## Stage 5.9 standalone streaming compatibility and evaluation cache bypass

`services.gateway.guardrails.streaming_compatibility` provides
`StreamingProtectionRequirement`, the async
`StreamingProtectionRequirementResolver` protocol,
`StaticStreamingProtectionRequirementResolver`,
`StreamingCompatibilityDecision`, `StreamingCompatibilityError` and
`evaluate_streaming_compatibility(*, team, request, resolver)`.

The resolver must be injected by a trusted server-side composition layer and
resolve against the authenticated team's ID. Its explicit version-1
requirement is either `mandatory` output protection with a same-team
`PIIProtectionPolicy`, or `not_required` with no PII policy. Missing,
invalid, unavailable, unsupported-version and cross-team context cannot
default to disabled. The static resolver copies and freezes its input
mapping, but is test/composition infrastructure, not production provisioning.
No public request field, bypass header, team default or `enable_eval_hooks`
value supplies the requirement.

Non-streaming requests remain compatible with the complete normalized
response contract in Stage 5.5. Streaming is incompatible if output
protection is mandatory. An explicit trusted `not_required` policy can be
compatible; the decision does not itself protect or authorize output. Current
output PII protection accepts a complete normalized response, not incremental
chunks. A sensitive value can be split across chunks (for example
`alice@` / `example.test`, `+1-202` / `5550123`, or `4111 1111` /
`1111 1111`); chunk-local matching would miss such a value, and partial tool
arguments may not be valid JSON. Stage 5.9 does not buffer, inspect, mask,
truncate or reject chunks and claims no complete streaming PII detection.
Any future mandatory streaming protection requires an approved complete
response or incremental protocol, bounded buffering/delivery rules and
post-commit failure semantics before provider invocation can be enabled.

`StreamingCompatibilityDecision` is evaluator-issued, immutable, bound to
the exact team and canonical request snapshot, and contains only fixed status
and reason metadata. It reuses canonical request limits of 512 KiB, depth 128
and 131,072 nodes; initial HTTP parsing is outside this standalone boundary.
Resolver cancellation propagates; unexpected resolver details are replaced
with fixed sanitized reasons. This in-process contract is not an
authorization token or cryptographic proof.

`services.gateway.guardrails.cache_eligibility` provides
`CacheBypassDecision` and
`evaluate_cache_bypass(*, team, request, reuse, streaming_compatibility=None)`.
The result has equal `bypass_lookup` and `bypass_population` flags. Streaming,
evaluation, personalized, time-sensitive, external-state, unknown,
unclassified, invalid, cross-team and invalid-request cases fail closed.
When supplied, a missing, mismatched or incompatible streaming decision also
bypasses both. A `no_bypass_required` result is not cache permission:
existing team permission, request identity, output protection, execution
provenance and candidate re-protection gates still apply. The protected
`evaluate_cache_request(...)` path rejects streaming before resolving cache
permission.

Evaluation exclusion uses the existing injected `CacheReuseAssessment`.
There is no authoritative evaluation execution context or production
classifier. `EvaluationPolicy` and `EvaluationPolicyStore` are synchronous;
their input blocked-topic policy and evaluation-team provisioning do not
establish that a current chat request is an evaluation. No adapter, policy
field, async evaluation resolver, public endpoint or cache integration is
created. `CacheReuseAssessment` is team-bound but is not bound to a request
fingerprint. The trusted caller must derive a fresh classification from the
exact current request; the bypass decision binds itself to the request but
cannot prove the classification was derived from it. This seam must not
authorize production cache participation until that composition boundary is
explicitly enforced. Low-level `RedisCompletionCache.get()` and `put()` remain
storage primitives, not lifecycle authorization.

These contracts do not change `ChatService.stream()`, SSE framing or cleanup,
provider calls, Stage 4.8 stream accounting, cache identity, Redis, RPM,
financial reservation/settlement, routing, HTTP mappings or
`accounting_enforcement_active=False`. The actual public gateway remains
unchanged and no Stage 5.10 enforcement is activated.

Future composition must evaluate original-input blocked topics before
masking, protect later prompt-introduced content, and use the final protected
request for provider serialization and financial estimation. Rejected input
must not reach provider invocation or financial reservation. Under the
proposed baseline, PII-bearing requests are cache-ineligible. Evaluation
bypass may skip only cache lookup/population; it cannot bypass authentication,
RPM, guardrails, provider authorization or accounting. Output PII protection
remains Stage 5.5; no Stage 5.10 or later integration is active.
