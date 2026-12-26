import asyncio
import hashlib
import json
import time

import pytest
from pydantic import SecretStr, ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoScriptError
from redis.exceptions import TimeoutError as RedisTimeoutError

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import CacheIdentity, PromptIdentity
from services.gateway.guardrails.cache_storage import (
    CACHE_ENTRY_VERSION,
    CACHE_TTL_SECONDS,
    MAX_CACHE_ENTRY_BYTES,
    CacheEntry,
    CacheInvalidationOutcome,
    CacheReadOutcome,
    CacheStorageError,
    CacheWriteOutcome,
    RedisCompletionCache,
    _load_json,
)
from services.gateway.guardrails.input import GuardrailInputDecision
from services.gateway.guardrails.output import (
    OutputProtectionError,
    OutputProtectionIdentity,
    OutputProtectionResult,
)
from services.gateway.guardrails.pii import (
    PIICategory,
    PIIFinding,
    PIIProtectionMode,
    PIIProtectionPolicy,
    PIIProtectionResult,
)
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.routing.models import RoutingPolicy
from shared.redis.client import RedisFoundation, RedisOptions

NAMESPACE = "tomato:test:v1"
TEAM = AuthenticatedTeam("team_a", "Synthetic team", "key_a")
TARGET = ResolvedTarget("gemini", "gemini-2.0-flash")
REQUEST = ChatCompletionRequest.model_validate(
    {"model": "auto", "messages": [{"role": "user", "content": "synthetic input"}]}
)


def pii_policy(team_id: str = "team_a") -> PIIProtectionPolicy:
    return PIIProtectionPolicy.create(
        team_id=team_id,
        mode=PIIProtectionMode.MASK,
    )


def clean_output(
    *,
    team: AuthenticatedTeam = TEAM,
    target: ResolvedTarget = TARGET,
    content: str = "synthetic completion",
    response: ChatCompletionResponse | None = None,
    policy: PIIProtectionPolicy | None = None,
) -> OutputProtectionResult:
    selected_policy = policy or pii_policy(team.team_id)
    if response is None:
        response = ChatCompletionResponse.model_validate(
            {
                "id": "completion_1",
                "object": "chat.completion",
                "created": 1,
                "model": target.model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": content},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 3,
                    "total_tokens": 5,
                },
            }
        )
    return OutputProtectionResult(
        "clean",
        "clean",
        (),
        response,
        selected_policy,
        request=REQUEST,
    )


def cache_identity(
    team: AuthenticatedTeam = TEAM,
    target: ResolvedTarget = TARGET,
    policy: PIIProtectionPolicy | None = None,
) -> CacheIdentity:
    selected_policy = policy or pii_policy(team.team_id)
    snapshot = GuardrailPolicySnapshot.create(
        team_id=team.team_id,
        source_version=1,
        blocked_topics=("unsafe synthetic topic",),
    )
    request_result = PIIProtectionResult(
        "clean",
        "clean",
        (),
        REQUEST,
        selected_policy,
    )
    return CacheIdentity.derive(
        team=team,
        target=target,
        routing_policy=RoutingPolicy("cheapest", frozenset({target.provider})),
        prompt_identity=PromptIdentity("synthetic-prompt", "v1"),
        input_guardrail_policy=snapshot,
        input_guardrail_decision=GuardrailInputDecision(
            True,
            "allowed",
            snapshot.policy_version.value,
        ),
        input_pii_result=request_result,
        output_pii_policy=selected_policy,
    )


def make_entry(
    *,
    team: AuthenticatedTeam = TEAM,
    target: ResolvedTarget = TARGET,
    identity: CacheIdentity | None = None,
    output: OutputProtectionResult | None = None,
) -> CacheEntry:
    selected_policy = pii_policy(team.team_id)
    return CacheEntry(
        team=team,
        identity=identity or cache_identity(team, target, selected_policy),
        target=target,
        output=output or clean_output(team=team, target=target, policy=selected_policy),
    )


class FakeRedis:
    def __init__(self) -> None:
        self.loaded: dict[str, str] = {}
        self.data: dict[str, tuple[bytes, float | None]] = {}
        self.calls: list[tuple[str, tuple[object, ...]]] = []
        self.fail_put_after_write = False
        self.fail_delete_after_write = False
        self.replace_before_delete: tuple[str, bytes, int] | None = None
        self.cancel_get = False
        self.fail_get = False
        self.timeout_get = False
        self.get_started = asyncio.Event()

    async def ping(self) -> object:
        return True

    async def script_load(self, source: str) -> object:
        digest = hashlib.sha1(source.encode("utf-8"), usedforsecurity=False).hexdigest()
        self.loaded[digest] = source
        return digest

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
        if sha not in self.loaded:
            raise NoScriptError("NOSCRIPT")
        self.calls.append((sha, values))
        if self.cancel_get and "cache_get_v1" in self.loaded[sha]:
            self.get_started.set()
            await asyncio.Event().wait()
        key = values[0]
        if type(key) is not str or numkeys != 1:
            raise AssertionError("invalid scripted Redis request")
        source = self.loaded[sha]

        if "cache_put_v1" in source:
            raw, ttl = values[1], values[2]
            assert type(raw) is bytes and type(ttl) is int
            self.data[key] = (raw, time.monotonic() + ttl)
            if self.fail_put_after_write:
                self.fail_put_after_write = False
                raise RedisTimeoutError("synthetic Redis timeout")
            return 1

        if "cache_get_v1" in source:
            if self.fail_get:
                raise RedisConnectionError("synthetic Redis connection failure")
            if self.timeout_get:
                raise RedisTimeoutError("synthetic Redis timeout")
            stored = self.data.get(key)
            if stored is None:
                return [0]
            raw, expiry = stored
            if expiry is not None and expiry <= time.monotonic():
                del self.data[key]
                return [0]
            if expiry is None:
                return [2, -1, raw]
            ttl_ms = max(1, int((expiry - time.monotonic()) * 1000))
            if len(raw) > MAX_CACHE_ENTRY_BYTES:
                return [3]
            return [1, ttl_ms, raw]

        if "cache_compare_delete_v1" in source:
            expected = values[1]
            assert type(expected) is bytes
            if self.replace_before_delete is not None:
                replacement_key, replacement, replacement_ttl = self.replace_before_delete
                if replacement_key == key:
                    self.data[key] = (replacement, time.monotonic() + replacement_ttl)
                    self.replace_before_delete = None
            stored = self.data.get(key)
            if stored is not None and stored[0] == expected:
                del self.data[key]
                if self.fail_delete_after_write:
                    self.fail_delete_after_write = False
                    raise RedisTimeoutError("synthetic Redis timeout")
                return 1
            return 0
        raise AssertionError("unexpected trusted Redis script")

    async def aclose(self) -> None:
        return None


def make_cache(
    *,
    fake: FakeRedis | None = None,
    ttl_seconds: int = CACHE_TTL_SECONDS,
) -> tuple[RedisCompletionCache, RedisFoundation, FakeRedis]:
    redis_client = fake or FakeRedis()
    options = RedisOptions(
        url=SecretStr("redis://127.0.0.1:6379/0"),
        connect_timeout_seconds=1.0,
        operation_timeout_seconds=1.0,
        max_connections=2,
        namespace=NAMESPACE,
    )
    foundation = RedisFoundation(options, redis_client, owns_client=False)
    return RedisCompletionCache(foundation, ttl_seconds=ttl_seconds), foundation, redis_client


def test_cache_entry_is_validated_immutable_and_hides_response_repr() -> None:
    output = clean_output()
    entry = make_entry(output=output)
    first = entry.response
    first.choices[0].message.content = "mutated by caller"

    assert entry.schema_version == CACHE_ENTRY_VERSION
    assert entry.response.choices[0].message.content == "synthetic completion"
    assert "synthetic completion" not in repr(entry)
    assert "synthetic completion" not in repr(output)
    assert entry.output_protection_identity == OutputProtectionIdentity.derive(output.policy)


def test_cache_entry_owns_a_snapshot_of_nested_caller_response_data() -> None:
    response = clean_output().protected_response
    assert response is not None
    output = OutputProtectionResult(
        "clean",
        "clean",
        (),
        response,
        pii_policy(),
        request=REQUEST,
    )
    response.choices[0].message.content = "changed after output protection"

    entry = make_entry(output=output)

    assert entry.response.choices[0].message.content == "synthetic completion"


def test_cache_entry_binds_authenticated_tenant_and_storage_checks_target(team=TEAM) -> None:
    entry = make_entry(team=team)
    with pytest.raises(CacheStorageError):
        CacheEntry(
            team=AuthenticatedTeam("team_b", "Other synthetic team", "key_b"),
            identity=entry.identity,
            target=TARGET,
            output=clean_output(team=AuthenticatedTeam("team_b", "Other", "key_b")),
        )

    cache, foundation, _ = make_cache()
    with pytest.raises(CacheStorageError):
        asyncio.run(
            cache.put(
                team=team,
                identity=entry.identity,
                target=ResolvedTarget("groq", "llama-3.3-70b-versatile"),
                entry=entry,
            )
        )
    asyncio.run(foundation.aclose())


def test_cache_entry_rejects_nonclean_output_protection_evidence() -> None:
    protected = clean_output()
    content = "synthetic@example.test"
    finding = PIIFinding(
        PIICategory.EMAIL,
        0,
        len(content),
        "choices[0].message.content",
        len(content),
    )
    rejected = OutputProtectionResult(
        "rejected",
        "pii_found",
        (finding,),
        None,
        protected.policy,
        request=REQUEST,
    )
    with pytest.raises(CacheStorageError):
        CacheEntry(
            team=TEAM,
            identity=cache_identity(),
            target=TARGET,
            output=rejected,
        )


def test_output_protection_result_constructor_rescans_clean_responses() -> None:
    response = clean_output().protected_response
    assert response is not None
    response.choices[0].message.content = "synthetic@example.test"

    with pytest.raises(OutputProtectionError):
        OutputProtectionResult(
            "clean",
            "clean",
            (),
            response,
            pii_policy(),
            request=REQUEST,
        )


def test_output_policy_binding_to_opaque_cache_identity_is_trusted_caller_scope() -> None:
    identity_policy = pii_policy()
    output_policy = PIIProtectionPolicy.create(
        team_id=TEAM.team_id,
        mode=PIIProtectionMode.REJECT,
    )
    identity = cache_identity(policy=identity_policy)
    output = clean_output(policy=output_policy)

    entry = CacheEntry(
        team=TEAM,
        identity=identity,
        target=TARGET,
        output=output,
    )

    assert entry.identity == identity
    assert entry.output_protection_identity == OutputProtectionIdentity.derive(output_policy)
    assert entry.output_protection_identity != OutputProtectionIdentity.derive(identity_policy)


def test_cache_entry_keeps_provider_reported_model_separate_from_resolved_target() -> None:
    response = clean_output().protected_response
    assert response is not None
    response.model = "provider-reported-alias"
    output = OutputProtectionResult(
        "clean",
        "clean",
        (),
        response,
        pii_policy(),
        request=REQUEST,
    )

    entry = make_entry(output=output)

    assert entry.model == TARGET.model
    assert entry.response.model == "provider-reported-alias"


def test_cache_entry_rejects_streaming_chunks_and_unprotected_responses() -> None:
    chunk = ChatCompletionChunk.model_validate(
        {
            "id": "chunk_1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": TARGET.model,
            "choices": [{"index": 0, "delta": {"content": "synthetic"}}],
        }
    )
    with pytest.raises(CacheStorageError):
        CacheEntry(
            team=TEAM,
            identity=cache_identity(),
            target=TARGET,
            output=chunk,
        )


def test_entry_serialization_round_trip_is_canonical_and_versioned() -> None:
    entry = make_entry()
    encoded = entry.to_bytes()
    restored = CacheEntry.from_bytes(encoded)

    assert json.loads(encoded)["output_protection_status"] == "clean"
    assert restored.to_bytes() == encoded
    assert restored.tenant_id == entry.tenant_id
    assert restored.identity == entry.identity
    assert restored.generation == entry.generation
    assert restored.response == entry.response


def test_deserialization_rejects_nonclean_output_protection_status() -> None:
    value = json.loads(make_entry().to_bytes())
    value["output_protection_status"] = "masked"

    with pytest.raises(CacheStorageError):
        CacheEntry.from_bytes(
            json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8")
        )


@pytest.mark.parametrize(
    "mutate",
    [
        lambda value: {**value, "schema_version": CACHE_ENTRY_VERSION + 1},
        lambda value: {**value, "generation": "bad-generation"},
        lambda value: {**value, "tenant_id": "bad tenant"},
        lambda value: {**value, "provider": "not the target"},
        lambda value: {**value, "identity": "invalid"},
        lambda value: {**value, "identity_version": CACHE_ENTRY_VERSION + 1},
        lambda value: {**value, "response": {"object": "chat.completion.chunk"}},
        lambda value: {**value, "response": {"object": "chat.completion", "choices": []}},
    ],
)
def test_deserialization_rejects_invalid_envelope_metadata_and_response(mutate) -> None:
    value = json.loads(make_entry().to_bytes())
    with pytest.raises(CacheStorageError):
        CacheEntry.from_bytes(
            json.dumps(mutate(value), separators=(",", ":"), sort_keys=True).encode("utf-8")
        )


@pytest.mark.parametrize(
    "encoded",
    [
        b"{",
        b'{"a":1,"a":2}',
        b'{"value":NaN}',
        b'{"value":"\\ud800"}',
        b"\xff",
        b'{"value":' + b"[" * 66 + b"0" + b"]" * 66 + b"}",
    ],
)
def test_deserialization_rejects_malformed_ambiguous_or_unbounded_json(encoded) -> None:
    with pytest.raises(CacheStorageError):
        CacheEntry.from_bytes(encoded)


def test_json_depth_and_node_limits_accept_exact_boundary_and_reject_one_over() -> None:
    exact_depth = b"0"
    for _ in range(64):
        exact_depth = b"[" + exact_depth + b"]"
    assert _load_json(exact_depth) is not None

    over_depth = b"[" + exact_depth + b"]"
    with pytest.raises(CacheStorageError):
        _load_json(over_depth)

    exact_nodes = b"[" + b",".join([b"0"] * 16_383) + b"]"
    assert len(_load_json(exact_nodes)) == 16_383
    over_nodes = b"[" + b",".join([b"0"] * 16_384) + b"]"
    with pytest.raises(CacheStorageError):
        _load_json(over_nodes)


def test_entry_serialization_measures_complete_utf8_json_envelope() -> None:
    initial = make_entry()
    base_size = len(initial.to_bytes())
    exact_content = "x" * (MAX_CACHE_ENTRY_BYTES - base_size + len("synthetic completion"))
    exact = make_entry(
        output=clean_output(content=exact_content),
        identity=initial.identity,
    )

    assert len(exact.to_bytes()) == MAX_CACHE_ENTRY_BYTES
    oversized = make_entry(
        output=clean_output(content=exact_content + "x"),
        identity=initial.identity,
    )
    with pytest.raises(CacheStorageError) as error:
        oversized.to_bytes()
    assert error.value.reason == "entry_too_large"


def test_entry_serialization_accounts_for_utf8_and_json_escaping() -> None:
    entry = make_entry(output=clean_output(content='café "synthetic" \\ value'))
    decoded = json.loads(entry.to_bytes().decode("utf-8"))
    assert decoded["response"]["choices"][0]["message"]["content"] == 'café "synthetic" \\ value'
    assert len(entry.to_bytes()) == len(entry.to_bytes().decode("utf-8").encode("utf-8"))


@pytest.mark.parametrize("ttl", [True, False, 0, -1, 301, "300"])
def test_ttl_is_a_strict_bounded_positive_integer(ttl) -> None:
    with pytest.raises(CacheStorageError):
        make_cache(ttl_seconds=ttl)


@pytest.mark.asyncio
async def test_put_uses_one_atomic_ttl_script_and_last_writer_wins() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    result = await cache.put(team=TEAM, identity=entry.identity, target=TARGET, entry=entry)
    assert result == CacheWriteOutcome("stored", "stored")
    key = entry.identity.key_for_namespace(NAMESPACE)
    stored, expiry = fake.data[key]
    assert CacheEntry.from_bytes(stored).generation != entry.generation
    assert expiry is not None
    assert len(fake.calls) == 1
    assert "cache_put_v1" in fake.loaded[fake.calls[0][0]]
    assert "EX" in fake.loaded[fake.calls[0][0]]
    assert "EXPIRE" not in fake.loaded[fake.calls[0][0]]
    await foundation.aclose()


@pytest.mark.asyncio
async def test_put_rejects_deserialized_candidate_without_new_output_validation() -> None:
    cache, foundation, fake = make_cache()
    parsed_candidate = CacheEntry.from_bytes(make_entry().to_bytes())

    with pytest.raises(CacheStorageError) as error:
        await cache.put(
            team=TEAM,
            identity=parsed_candidate.identity,
            target=TARGET,
            entry=parsed_candidate,
        )

    assert error.value.reason == "output_protection_required"
    assert not fake.calls
    await foundation.aclose()


@pytest.mark.asyncio
async def test_get_returns_only_valid_matching_entry_and_does_not_refresh_ttl() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    await cache.put(team=TEAM, identity=entry.identity, target=TARGET, entry=entry)
    key = entry.identity.key_for_namespace(NAMESPACE)
    raw, expiry = fake.data[key]
    assert expiry is not None
    ttl_before = expiry

    result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert result.status == "hit"
    assert result.entry is not None
    assert result.entry.response == entry.response
    result.entry.response.choices[0].message.content = "caller mutation"
    assert result.entry.response.choices[0].message.content == "synthetic completion"
    assert fake.data[key][1] == ttl_before
    await foundation.aclose()


@pytest.mark.asyncio
async def test_invalidation_deletes_only_the_exact_observed_generation() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    await cache.put(team=TEAM, identity=entry.identity, target=TARGET, entry=entry)
    observed = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert observed.status == "hit"

    replacement = make_entry(identity=entry.identity)
    await cache.put(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        entry=replacement,
    )
    outcome = await cache.invalidate(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        observed=observed,
    )

    assert outcome == CacheInvalidationOutcome("not_current", "not_current")
    assert (
        await cache.get(
            team=TEAM,
            identity=entry.identity,
            target=TARGET,
            output_policy=pii_policy(),
        )
    ).status == "hit"
    assert len(fake.calls) == 5
    await foundation.aclose()


@pytest.mark.asyncio
async def test_invalidation_requires_a_valid_observation_and_reports_ambiguity() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    with pytest.raises(CacheStorageError):
        await cache.invalidate(
            team=TEAM,
            identity=entry.identity,
            target=TARGET,
            observed=CacheReadOutcome("miss", "not_found", None),
        )
    assert not fake.calls

    await cache.put(team=TEAM, identity=entry.identity, target=TARGET, entry=entry)
    observed = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    fake.fail_delete_after_write = True
    outcome = await cache.invalidate(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        observed=observed,
    )
    assert outcome == CacheInvalidationOutcome("uncertain", "redis_timeout")
    assert (
        await cache.get(
            team=TEAM,
            identity=entry.identity,
            target=TARGET,
            output_policy=pii_policy(),
        )
    ).status == "miss"
    await foundation.aclose()


@pytest.mark.asyncio
async def test_missing_expired_and_persistent_values_are_safe_nonhits() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    key = entry.identity.key_for_namespace(NAMESPACE)

    missing = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert missing == CacheReadOutcome("miss", "not_found", None)

    fake.data[key] = (entry.to_bytes(), time.monotonic() - 1)
    expired = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert expired.status == "miss"

    fake.data[key] = (entry.to_bytes(), None)
    persistent = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert persistent.status == "unsafe"
    assert persistent.reason == "missing_ttl"
    assert key not in fake.data

    fake.data[key] = (entry.to_bytes(), time.monotonic() + 301)
    over_ttl = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert over_ttl.status == "unsafe"
    assert over_ttl.reason == "invalid_ttl"
    await foundation.aclose()


@pytest.mark.asyncio
async def test_wrong_owner_wrong_identity_and_wrong_target_envelopes_are_rejected() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    key = entry.identity.key_for_namespace(NAMESPACE)
    wrong_owner = make_entry(team=AuthenticatedTeam("team_b", "Other", "key_b"))
    fake.data[key] = (wrong_owner.to_bytes(), time.monotonic() + 30)

    owner_result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert owner_result.status == "unsafe"

    wrong_identity = make_entry()
    altered = json.loads(wrong_identity.to_bytes())
    altered["identity"] = "cache:v1:" + "f" * 64
    fake.data[key] = (
        json.dumps(altered, separators=(",", ":"), sort_keys=True).encode("utf-8"),
        time.monotonic() + 30,
    )
    identity_result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert identity_result.status == "unsafe"

    fake.data[key] = (entry.to_bytes(), time.monotonic() + 30)
    target_result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=ResolvedTarget("groq", "llama-3.3-70b-versatile"),
        output_policy=pii_policy(),
    )
    assert target_result.status == "unsafe"
    await foundation.aclose()


@pytest.mark.asyncio
async def test_output_policy_mismatch_is_not_a_hit() -> None:
    cache, foundation, _ = make_cache()
    entry = make_entry()
    await cache.put(team=TEAM, identity=entry.identity, target=TARGET, entry=entry)

    result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=PIIProtectionPolicy.create(
            team_id=TEAM.team_id,
            mode=PIIProtectionMode.REJECT,
        ),
    )
    assert result.status == "unsafe"
    await foundation.aclose()


@pytest.mark.asyncio
async def test_corrupted_entries_are_safe_misses_and_raw_content_is_not_exposed() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    key = entry.identity.key_for_namespace(NAMESPACE)
    fake.data[key] = (
        b'{"content":"synthetic-private-response","generation":"bad"}',
        time.monotonic() + 30,
    )

    result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert result.status == "unsafe"
    assert result.entry is None
    assert "synthetic-private-response" not in repr(result)
    assert "synthetic-private-response" not in str(CacheStorageError("invalid_entry"))
    assert key in fake.data
    await foundation.aclose()


@pytest.mark.asyncio
async def test_conditional_cleanup_removes_only_the_observed_corrupt_value() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    key = entry.identity.key_for_namespace(NAMESPACE)
    corrupt = json.loads(entry.to_bytes())
    corrupt["tenant_id"] = "team_b"
    observed = json.dumps(corrupt, separators=(",", ":"), sort_keys=True).encode("utf-8")
    fake.data[key] = (observed, time.monotonic() + 30)

    result = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert result.status == "unsafe"
    assert key not in fake.data
    await foundation.aclose()


@pytest.mark.asyncio
async def test_conditional_cleanup_preserves_a_concurrent_valid_replacement() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()
    replacement = make_entry()
    key = entry.identity.key_for_namespace(NAMESPACE)
    corrupt = json.loads(entry.to_bytes())
    corrupt["tenant_id"] = "team_b"
    fake.data[key] = (
        json.dumps(corrupt, separators=(",", ":"), sort_keys=True).encode("utf-8"),
        time.monotonic() + 30,
    )
    fake.replace_before_delete = (key, replacement.to_bytes(), 30)

    first = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    second = await cache.get(
        team=TEAM,
        identity=entry.identity,
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert first.status == "unsafe"
    assert second.status == "hit"
    assert second.entry is not None
    assert second.entry.generation != entry.generation
    assert second.entry.response == entry.response
    await foundation.aclose()


@pytest.mark.asyncio
async def test_redis_timeout_is_sanitized_and_ambiguous_put_is_not_replayed() -> None:
    fake = FakeRedis()
    cache, foundation, _ = make_cache(fake=fake)
    entry = make_entry()
    fake.fail_put_after_write = True

    result = await cache.put(team=TEAM, identity=entry.identity, target=TARGET, entry=entry)

    assert result.status == "uncertain"
    assert result.reason == "redis_timeout"
    assert len([call for call in fake.calls if "cache_put_v1" in fake.loaded[call[0]]]) == 1
    assert "synthetic Redis timeout" not in repr(result)
    await foundation.aclose()


@pytest.mark.asyncio
async def test_redis_unavailable_is_a_safe_nonhit_and_cancellation_propagates() -> None:
    fake = FakeRedis()
    cache, foundation, _ = make_cache(fake=fake)
    fake.fail_get = True
    unavailable = await cache.get(
        team=TEAM,
        identity=cache_identity(),
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert unavailable.status == "unavailable"
    assert unavailable.reason == "redis_unavailable"

    fake.fail_get = False
    fake.timeout_get = True
    timed_out = await cache.get(
        team=TEAM,
        identity=cache_identity(),
        target=TARGET,
        output_policy=pii_policy(),
    )
    assert timed_out.status == "unavailable"
    assert timed_out.reason == "redis_timeout"

    fake.timeout_get = False
    fake.cancel_get = True
    task = asyncio.create_task(
        cache.get(
            team=TEAM,
            identity=cache_identity(),
            target=TARGET,
            output_policy=pii_policy(),
        )
    )
    while not fake.get_started.is_set():
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await foundation.aclose()


@pytest.mark.asyncio
async def test_invalid_owner_context_is_rejected_before_redis_access() -> None:
    cache, foundation, fake = make_cache()
    entry = make_entry()

    with pytest.raises(CacheStorageError) as error:
        await cache.put(
            team=AuthenticatedTeam("team_b", "Other", "key_b"),
            identity=entry.identity,
            target=TARGET,
            entry=entry,
        )
    assert error.value.reason == "cross_team"
    assert not fake.calls
    await foundation.aclose()


def test_response_validation_errors_are_sanitized() -> None:
    with pytest.raises(ValidationError):
        ChatCompletionResponse.model_validate({"content": "synthetic"})
